// Copyright (C) 2025-2026 Michael Herstine <sp1ff@pobox.com>
//
// This file is part of indielinks.
//
// indielinks is free software: you can redistribute it and/or modify it under the terms of the GNU
// General Public License as published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.
//
// indielinks is distributed in the hope that it will be useful, but WITHOUT ANY WARRANTY; without
// even the implied warranty of MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
// General Public License for more details.
//
// You should have received a copy of the GNU General Public License along with indielinks.  If not,
// see <http://www.gnu.org/licenses/>.

//! Simple implementation of main to exercise [indielinks-cache](crate).
//!
//! # Introduction
//!
//! This binary is a simple implementation of an [indielinks-cache] node for a cluster implementing
//! distributed key-value store. It persists the Raft log to disk.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    fs::{DirEntry, File, create_dir, read_dir, remove_dir_all, remove_file},
    io::{self, Cursor, ErrorKind},
    net::{SocketAddr, SocketAddrV4},
    ops::{Bound, RangeBounds},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_trait::async_trait;
use axum::{
    Json, Router,
    extract::State,
    response::IntoResponse,
    routing::{get, post},
};
use bpaf::{Parser, construct};
use http::StatusCode;
use openraft::{
    AnyError, ErrorSubject, ErrorVerb, LogState, StorageError,
    error::{NetworkError, RemoteError, Unreachable},
    type_config::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, VoteOf},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{from_value, to_value};
use snafu::{Backtrace, IntoError, ResultExt, Snafu};
use tap::{Pipe, Tap};
use tokio::{
    net::TcpListener,
    signal::unix::{SignalKind, signal},
    sync::{Notify, RwLock},
};
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::{Level, debug, error, info, subscriber::set_global_default};
use tracing_subscriber::{EnvFilter, Registry, fmt, layer::SubscriberExt};

use indielinks_cache::{
    cache::Cache,
    network::{
        self, AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotError,
        InstallSnapshotRequest, InstallSnapshotResponse, RPCError, RPCOption, RaftError,
        VoteRequest, VoteResponse,
    },
    raft::{
        Backend as CacheBackend, Configuration, LogEntryIterator, SharedCacheNode,
        make_shared_cache_node,
    },
    types::{CacheId, ClusterNode, NodeId, SlotIndex, TypeConfig},
};
use tests_indielinks_cache::{
    CacheInsertRequest, CacheLookupRequest, CacheLookupResponse, GetSlotRequest, GetSlotResponse,
    InitClusterRequest, SetSlotsRequest,
};

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Cache error {source}"))]
    Cache {
        source: indielinks_cache::cache::Error<Client>,
        backtrace: Backtrace,
    },
    #[snafu(display("Unknown cache ID {id}"))]
    CacheId { id: CacheId },
    #[snafu(display("Cache RPC failure: {source}"))]
    CacheRpc {
        source: reqwest::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("When deserializing a cache RPC response: {source}"))]
    CacheRpcDe {
        source: reqwest::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Failed to form a cache RPC request: {source}"))]
    CacheRpcRequest {
        source: reqwest::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Cache RPC response with an error status code: {source}"))]
    CacheRpcStatus {
        source: reqwest::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("while cleaning-up extant storage directory {p:?}; {source}"))]
    InitialCleanup {
        p: PathBuf,
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("while creating the storage directory {p:?}; {source}"))]
    InitialCreate {
        p: PathBuf,
        source: std::io::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("While deserializing from a JSON value: {source}"))]
    JsonDe {
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("While serializing to a JSON value: {source}"))]
    JsonSer {
        source: serde_json::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Raft error {source}"))]
    Raft {
        source: indielinks_cache::raft::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Bad socket address: {source}"))]
    SocketAddr {
        addr: String,
        source: std::net::AddrParseError,
        backtrace: Backtrace,
    },
}

type Result<T> = std::result::Result<T, Error>;

type StdResult<T, E> = std::result::Result<T, E>;

use std::error::Error as StdError;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                     Client implementation                                      //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone)]
struct ClientFactory;

#[async_trait]
impl network::ClientFactory for ClientFactory {
    type CacheClient = Client;
    async fn new_client(&mut self, target: NodeId, node: &ClusterNode) -> Self::CacheClient {
        Client::new(target, node.addr)
    }
}

#[derive(Clone)]
pub struct Client {
    id: NodeId,
    addr: SocketAddr,
    client: reqwest::Client,
}

impl Client {
    pub fn new(id: NodeId, addr: SocketAddr) -> Client {
        Client {
            id,
            addr,
            client: reqwest::Client::new(),
        }
    }
    pub async fn send_raft_rpc<Req, Rsp, Err>(
        &self,
        req: &Req,
        path: impl AsRef<str>,
    ) -> StdResult<Rsp, Box<RPCError<TypeConfig, Err>>>
    where
        Req: Serialize,
        Rsp: DeserializeOwned,
        Err: StdError + DeserializeOwned,
    {
        let url = format!("http://{}/{}", self.addr, path.as_ref());

        let resp = self.client.post(url).json(&req).send().await.map_err(|e| {
            // If the error is a connection error, we return `Unreachable` so that connection isn't
            // retried immediately:
            Box::new(if e.is_connect() {
                network::RPCError::Unreachable(Unreachable::<TypeConfig>::new(&e))
            } else {
                network::RPCError::Network(NetworkError::<TypeConfig>::new(&e))
            })
        })?;

        resp.json::<StdResult<Rsp, Err>>()
            .await
            .map_err(|e| {
                Box::new(network::RPCError::Network(NetworkError::<TypeConfig>::new(
                    &e,
                )))
            })?
            .map_err(|e| Box::new(network::RPCError::RemoteError(RemoteError::new(self.id, e))))
    }
    pub async fn send_cache_rpc<Req, Rsp>(
        &self,
        method: reqwest::Method,
        body: &Req,
        path: impl AsRef<str>,
    ) -> Result<Rsp>
    where
        Req: Serialize,
        Rsp: DeserializeOwned,
    {
        self.client
            .execute(
                self.client
                    .request(method, format!("http://{}/{}", self.addr, path.as_ref()))
                    .json(&body)
                    .build()
                    .context(CacheRpcRequestSnafu)?,
            )
            .await
            .context(CacheRpcSnafu)?
            .tap(|rsp| debug!("Client::send_cache_rpc: resp is {:?}", rsp))
            .pipe(|rsp| rsp.error_for_status())
            .context(CacheRpcStatusSnafu)?
            .json::<Rsp>()
            .await
            .context(CacheRpcDeSnafu)
    }
}

#[async_trait]
impl network::Client for Client {
    type ErrorType = Error;
    /// Append Raft log entries to the target node's log store
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> StdResult<
        AppendEntriesResponse<TypeConfig>,
        Box<RPCError<TypeConfig, RaftError<TypeConfig>>>,
    > {
        self.send_raft_rpc(&req, "raft/append").await
    }
    /// Install a state snapshot on the target node
    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<TypeConfig>,
        _option: RPCOption,
    ) -> StdResult<
        InstallSnapshotResponse<TypeConfig>,
        Box<RPCError<TypeConfig, RaftError<TypeConfig, InstallSnapshotError>>>,
    > {
        self.send_raft_rpc(&req, "raft/install").await
    }
    /// Request a leadership vote from the target node
    async fn vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> StdResult<VoteResponse<TypeConfig>, Box<RPCError<TypeConfig, RaftError<TypeConfig>>>> {
        self.send_raft_rpc(&req, "raft/vote").await
    }
    /// Ask the target node to insert a key/value pair into it's LRU cache
    async fn cache_insert<K: Serialize + Sync, V: Serialize + Sync>(
        &mut self,
        cache: CacheId,
        key: impl Into<K> + Send,
        value: impl Into<V> + Send,
    ) -> Result<()> {
        let _: () = self
            .send_cache_rpc(
                reqwest::Method::POST,
                &CacheInsertRequest {
                    cache,
                    key: to_value::<K>(key.into()).context(JsonSerSnafu)?,
                    value: to_value::<V>(value.into()).context(JsonSerSnafu)?,
                },
                "cache/insert",
            )
            .await?;
        Ok(())
    }
    /// Request a value for a given key from the target node
    async fn cache_lookup<K: Serialize, V: DeserializeOwned>(
        &mut self,
        cache: CacheId,
        key: impl Into<K> + Send,
    ) -> Result<Option<V>> {
        let rsp: CacheLookupResponse = self
            .send_cache_rpc(
                reqwest::Method::GET,
                &CacheLookupRequest {
                    cache,
                    key: to_value::<K>(key.into()).context(JsonSerSnafu)?,
                },
                "cache/lookup",
            )
            .await?;
        match rsp.value {
            Some(v) => Ok(Some(from_value::<V>(v).context(JsonDeSnafu)?)),
            None => Ok(None),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                          Log Storage                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

// I'm pretty-sure I need to serialize all these methods; I'm going to try to do so by wrapping our
// state (the storage directory) in a lock.
#[derive(Clone)]
struct Backend {
    store: Arc<Mutex<PathBuf>>,
}

impl Drop for Backend {
    fn drop(&mut self) {
        remove_dir_all(self.store.lock().expect("Poisoned mutex").as_path())
            .expect("Failed to cleanup on-disk backend");
    }
}

// Weirdly (to me), the openraft examples use the log *index* as a unique identifier when
// serializing entries. For instance, the in-memory implementation indexes its map using the index,
// not the entire `LogId`. The RocksDB implementation only persists the index, not the entire ID.
// This all despite the fact that `LogId` implements `Ord`.
impl Backend {
    pub fn new(p: PathBuf) -> Result<Self> {
        debug!("Creating a backend backed by {p:?}");
        // Remove anything laying around from a previous invocation...
        match remove_dir_all(&p) {
            Err(err) if err.kind() != ErrorKind::NotFound => {
                return Err(InitialCleanupSnafu { p: p.clone() }.into_error(err));
            }
            _ => (),
        };
        // then create the backing directory fresh & clean:
        create_dir(&p).context(InitialCreateSnafu { p: p.clone() })?;
        Ok(Self {
            store: Arc::new(Mutex::new(p)),
        })
    }
    /// Convert an arbitrary error to a [StorageError]
    ///
    /// This is handy when invoking fallible operations in the implementation of [RaftLogReader] or
    /// [RaftLogStorage].
    ///
    /// [RaftLogReader]: openraft::storage::RaftLogReader
    /// [RaftLogStorage]: openraft::storage::RaftLogStorage
    fn to_err(
        subject: ErrorSubject<TypeConfig>,
        verb: ErrorVerb,
        err: impl Into<AnyError>,
    ) -> StorageError<TypeConfig> {
        let error = err.into();
        StorageError::<TypeConfig>::new(
            subject,
            verb,
            <openraft::impls::BoxedErrorSource as openraft::errors::ErrorSource>::from_error(
                &error,
            ),
        )
    }
    /// Produce a sorted collection of log entry file names
    fn log_entries<P: AsRef<Path>>(p: P) -> StdResult<BTreeSet<PathBuf>, std::io::Error> {
        fn f(dirent: &DirEntry) -> StdResult<Option<PathBuf>, std::io::Error> {
            let file_name = dirent.file_name();
            if dirent.file_type()?.is_file()
                && file_name
                    .to_str()
                    .and_then(|s| s.parse::<u64>().ok())
                    .is_some()
            {
                Ok(Some(PathBuf::from(file_name)))
            } else {
                Ok(None)
            }
        }

        // Nightly-only method on Result-- re-implement here as a free function
        fn flatten<T, E>(res: StdResult<StdResult<T, E>, E>) -> StdResult<T, E> {
            match res {
                Ok(inner) => inner,
                Err(err) => Err(err),
            }
        }

        let entries = std::fs::read_dir(&p)?
            .filter_map(|dirent_res| flatten(dirent_res.map(|dirent| f(&dirent))).unwrap_or(None))
            .collect::<Vec<PathBuf>>();
        Ok(BTreeSet::from_iter(entries))
    }
    // `StorageError` is outside my control, and `NodeId` is just a u64, so... 🤷
    #[allow(clippy::result_large_err)]
    fn read_entry<P: AsRef<Path>>(
        path: P,
    ) -> StdResult<EntryOf<TypeConfig>, StorageError<TypeConfig>> {
        let file = File::open(path)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Read, &err))?;
        serde_json::from_reader::<File, EntryOf<TypeConfig>>(file)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Read, &err))
    }
}

#[async_trait]
impl CacheBackend for Backend {
    #[allow(clippy::result_large_err)]
    async fn append(
        &self,
        entries: &mut dyn LogEntryIterator,
    ) -> StdResult<(), StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        entries
            .into_iter()
            .map(|entry| {
                // Super-lame, but in order to get the filenames to compare correctly (e.g. we want
                // "9" to be less than "10"), we need to zero-pad the names.
                assert!(entry.log_id.index < 100000);
                std::fs::File::create(store.join(format!("{:05}", entry.log_id.index)))
                    .map_err(|err| {
                        Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Write, &err)
                    })
                    .and_then(|file| {
                        serde_json::to_writer(file, &entry).map_err(|err| {
                            Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Write, &err)
                        })
                    })
            })
            .collect::<StdResult<Vec<()>, StorageError<TypeConfig>>>()?;
        Ok(())
    }

    async fn drop_all_rows(&self) -> StdResult<(), StorageError<TypeConfig>> {
        read_dir(self.store.lock().expect("Poisoned mutex").as_path())
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Store, ErrorVerb::Read, &err))?
            .collect::<StdResult<Vec<DirEntry>, _>>()
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Store, ErrorVerb::Read, &err))?
            .into_iter()
            .map(|dirent| remove_file(dirent.path()))
            .collect::<StdResult<Vec<_>, _>>()
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Store, ErrorVerb::Delete, &err))
            .map(|_| ())
    }

    #[allow(clippy::result_large_err)]
    async fn get_log_state(&self) -> StdResult<LogState<TypeConfig>, StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");

        let last_purged_log_id = match std::fs::File::open(store.join("last-purged")) {
            Ok(file) => serde_json::from_reader::<std::fs::File, LogIdOf<TypeConfig>>(file)
                .map(Some)
                .map_err(|err| {
                    Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Read, &err)
                }),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Self::to_err(
                ErrorSubject::<TypeConfig>::Vote,
                ErrorVerb::Read,
                &err,
            )),
        }?;

        let last_log_id = Self::log_entries(&*store)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Read, &err))?
            .iter()
            .next_back()
            .map(|path| Self::read_entry(store.join(path)))
            .transpose()?
            .map(|entry| entry.log_id)
            .or(last_purged_log_id);

        debug!("get_log_state: {:?}, {:?}", last_purged_log_id, last_log_id);

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    /// Remove log entries up to `log_id` (inclusive)
    ///
    /// The trait [docs] indicate that this operation must "not leave a *hole* in the logs", but I don't
    /// see how that could occur.
    ///
    /// [docs]: https://docs.rs/openraft/latest/openraft/storage/trait.RaftLogStorage.html#tymethod.purge
    #[allow(clippy::result_large_err)]
    async fn purge(&self, log_id: LogIdOf<TypeConfig>) -> StdResult<(), StorageError<TypeConfig>> {
        info!("purge: {log_id:?}");
        let store = self.store.lock().expect("Poisoned mutex");

        let file = std::fs::File::create(store.join("last-purged")).map_err(|err| {
            Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Write, &err)
        })?;
        serde_json::to_writer(file, &log_id).map_err(|err| {
            Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Write, &err)
        })?;

        let log_id = PathBuf::from(format!("{:05}", log_id.index));
        Self::log_entries(&*store)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Delete, &err))?
            .into_iter()
            .filter(|pth| *pth <= log_id)
            .map(|pth| {
                std::fs::remove_file(store.join(&pth)).map_err(|err| {
                    Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Delete, &err)
                })
            })
            .collect::<StdResult<Vec<()>, StorageError<TypeConfig>>>()
            .map(|_| ())
    }

    /// Read a [Snapshot] to storage, if it exists
    ///
    /// [Snapshot]: openraft::storage::Snapshot
    async fn read_snapshot(
        &self,
    ) -> StdResult<Option<SnapshotOf<TypeConfig, Cursor<Vec<u8>>>>, StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");

        let meta = match std::fs::File::open(store.join("sm")) {
            Ok(file) => serde_json::from_reader::<std::fs::File, SnapshotMetaOf<TypeConfig>>(file)
                .map_err(|err| {
                    Self::to_err(
                        ErrorSubject::<TypeConfig>::Snapshot(None),
                        ErrorVerb::Read,
                        &err,
                    )
                })?,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                debug!("Request for non-existent snapshot-- returning Ok(None)");
                return Ok(None);
            }
            Err(err) => {
                debug!("Error while requesting snapshot: {err:#?}");
                return Err(Self::to_err(
                    ErrorSubject::<TypeConfig>::Snapshot(None),
                    ErrorVerb::Read,
                    &err,
                ));
            }
        };

        let data = std::fs::read(store.join("sd")).map_err(|err| {
            Self::to_err(
                ErrorSubject::<TypeConfig>::Snapshot(None),
                ErrorVerb::Read,
                &err,
            )
        })?;

        Ok(Some(SnapshotOf::<TypeConfig, Cursor<Vec<u8>>> {
            meta,
            snapshot: Cursor::new(data),
        }))
    }

    async fn read_vote(&self) -> StdResult<Option<VoteOf<TypeConfig>>, StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        match std::fs::File::open(store.join("v")) {
            Ok(file) => serde_json::from_reader::<std::fs::File, VoteOf<TypeConfig>>(file)
                .map(Some)
                .map_err(|err| {
                    Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Read, &err)
                }),
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Self::to_err(
                ErrorSubject::<TypeConfig>::Vote,
                ErrorVerb::Read,
                &err,
            )),
        }
    }

    async fn read_committed(
        &self,
    ) -> StdResult<Option<LogIdOf<TypeConfig>>, StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        match File::open(store.join("committed")) {
            Ok(file) => serde_json::from_reader(file).map_err(|error| {
                Self::to_err(ErrorSubject::<TypeConfig>::Store, ErrorVerb::Read, &error)
            }),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(Self::to_err(
                ErrorSubject::<TypeConfig>::Store,
                ErrorVerb::Read,
                &error,
            )),
        }
    }

    /// Save an [openraft::storage::Snapshot] to storage
    async fn save_snapshot(
        &self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot_bytes: &[u8],
    ) -> StdResult<(), StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        let file = std::fs::File::create(store.join("sm")).map_err(|err| {
            Self::to_err(
                ErrorSubject::<TypeConfig>::Snapshot(None),
                ErrorVerb::Write,
                &err,
            )
        })?;
        serde_json::to_writer(file, meta).map_err(|err| {
            Self::to_err(
                ErrorSubject::<TypeConfig>::Snapshot(None),
                ErrorVerb::Write,
                &err,
            )
        })?;

        std::fs::write(store.join("sd"), snapshot_bytes).map_err(|err| {
            Self::to_err(
                ErrorSubject::<TypeConfig>::Snapshot(None),
                ErrorVerb::Write,
                &err,
            )
        })
    }

    async fn save_vote(
        &self,
        vote: &VoteOf<TypeConfig>,
    ) -> StdResult<(), StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        let file = std::fs::File::create(store.join("v")).map_err(|err| {
            Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Write, &err)
        })?;
        serde_json::to_writer(file, vote)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Vote, ErrorVerb::Write, &err))
    }

    async fn save_committed(
        &self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> StdResult<(), StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        File::create(store.join("committed"))
            .map_err(|error| {
                Self::to_err(ErrorSubject::<TypeConfig>::Store, ErrorVerb::Write, &error)
            })
            .and_then(|file| {
                serde_json::to_writer(file, &committed).map_err(|error| {
                    Self::to_err(ErrorSubject::<TypeConfig>::Store, ErrorVerb::Write, &error)
                })
            })
    }

    /// Remove log entries after `last_log_id`, retaining it. `None` removes every log.
    ///
    /// The trait [docs] indicate that this operation must "not leave a *hole* in the logs", but I don't
    /// see how that could occur.
    ///
    /// [docs]: https://docs.rs/openraft/latest/openraft/storage/trait.RaftLogStorage.html#tymethod.truncate
    #[allow(clippy::result_large_err)]
    async fn truncate_after(
        &self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> StdResult<(), StorageError<TypeConfig>> {
        let store = self.store.lock().expect("Poisoned mutex");
        let first_removed = PathBuf::from(format!(
            "{:05}",
            last_log_id.map(|log_id| log_id.index + 1).unwrap_or(0)
        ));
        Self::log_entries(&*store)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Delete, &err))?
            .into_iter()
            .filter(|path| *path >= first_removed)
            .map(|pth| {
                std::fs::remove_file(store.join(pth)).map_err(|err| {
                    Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Delete, &err)
                })
            })
            .collect::<StdResult<Vec<()>, StorageError<TypeConfig>>>()
            .map(|_| ())
    }

    async fn try_get_log_entries(
        &self,
        lower_bound: Bound<&u64>,
        upper_bound: Bound<&u64>,
    ) -> StdResult<Vec<EntryOf<TypeConfig>>, StorageError<TypeConfig>> {
        let range = (lower_bound, upper_bound);
        let store = self.store.lock().expect("Poisoned mutex");

        Self::log_entries(&*store)
            .map_err(|err| Self::to_err(ErrorSubject::<TypeConfig>::Logs, ErrorVerb::Read, &err))?
            .iter()
            .filter_map(|path| {
                if <(Bound<&u64>, Bound<&u64>) as RangeBounds<u64>>::contains(
                    &range,
                    &path.to_str().unwrap(/* known good */).parse::<u64>().unwrap(/* known good*/),
                ) {
                    Some(Self::read_entry(store.join(path)))
                } else {
                    None
                }
            })
            .collect::<StdResult<Vec<EntryOf<TypeConfig>>, StorageError<TypeConfig>>>()
    }
}

#[cfg(test)]
mod test {
    use super::*;

    use indielinks_shared::known_good;

    #[test_log::test(tokio::test(flavor = "multi_thread"))]
    async fn test_log_store() {
        debug!("test_log_store");
        let res = indielinks_cache::raft::test_backend_implementations::test_backend(Arc::new(
            Backend::new(known_good!(PathBuf::from_str(
                "/tmp/indielinks-unit-test-cfd4c84a-dfc0-4837-b56b-4ab782328e18"
            )))
            .expect("The backing storage directory should be creatable under /tmp"),
        ))
        .await;
        info!("test_storage :=> {res:#?}");
        assert!(res.is_ok());
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                   Raft API -- this is the Raft nodes talking to one another                    //
////////////////////////////////////////////////////////////////////////////////////////////////////

async fn raft_append(
    State(state): State<AppState>,
    Json(req): Json<AppendEntriesRequest<TypeConfig>>,
) -> axum::response::Response {
    // Serialize the entire `Result`
    Json(state.node.write().await.append_entries(req).await).into_response()
}

async fn raft_install(
    State(state): State<AppState>,
    Json(req): Json<InstallSnapshotRequest<TypeConfig>>,
) -> axum::response::Response {
    // Serialize the entire `Result`
    Json(state.node.write().await.install_snapshot(req).await).into_response()
}

async fn raft_vote(
    State(state): State<AppState>,
    Json(req): Json<VoteRequest<TypeConfig>>,
) -> axum::response::Response {
    // Serialize the entire `Result`
    Json(state.node.write().await.vote(req).await).into_response()
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                  Cache API -- this is the cache nodes talking to one another                   //
////////////////////////////////////////////////////////////////////////////////////////////////////

async fn cache_insert(
    State(state): State<AppState>,
    Json(req): Json<CacheInsertRequest>,
) -> axum::response::Response {
    async fn cache_insert1(state: AppState, req: CacheInsertRequest) -> Result<()> {
        if req.cache != 1 {
            return CacheIdSnafu { id: req.cache }.fail();
        }

        // Here, I "just know" that our cache maps String -> usize, so...
        state
            .cache
            .write()
            .await
            .insert(
                from_value::<String>(req.key.clone()).context(JsonDeSnafu)?,
                from_value::<usize>(req.value).context(JsonDeSnafu)?,
            )
            .await
            .context(CacheSnafu)?;

        Ok(())
    }

    // It's kind of cool that the raft handlers (above) just return the entire `StdResult`, but they
    // can only get away with that because `openraft::error::RPCError` implements `Serialize`, and I
    // don't care to do that for this module's `Error` type.
    match cache_insert1(state, req).await {
        Ok(rsp) => (StatusCode::OK, Json(rsp)).into_response(),
        Err(err) => {
            error!("{err:?}");
            StatusCode::BAD_REQUEST.into_response()
        }
    }
}

async fn cache_lookup(
    State(state): State<AppState>,
    Json(req): Json<CacheLookupRequest>,
) -> axum::response::Response {
    async fn cache_lookup1(
        state: AppState,
        req: CacheLookupRequest,
    ) -> Result<CacheLookupResponse> {
        if req.cache != 1 {
            return CacheIdSnafu { id: req.cache }.fail();
        }
        // Here, I "just know" that our cache maps String -> usize, so...
        let value = state
            .cache
            .write()
            .await
            .get(&from_value::<String>(req.key.clone()).context(JsonDeSnafu)?)
            .await
            .context(CacheSnafu)?
            .map(|n| to_value(n).context(JsonSerSnafu))
            .transpose()?;

        Ok(CacheLookupResponse { value })
    }

    // It's kind of cool that the raft handlers (above) just return the entire `StdResult`, but they
    // can only get away with that because `openraft::error::RPCError` implements `Serialize`, and I
    // don't care to do that for this module's `Error` type.
    match cache_lookup1(state, req).await {
        Ok(rsp) => (StatusCode::OK, Json(rsp)).into_response(),
        Err(ref err @ Error::Cache { ref source, .. }) => {
            error!("{err:?}");
            if matches!(
                source,
                indielinks_cache::cache::Error::<Client>::Uninit { .. }
            ) {
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            } else {
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
        Err(ref err @ Error::CacheId { .. }) => {
            error!("{err:?}");
            StatusCode::BAD_REQUEST.into_response()
        }
        Err(err) => {
            error!("{err:?}");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                      Admin API -- here's where you configure the cluster                       //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Initialize this node as part of a Raft cluster with the given members
///
/// This is an awful API, but expedient-- if `req` is the empty vector, intiialize this node as a
/// single-node cluster using the ID & address provided on the command line. Else, initialize it as
/// a multi-node cluster.
async fn admin_init(
    State(state): State<AppState>,
    Json(InitClusterRequest { nodes, slots }): Json<InitClusterRequest>,
) -> impl axum::response::IntoResponse {
    async fn admin_init1(
        state: AppState,
        mut nodes: Vec<(u64, SocketAddr)>,
        slots: Vec<(SlotIndex, NodeId)>,
    ) -> Result<()> {
        if nodes.is_empty() {
            nodes.push((state.id, SocketAddr::V4(state.addr)));
        }

        let nodes = nodes
            .into_iter()
            .map(|(node_id, addr)| (node_id, ClusterNode { addr }));

        state
            .node
            .write()
            .await
            .initialize(BTreeMap::from_iter(nodes), slots)
            .await
            .tap(|result| info!("Initialization of the Raft yielded: {:?}", result))
            .context(RaftSnafu)?;

        Ok(())
    }

    // Unlike the raft & cache handlers above, this endpoint is user-facing, so let's try to return
    // something a bit more ergonomic for a human
    match admin_init1(state, nodes, slots).await {
        Ok(_) => StatusCode::CREATED,
        err @ Err(Error::SocketAddr { .. }) => {
            error!("{err:?}");
            StatusCode::BAD_REQUEST
        }
        Err(err) => {
            error!("{err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

async fn get_slot(
    State(state): State<AppState>,
    Json(GetSlotRequest { slot }): Json<GetSlotRequest>,
) -> axum::response::Response {
    (
        StatusCode::OK,
        Json(GetSlotResponse {
            slot: state.node.read().await.node_for_slot(slot).await,
        }),
    )
        .into_response()
}

async fn set_slots(
    State(state): State<AppState>,
    Json(SetSlotsRequest { slots }): Json<SetSlotsRequest>,
) -> axum::response::Response {
    match state.node.write().await.set_slots(slots).await {
        Ok(_) => StatusCode::ACCEPTED,
        Err(err) => {
            error!("{err:?}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
    .into_response()
}

async fn admin_metrics(State(state): State<AppState>) -> axum::response::Response {
    Json(state.node.read().await.metrics()).into_response()
}

/// Add a node to the cluster
///
/// New nodes must be added as learners.
async fn admin_add_learner(
    State(state): State<AppState>,
    Json((node_id, addr)): Json<(NodeId, String /* SocketAddrV4 */)>,
) -> axum::response::Response {
    match addr.parse::<SocketAddr>() {
        Ok(addr) => Json(
            state
                .node
                // Imma try setting `blocking` to true for now
                .write()
                .await
                .add_learner(node_id, ClusterNode { addr }, true)
                .await,
        )
        .into_response(),
        Err(err) => {
            error!("{err:?}");
            (StatusCode::BAD_REQUEST, format!("{err:#?}")).into_response()
        }
    }
}

async fn admin_change_membership(
    State(state): State<AppState>,
    Json(req): Json<Vec<NodeId>>,
) -> axum::response::Response {
    match state.node.write().await.change_membership(req, false).await {
        Ok(rsp) => Json(rsp).into_response(),
        Err(err) => (StatusCode::BAD_REQUEST, format!("{err:#?}")).into_response(),
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug)]
struct Options {
    no_color: bool,
    verbose: bool,
    id: NodeId,
    addr: SocketAddrV4,
}

fn options() -> impl Parser<Options> {
    construct!(Options {
        no_color(bpaf::short('c').long("no-color").help("Disable logging in color").switch()),
        verbose(bpaf::short('v').long("verbose").help("Increase the verbosity").switch()),
        id(bpaf::positional::<NodeId>("ID").help("Node ID, expressed as an unsigned integer")),
        addr(bpaf::positional::<String>("SOCKADDR").parse(|s| SocketAddrV4::from_str(&s)))
    })
}

#[derive(Clone)]
struct AppState {
    id: NodeId,
    addr: SocketAddrV4,
    node: SharedCacheNode<ClientFactory>,
    cache: Arc<RwLock<Cache<ClientFactory, String, usize>>>,
}

#[tokio::main]
async fn main() {
    let opts = options().to_options().run();
    set_global_default(
        Registry::default()
            .with(
                fmt::Layer::default()
                    .compact()
                    .with_ansi(!opts.no_color)
                    .with_writer(io::stdout),
            )
            .with(
                EnvFilter::builder()
                    .with_default_directive(if opts.verbose {
                        Level::DEBUG.into()
                    } else {
                        Level::INFO.into()
                    })
                    .from_env()
                    .expect("Failed to retrieve RUST_LOG"),
            ),
    )
    .expect("Failed to set the global default tracing subscriber");

    info!("Logging initialized");

    let config = Configuration::builder("on-disk-test", opts.id)
        .heartbeat_interval(Duration::from_millis(500))
        .election_timeout_min(Duration::from_millis(1500))
        .election_timeout_max(Duration::from_millis(3000))
        .build();
    let this_node = make_shared_cache_node(
        Arc::new(Backend::new(
            PathBuf::from_str(&format!("/tmp/on-disk-node-{}", opts.id)).unwrap(/* known good */),
        ).expect("the backing directory should be creatable under /tmp")),
        &config,
        ClientFactory,
    )
    .await
    .expect("Failed to create this process' indielinks-cache node");

    let state = AppState {
        id: opts.id,
        addr: opts.addr,
        node: this_node.clone(),
        cache: Arc::new(RwLock::new(Cache::new(1, this_node))),
    };

    let mut sigkill = signal(SignalKind::terminate()).expect("Failed to subscribe to SIGKILLs");
    let nfy = Arc::new(Notify::new());

    let mut server = axum::serve(
        TcpListener::bind(opts.addr)
            .await
            .expect("Failed to bind the given address-- is someone already listening?"),
        Router::new()
            .route("/healthcheck", get(|| async move { "GOOD" }))
            .route("/raft/append", post(raft_append))
            .route("/raft/install", post(raft_install))
            .route("/raft/vote", post(raft_vote))
            .route("/cache/lookup", get(cache_lookup))
            .route("/cache/insert", post(cache_insert))
            .route("/slots/get", get(get_slot))
            .route("/slots/set", post(set_slots))
            .route("/admin/init", post(admin_init))
            .route("/admin/metrics", get(admin_metrics))
            .route("/admin/add-learner", post(admin_add_learner))
            .route("/admin/membership", post(admin_change_membership))
            .layer(
                TraceLayer::new_for_http()
                    .make_span_with(
                        DefaultMakeSpan::new()
                            .include_headers(true)
                            .level(Level::INFO),
                    )
                    .on_response(
                        DefaultOnResponse::new()
                            .include_headers(true)
                            .level(Level::INFO),
                    ),
            )
            .with_state(state),
    )
    .with_graceful_shutdown({
        let nfy = nfy.clone();
        || async move { nfy.notified().await }
    }())
    .into_future();

    info!(
        "Serving requests at http://{}; healtcheck endpoint at http://{}/healthcheck",
        opts.addr, opts.addr
    );

    tokio::select! {
        _ = &mut server => unimplemented!(),
        _ = sigkill.recv() => {
            info!("Received SIGKILL; shutting down...");
            nfy.notify_one();
            if let Err(err) = server.await {
                error!("On server shutdown: {err:#?}");
            }
            else {
                info!("Received SIGKILL; shutting down...done.");
            }
        }
    }

    info!("Good-bye.");
}
