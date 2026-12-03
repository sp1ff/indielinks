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

//! # cache
//!
//! The [indielinks](crate) interface to [indielinks-cache].

use std::fmt::Debug;

use async_trait::async_trait;
use indielinks_shared::known_good;
use lazy_static::lazy_static;
use num_bigint::BigInt;
use openraft::error::Unreachable;
use scylla::{
    cluster::metadata::ColumnType,
    deserialize::{value::DeserializeValue, FrameSlice},
    errors::{DeserializationError, SerializationError, TypeCheckError},
    serialize::{
        value::SerializeValue,
        writers::{CellWriter, WrittenCellProof},
    },
    DeserializeRow, SerializeRow,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use snafu::{Backtrace, IntoError, ResultExt, Snafu};
use tap::{Pipe, TryConv};
use tracing::{debug, error};

use indielinks_cache::{
    network::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest,
        InstallSnapshotResponse, RPCError, RPCOption, RaftError, VoteRequest, VoteResponse,
    },
    types::{CacheId, ClusterNode, NodeId, SlotIndex, TypeConfig},
};

use crate::protobuf_interop::*;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                       module Error type                                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Snafu)]
#[snafu(visibility(pub))]
pub enum Error {
    #[snafu(display("Failed to connect to gRPC endpoint: {source}"))]
    Conn {
        source: tonic::transport::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Deserialization error: {source}"))]
    Decode {
        source: rmp_serde::decode::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("While encoding to messagepack: {source}"))]
    Encode {
        source: rmp_serde::encode::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Attempted to deserialize an invalid value for Flavor: {n}"))]
    FlavorDe { n: i8, backtrace: Backtrace },
    #[snafu(display("openraft/protbuf interoperability error: {source}"))]
    Interop {
        #[snafu(source(from(crate::protobuf_interop::Error, Box::new)))]
        source: Box<crate::protobuf_interop::Error>,
        backtrace: Backtrace,
    },
    #[snafu(display("The gRPC request succeeded, but the response was semantically invalid"))]
    InvalidGrpc { backtrace: Backtrace },
    #[snafu(display("gRPC error: {source}"))]
    Tonic {
        #[snafu(source(from(tonic::Status, Box::new)))]
        source: Box<tonic::Status>,
        backtrace: Backtrace,
    },
}

type Result<T> = std::result::Result<T, Error>;

type StdResult<T, E> = std::result::Result<T, E>;

////////////////////////////////////////////////////////////////////////////////////////////////////

lazy_static! {
    pub static ref SLOT_RECENT_POSTS: SlotIndex = known_good!(SlotIndex::new(0));
    pub static ref SLOT_TOP_K_TAGS: SlotIndex = known_good!(SlotIndex::new(1));
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                          Raft support                                          //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(i8)]
pub enum Flavor {
    Vote = 0,
    LastPurged = 1,
    Snapshot = 2,
    Committed = 3,
}

impl std::fmt::Display for Flavor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Flavor::Vote => "Vote",
                Flavor::LastPurged => "LastPurged",
                Flavor::Snapshot => "Snapshot",
                Flavor::Committed => "Committed",
            }
        )
    }
}

// If we derive `Serialize`, values of type `Visibility` will be written as strings (i.e. "Vote",
// "LastPurged", and so forth). I'd prefer to write them as `i8`.
impl Serialize for Flavor {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_i8(*self as i8)
    }
}

impl<'de> Deserialize<'de> for Flavor {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match <i8 as Deserialize>::deserialize(deserializer)? {
            0 => Ok(Flavor::Vote),
            1 => Ok(Flavor::LastPurged),
            2 => Ok(Flavor::Snapshot),
            3 => Ok(Flavor::Committed),
            i => Err(serde::de::Error::custom(format!(
                "Invalid Flavor encoding {i}"
            ))),
        }
    }
}

impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for Flavor {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        i8::type_check(typ)
    }
    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        match <i8 as DeserializeValue>::deserialize(typ, v)? {
            0 => Ok(Flavor::Vote),
            1 => Ok(Flavor::LastPurged),
            2 => Ok(Flavor::Snapshot),
            3 => Ok(Flavor::Committed),
            n => Err(DeserializationError::new(FlavorDeSnafu { n }.build())),
        }
    }
}

impl SerializeValue for Flavor {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&(*self as i8), typ, writer)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                     Raft Log-Related Types                                     //
////////////////////////////////////////////////////////////////////////////////////////////////////

// New types to work around the orphan trait rule

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct NID(pub NodeId);

impl std::fmt::Display for NID {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct LogIndex(pub u64);

impl std::fmt::Display for LogIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Clone, Debug, Deserialize, DeserializeRow, Serialize, SerializeRow)]
pub struct RaftLog {
    pub node_id: NID,
    pub log_id: LogIndex,
    pub entry: Vec<u8>,
}

#[derive(Clone, Debug, Deserialize, DeserializeRow, Serialize, SerializeRow)]
pub struct RaftMetadata {
    pub node_id: NID,
    pub flavor: Flavor,
    pub data: Vec<u8>,
}

impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for NID {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        BigInt::type_check(typ)
    }
    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        u64::try_from(&<BigInt as DeserializeValue>::deserialize(typ, v)?)
            .map_err(DeserializationError::new)
            .map(NID)
    }
}

// Again, the derive macro doesn't work with newtype structs.
impl SerializeValue for NID {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&Into::<BigInt>::into(self.0), typ, writer)
    }
}

impl<'frame, 'metadata> DeserializeValue<'frame, 'metadata> for LogIndex {
    fn type_check(typ: &ColumnType<'_>) -> StdResult<(), TypeCheckError> {
        BigInt::type_check(typ)
    }
    fn deserialize(
        typ: &'metadata ColumnType<'metadata>,
        v: Option<FrameSlice<'frame>>,
    ) -> StdResult<Self, DeserializationError> {
        u64::try_from(&<BigInt as DeserializeValue>::deserialize(typ, v)?)
            .map_err(DeserializationError::new)
            .map(LogIndex)
    }
}

// Again, the derive macro doesn't work with newtype structs.
impl SerializeValue for LogIndex {
    fn serialize<'b>(
        &self,
        typ: &ColumnType<'_>,
        writer: CellWriter<'b>,
    ) -> StdResult<WrittenCellProof<'b>, SerializationError> {
        SerializeValue::serialize(&Into::<BigInt>::into(self.0), typ, writer)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                          gRPC Client                                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug)]
pub struct GrpcClientFactory;

#[async_trait]
impl indielinks_cache::network::ClientFactory for GrpcClientFactory {
    type CacheClient = GrpcClient;
    // "This function should not create a connection but rather a client that will connect when
    // required. Therefore there is chance it will build a client that is unable to send out
    // anything, e.g., in case the Node network address is configured incorrectly. But this method
    // does not return an error because openraft can only ignore it." (openraft docs)
    async fn new_client(&mut self, target: NodeId, node: &ClusterNode) -> Self::CacheClient {
        GrpcClient {
            id: target,
            endpoint: format!("http://{}", node.addr),
            client: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct GrpcClient {
    id: NodeId,
    endpoint: String,
    client: Option<protobuf::grpc_service_client::GrpcServiceClient<tonic::transport::Channel>>,
}

impl GrpcClient {
    pub fn new(id: NodeId, addr: std::net::SocketAddr) -> Self {
        GrpcClient {
            id,
            endpoint: format!("http://{addr}"),
            client: None,
        }
    }

    pub(crate) async fn ensure_connected(
        &mut self,
    ) -> Result<protobuf::grpc_service_client::GrpcServiceClient<tonic::transport::Channel>> {
        match &self.client {
            Some(client) => Ok(client.clone()),
            None => {
                match protobuf::grpc_service_client::GrpcServiceClient::<tonic::transport::Channel>::connect(self.endpoint.clone()).await {
                    Ok(client) => {
                        debug!("gRPC client connected: {client:?}");
                        self.client = Some(client.clone());
                        Ok(client)
                    }
                    Err(err) => {
                        // Nb. we're testing against this message (in cache-tests, test `raft_ops`)
                        error!("gRPC client failed to connect: {err:?}");
                        Err(ConnSnafu.into_error(err))
                    }
                }
            }
        }
    }
}

fn from_status<Err: std::error::Error>(err: tonic::Status) -> Box<RPCError<TypeConfig, Err>> {
    Box::new(indielinks_cache::network::RPCError::Unreachable(
        Unreachable::<TypeConfig>::new(&err),
    ))
}

fn from_interop<Err: std::error::Error + 'static>(
    err: crate::protobuf_interop::Error,
    _id: NodeId,
) -> Box<RPCError<TypeConfig, Err>> {
    Box::new(indielinks_cache::network::RPCError::Unreachable(
        Unreachable::<TypeConfig>::new(&err),
    ))
}

fn from_cache<Err: std::error::Error + 'static>(err: Error) -> Box<RPCError<TypeConfig, Err>> {
    Box::new(indielinks_cache::network::RPCError::Unreachable(
        Unreachable::<TypeConfig>::new(&err),
    ))
}

#[async_trait]
impl indielinks_cache::network::Client for GrpcClient {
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
        self.ensure_connected()
            .await
            .map_err(from_cache)?
            .append_entries(protobuf::AppendEntriesRequest::from(req))
            .await
            .map_err(from_status)?
            .into_inner()
            .try_conv::<AppendEntriesResponse<TypeConfig>>()
            .map_err(|err| from_interop(err, self.id))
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
        self.ensure_connected()
            .await
            .map_err(from_cache)?
            .install_snapshot(protobuf::InstallSnapshotRequest::from(req))
            .await
            .map_err(from_status)?
            .into_inner()
            .try_conv::<InstallSnapshotResponse<TypeConfig>>()
            .map_err(|err| from_interop(err, self.id))
    }
    /// Request a leadership vote from the target node
    async fn vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> StdResult<VoteResponse<TypeConfig>, Box<RPCError<TypeConfig, RaftError<TypeConfig>>>> {
        self.ensure_connected()
            .await
            .map_err(from_cache)?
            .vote(protobuf::VoteRequest::from(req))
            .await
            .map_err(from_status)?
            .into_inner()
            .try_conv::<VoteResponse<TypeConfig>>()
            .map_err(|err| from_interop(err, self.id))
    }
    /// Ask the target node to insert a key/value pair into it's LRU cache
    async fn cache_insert<K: Serialize + Sync, V: Serialize + Sync>(
        &mut self,
        cache: CacheId,
        key: impl Into<K> + Send,
        value: impl Into<V> + Send,
    ) -> Result<()> {
        self.ensure_connected()
            .await?
            .cache_insert(try_into_cache_insert_request(cache, key, value).context(InteropSnafu)?)
            .await
            .map(|_| ())
            .context(TonicSnafu)
    }
    /// Request a value for a given key from the target node
    async fn cache_lookup<K: Serialize, V: DeserializeOwned>(
        &mut self,
        cache: CacheId,
        key: impl Into<K> + Send,
    ) -> Result<Option<V>> {
        self.ensure_connected()
            .await?
            .cache_lookup(try_into_cache_lookup_request(cache, key).context(InteropSnafu)?)
            .await
            .context(TonicSnafu)?
            .into_inner()
            .pipe(|rsp| {
                rsp.value
                    .map(|val| rmp_serde::from_slice::<V>(val.as_slice()).context(DecodeSnafu))
            })
            .transpose()
    }
}
