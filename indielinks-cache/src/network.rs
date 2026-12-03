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

//! # [indielinks-cache] client-side networking
//!
//! Raft cluster nodes need to exchange messages to establish consensus. [indielinks-cache] node
//! members need to exchange messages to manage shared state. This module defines the *messages*
//! cluster nodes need to exchange, but the *application* will need to provide an implementation
//! of the network transport.

use std::{error::Error as StdError, io::Cursor, iter, time::Duration};

use async_trait::async_trait;
pub use openraft::{
    error::{RPCError, RaftError},
    network::{Backoff, RPCOption, RaftNetworkFactory},
    raft::{AppendEntriesRequest, VoteRequest, VoteResponse},
};
pub use openraft_legacy::network_v1::{
    Adapter, AppendEntriesResponse, InstallSnapshotError, InstallSnapshotRequest,
    InstallSnapshotResponse, RaftNetwork,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::types::{CacheId, ClusterNode, NodeId, TypeConfig};

pub type StdResult<T, E> = std::result::Result<T, E>;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                              indielinks-cache client abstraction                               //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// A trait defining the client-side behavior for [indielinks-cache](crate) cluster members
///
/// The [indielinks-cache] application is expected to provide an implementation for this trait,
/// along with [ClientFactory], and to provide the latter implementation to [indielinks-cache]
/// through the [CacheNode] constructor.
///
/// [CacheNode]: crate::raft::CacheNode
///
/// The first three methods pertain to the [Raft] protocol and are copied verbatim from the
/// [corresponding] [openraft] trait. The second two are specific to [indielinks-cache].
///
/// [Raft]: https://raft.github.io/raft.pdf
/// [corresponding]: openraft::network::RaftNetwork
///
/// Nb that the target of these requests is assumed to be encoded into the implementor.
#[async_trait]
pub trait Client {
    type ErrorType: StdError + std::fmt::Debug;
    /// Append Raft log entries to the target node's log store
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> StdResult<
        AppendEntriesResponse<TypeConfig>,
        Box<RPCError<TypeConfig, RaftError<TypeConfig>>>,
    >;
    /// Install a state snapshot on the target node
    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> StdResult<
        InstallSnapshotResponse<TypeConfig>,
        Box<RPCError<TypeConfig, RaftError<TypeConfig, InstallSnapshotError>>>,
    >;
    /// Request a leadership vote from the target node
    async fn vote(
        &mut self,
        req: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> StdResult<VoteResponse<TypeConfig>, Box<RPCError<TypeConfig, RaftError<TypeConfig>>>>;
    /// Ask the target node to insert a key/value pair into it's LRU cache
    async fn cache_insert<K: Serialize + Sync, V: Serialize + Sync>(
        &mut self,
        cache: CacheId,
        key: impl Into<K> + Send,
        value: impl Into<V> + Send,
    ) -> StdResult<(), Self::ErrorType>;
    /// Request a value for a given key from the target node
    async fn cache_lookup<K: Serialize, V: DeserializeOwned>(
        &mut self,
        cache: CacheId,
        key: impl Into<K> + Send,
    ) -> StdResult<Option<V>, Self::ErrorType>;
}

/// A trait defining the interface for a factory creating connections between [indielinks-cache]
/// cluster members
///
/// This is organized in largely the same way as [RaftNetworkFactory]; the implementor is
/// responsible for producing [Client] implementations connected to cluster members on demand.
///
/// [RaftNetworkFactory]: openraft::network::RaftNetworkFactory
#[async_trait]
pub trait ClientFactory {
    type CacheClient: Client;
    async fn new_client(&mut self, target: NodeId, node: &ClusterNode) -> Self::CacheClient;
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                     openraft trait implementations derived from our traits                     //
////////////////////////////////////////////////////////////////////////////////////////////////////

/// Implementation of the [openraft] [RaftNetwork] trait that we, in turn, can provide to
/// [openraft], that works by simply forwarding requests to the underlying [Client] implementation.
pub(crate) struct Connection<C> {
    inner: C,
}

impl<C: Client + Send + Sync + 'static> RaftNetwork<TypeConfig> for Connection<C> {
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> StdResult<AppendEntriesResponse<TypeConfig>, RPCError<TypeConfig, RaftError<TypeConfig>>>
    {
        self.inner.append_entries(rpc, option).await.map_err(|b| *b)
    }

    async fn install_snapshot(
        &mut self,
        rpc: InstallSnapshotRequest<TypeConfig>,
        option: RPCOption,
    ) -> StdResult<
        InstallSnapshotResponse<TypeConfig>,
        RPCError<TypeConfig, RaftError<TypeConfig, InstallSnapshotError>>,
    > {
        self.inner
            .install_snapshot(rpc, option)
            .await
            .map_err(|b| *b)
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> StdResult<VoteResponse<TypeConfig>, RPCError<TypeConfig, RaftError<TypeConfig>>> {
        self.inner.vote(rpc, option).await.map_err(|b| *b)
    }

    /// Determine retry timing when a peer becomes unavailable
    // By default, `openraft` gets awfully chatty in this eventuality. This is a crude fix: an
    // exponential backoff with fixed parameters. When I migrate to implementing `RaftNetworkV2`,
    // I'll make this properly configurable.
    fn backoff(&self) -> Backoff {
        // Use a small first backoff, in case the failure really is transitory...
        const INITIAL: Duration = Duration::from_millis(100);
        // and cap it at some sane number so we don't eventually wait years:
        const MAXIMUM: Duration = Duration::from_secs(30);
        Backoff::new(iter::successors(Some(INITIAL), |delay| {
            // but backoff quickly.
            Some(delay.saturating_mul(5).min(MAXIMUM))
        }))
    }
}

/// Implementation of the [openraft] [RaftNetworkFactory] trait that we, in turn, can provide to
/// [openraft].
pub(crate) struct Network<F> {
    inner: F,
}

impl<F> Network<F> {
    pub fn new(inner: F) -> Network<F> {
        Network { inner }
    }
}

impl<F> RaftNetworkFactory<TypeConfig> for Network<F>
where
    F: ClientFactory + Send + Sync + 'static,
    F::CacheClient: Send + Sync,
{
    type Network = Adapter<TypeConfig, Connection<F::CacheClient>, Cursor<Vec<u8>>>;

    async fn new_client(&mut self, target: NodeId, node: &ClusterNode) -> Self::Network {
        Adapter::new(Connection {
            inner: self.inner.new_client(target, node).await,
        })
    }
}

// Don't gate this on cfg(test) so that other crates in the workspace can use it.
pub mod null_client {

    use std::convert::Infallible;

    use crate::{
        network::Client,
        types::{ClusterNode, NodeId, TypeConfig},
    };
    use async_trait::async_trait;

    use super::*;

    /// A trivial [Client] implementation, suitable only for use with single-node clusters
    ///
    /// Each method is `unimplemented!()`, which is alright because, in a single-node cluster,
    /// they'll never be invoked.
    #[derive(Clone, Debug)]
    pub struct NullClient;

    #[async_trait]
    impl Client for NullClient {
        type ErrorType = Infallible;
        /// Append Raft log entries to the target node's log store
        async fn append_entries(
            &mut self,
            _req: AppendEntriesRequest<TypeConfig>,
            _option: RPCOption,
        ) -> StdResult<
            AppendEntriesResponse<TypeConfig>,
            Box<RPCError<TypeConfig, RaftError<TypeConfig>>>,
        > {
            unimplemented!()
        }
        /// Install a state snapshot on the target node
        async fn install_snapshot(
            &mut self,
            _req: InstallSnapshotRequest<TypeConfig>,
            _option: RPCOption,
        ) -> StdResult<
            InstallSnapshotResponse<TypeConfig>,
            Box<RPCError<TypeConfig, RaftError<TypeConfig, InstallSnapshotError>>>,
        > {
            unimplemented!()
        }
        /// Request a leadership vote from the target node
        async fn vote(
            &mut self,
            _req: VoteRequest<TypeConfig>,
            _option: RPCOption,
        ) -> StdResult<VoteResponse<TypeConfig>, Box<RPCError<TypeConfig, RaftError<TypeConfig>>>>
        {
            unimplemented!()
        }
        /// Ask the target node to insert a key/value pair into it's LRU cache
        async fn cache_insert<K: Serialize + Sync, V: Serialize + Sync>(
            &mut self,
            _cache: CacheId,
            _key: impl Into<K> + Send,
            _value: impl Into<V> + Send,
        ) -> StdResult<(), Self::ErrorType> {
            unimplemented!()
        }
        /// Request a value for a given key from the target node
        async fn cache_lookup<K: Serialize, V: DeserializeOwned>(
            &mut self,
            _cache: CacheId,
            _key: impl Into<K> + Send,
        ) -> StdResult<Option<V>, Self::ErrorType> {
            unimplemented!()
        }
    }

    /// A trivial [ClientFactory] suitable for testing one-node clusters.
    #[derive(Clone, Debug)]
    pub struct NullClientFactory;

    #[async_trait]
    impl ClientFactory for NullClientFactory {
        type CacheClient = NullClient;
        async fn new_client(&mut self, _target: NodeId, _node: &ClusterNode) -> Self::CacheClient {
            NullClient
        }
    }
}
