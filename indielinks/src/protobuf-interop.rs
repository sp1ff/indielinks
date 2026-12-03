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

//! Interoperability for protocol buffer-generated types
//!
//! One downside to using gRPC for intra-cluster communications is that one has to implement
//! conversions to & from the prost-generated types by hand. The openraft sample, despite its small
//! size, factors this implementation out into numerous files, For now, I'm hoping to do it here, in
//! this module.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    net::SocketAddr,
    num::NonZero,
};

use indielinks_cache::{
    network::{
        AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest,
        InstallSnapshotResponse, VoteRequest, VoteResponse,
    },
    types::{CacheId, ClusterNode, NodeId, Request, SlotIndex, TypeConfig},
};
use nonempty_collections::NEVec;
use openraft_legacy::network_v1::SnapshotMeta as LegacySnapshotMeta;
use serde::Serialize;
use snafu::*;

type OpenRaftLeaderId = openraft::impls::leader_id_adv::LeaderId<u64, NodeId>;
type OpenRaftLogId = openraft::LogId<OpenRaftLeaderId>;
type OpenRaftMembership = openraft::Membership<NodeId, ClusterNode>;
type OpenRaftStoredMembership = openraft::StoredMembership<OpenRaftLeaderId, OpenRaftMembership>;
type OpenRaftPayload = openraft::EntryPayload<Request, OpenRaftMembership>;
type OpenRaftEntry = openraft::Entry<OpenRaftLeaderId, OpenRaftPayload>;
type OpenRaftVote = openraft::Vote<OpenRaftLeaderId>;

// Regrettable, but nightly clippy is now complaining about the size of `tonic::Status`, which I
// can't do much about. I suppose I could apply this each generated method, but that would be
// *really* tedious.
#[allow(clippy::result_large_err)]
pub mod protobuf {
    tonic::include_proto!("indielinkspb");
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Deserialization error: {source}"))]
    De {
        source: rmp_serde::decode::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Missing LeaderId"))]
    LeaderId { backtrace: Backtrace },
    #[snafu(display("Missing LogId"))]
    LogId { backtrace: Backtrace },
    #[snafu(display("Missing Membership"))]
    Membership { backtrace: Backtrace },
    #[snafu(display("Membership references a missing node"))]
    InvalidMembership {
        source: openraft::errors::NodeNotFound<NodeId>,
        backtrace: Backtrace,
    },
    #[snafu(display("Missing Metadata"))]
    Meta { backtrace: Backtrace },
    #[snafu(display("Missing Nodes"))]
    Nodes { backtrace: Backtrace },
    #[snafu(display("Missing Payload"))]
    Payload { backtrace: Backtrace },
    #[snafu(display("Serialization error: {source}"))]
    Ser {
        source: rmp_serde::encode::Error,
        backtrace: Backtrace,
    },
    #[snafu(display("Missing Slots"))]
    Slots { backtrace: Backtrace },
    #[snafu(display("Failed to parse {text} to a  SocketAddr: {source}"))]
    SocketAddr {
        text: String,
        source: std::net::AddrParseError,
        backtrace: Backtrace,
    },
    #[snafu(display("Missing Vote"))]
    Vote { backtrace: Backtrace },
    #[snafu(display("The number of virtual nodes was encoded as zero"))]
    ZeroVirtual { backtrace: Backtrace },
}

pub type Result<T> = std::result::Result<T, Error>;

////////////////////////////////////////////////////////////////////////////////////////////////////
//                       OpenRaftLeaderId <=> protobuf::LeaderId                        //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftLeaderId> for protobuf::LeaderId {
    fn from(value: OpenRaftLeaderId) -> protobuf::LeaderId {
        protobuf::LeaderId {
            term: value.term,
            node_id: value.node_id,
        }
    }
}

impl From<protobuf::LeaderId> for OpenRaftLeaderId {
    fn from(value: protobuf::LeaderId) -> Self {
        OpenRaftLeaderId {
            term: value.term,
            node_id: value.node_id,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                          openraft::OpenRaftLogId <=> protobuf::LogId                           //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftLogId> for protobuf::LogId {
    fn from(value: OpenRaftLogId) -> protobuf::LogId {
        protobuf::LogId {
            leader_id: Some(value.leader_id.into()),
            index: value.index,
        }
    }
}

impl TryFrom<protobuf::LogId> for OpenRaftLogId {
    type Error = Error;
    fn try_from(value: protobuf::LogId) -> Result<OpenRaftLogId> {
        Ok(OpenRaftLogId {
            leader_id: value.leader_id.ok_or(LeaderIdSnafu.build())?.into(),
            index: value.index,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                           NodeIdSet                                            //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<BTreeSet<NodeId>> for protobuf::NodeIdSet {
    fn from(value: BTreeSet<NodeId>) -> protobuf::NodeIdSet {
        protobuf::NodeIdSet {
            node_ids: HashMap::from_iter(value.into_iter().map(|n| (n, ()))),
        }
    }
}

impl From<protobuf::NodeIdSet> for BTreeSet<NodeId> {
    fn from(value: protobuf::NodeIdSet) -> BTreeSet<NodeId> {
        value.node_ids.into_keys().collect()
    }
}

impl From<Vec<NodeId>> for protobuf::NodeIdSet {
    fn from(value: Vec<NodeId>) -> protobuf::NodeIdSet {
        protobuf::NodeIdSet {
            node_ids: HashMap::from_iter(value.into_iter().map(|n| (n, ()))),
        }
    }
}

impl From<NEVec<NodeId>> for protobuf::NodeIdSet {
    fn from(value: NEVec<NodeId>) -> protobuf::NodeIdSet {
        protobuf::NodeIdSet {
            node_ids: HashMap::from_iter(value.into_iter().map(|n| (n, ()))),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                             NodeId                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<protobuf::NodeIdSet> for Vec<NodeId> {
    fn from(value: protobuf::NodeIdSet) -> Vec<NodeId> {
        value.node_ids.into_keys().collect()
    }
}

impl TryFrom<protobuf::NodeIdSet> for NEVec<NodeId> {
    type Error = Error;
    fn try_from(value: protobuf::NodeIdSet) -> Result<NEVec<NodeId>> {
        let mut i = value.node_ids.into_iter();
        let v: NEVec<u64> = i
            .next()
            .map(|(head, _)| (head, i.map(|(node, _)| node).collect::<Vec<u64>>()))
            .ok_or(NodesSnafu.build())?
            .into();
        Ok(v)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                              Node                                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<ClusterNode> for protobuf::Node {
    fn from(value: ClusterNode) -> protobuf::Node {
        protobuf::Node {
            addr: value.addr.to_string(),
        }
    }
}

impl TryFrom<protobuf::Node> for ClusterNode {
    type Error = Error;
    fn try_from(value: protobuf::Node) -> Result<ClusterNode> {
        Ok(ClusterNode {
            addr: value
                .addr
                .parse::<SocketAddr>()
                .context(SocketAddrSnafu { text: value.addr })?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//               OpenRaftMembership <=> protobuf::Membership               //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftMembership> for protobuf::Membership {
    fn from(value: OpenRaftMembership) -> protobuf::Membership {
        protobuf::Membership {
            configs: value
                .get_joint_config()
                .iter()
                // Argghhh... can't see a way to *move* the joint config out of `membership`.
                .cloned()
                .map(|s| s.into())
                .collect(),
            nodes: value.nodes().map(|(i, n)| (*i, n.clone().into())).collect(),
        }
    }
}

impl TryFrom<protobuf::Membership> for OpenRaftMembership {
    type Error = Error;
    fn try_from(value: protobuf::Membership) -> Result<OpenRaftMembership> {
        OpenRaftMembership::new(
            // I need a Vec<BTreeSet<NodeId>>
            value.configs.into_iter().map(|s| s.into()).collect(),
            BTreeMap::from_iter(
                value
                    .nodes
                    .into_iter()
                    .map(|(i, n)| n.try_into().map(|n| (i, n)))
                    .collect::<Result<Vec<(NodeId, ClusterNode)>>>()?,
            ),
        )
        .context(InvalidMembershipSnafu)
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//         StoredOpenRaftMembership <=> protobuf::StoredMembership         //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftStoredMembership> for protobuf::StoredMembership {
    fn from(value: OpenRaftStoredMembership) -> protobuf::StoredMembership {
        protobuf::StoredMembership {
            log_id: (*value.log_id()).map(|id| id.into()),
            membership: Some(value.membership().clone().into()),
        }
    }
}

impl TryFrom<protobuf::StoredMembership> for OpenRaftStoredMembership {
    type Error = Error;
    fn try_from(value: protobuf::StoredMembership) -> Result<OpenRaftStoredMembership> {
        Ok(OpenRaftStoredMembership::new(
            value.log_id.map(|id| id.try_into()).transpose()?,
            value
                .membership
                .ok_or(MembershipSnafu.build())?
                .try_into()?,
        ))
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                            Payload                                             //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftPayload> for protobuf::entry::Payload {
    fn from(value: OpenRaftPayload) -> protobuf::entry::Payload {
        use openraft::EntryPayload;
        match value {
            EntryPayload::Blank => protobuf::entry::Payload::Empty(()),
            EntryPayload::Normal(Request::Init {
                nodes,
                num_virtual,
                slots,
            }) => protobuf::entry::Payload::Normal(protobuf::HashRingRequest {
                payload: Some(protobuf::hash_ring_request::Payload::Init(
                    protobuf::HashRingInit {
                        // Nb. message fields are always optional
                        nodes: Some(nodes.into()),
                        num_virtual: num_virtual.get() as u64,
                        slots: slots
                            .into_iter()
                            .map(|(fin, node_id)| (fin.get() as u32, node_id))
                            .collect(),
                    },
                )),
            }),
            EntryPayload::Normal(Request::InsertNodes { nodes }) => {
                protobuf::entry::Payload::Normal(protobuf::HashRingRequest {
                    payload: Some(protobuf::hash_ring_request::Payload::Insert(
                        protobuf::HashRingInsert {
                            nodes: Some(nodes.into()),
                        },
                    )),
                })
            }
            EntryPayload::Normal(Request::RemoveNodes { nodes }) => {
                protobuf::entry::Payload::Normal(protobuf::HashRingRequest {
                    payload: Some(protobuf::hash_ring_request::Payload::Remove(
                        protobuf::HashRingRemove {
                            nodes: Some(nodes.into()),
                        },
                    )),
                })
            }
            EntryPayload::Normal(Request::SetSlots { slots }) => {
                protobuf::entry::Payload::Normal(protobuf::HashRingRequest {
                    payload: Some(protobuf::hash_ring_request::Payload::Slots(
                        protobuf::SetSlots {
                            slots: slots
                                .into_iter()
                                .map(|(fin, node_id)| protobuf::SlotAssignment {
                                    index: fin.get() as u32,
                                    node: node_id,
                                })
                                .collect(),
                        },
                    )),
                })
            }
            EntryPayload::Membership(membership) => {
                protobuf::entry::Payload::Membership(membership.into())
            }
        }
    }
}

impl TryFrom<protobuf::entry::Payload> for OpenRaftPayload {
    type Error = Error;
    fn try_from(value: protobuf::entry::Payload) -> Result<OpenRaftPayload> {
        Ok(match value {
            protobuf::entry::Payload::Empty(_) => openraft::entry::payload::EntryPayload::Blank,
            protobuf::entry::Payload::Normal(req) => {
                openraft::entry::payload::EntryPayload::Normal(
                    match req.payload.ok_or(PayloadSnafu.build())? {
                        protobuf::hash_ring_request::Payload::Init(hash_ring_init) => {
                            Request::Init {
                                nodes: hash_ring_init
                                    .nodes
                                    .ok_or(NodesSnafu.build())?
                                    .try_into()?,
                                num_virtual: NonZero::new(hash_ring_init.num_virtual as usize)
                                    .context(ZeroVirtualSnafu)?,
                                slots: hash_ring_init
                                    .slots
                                    .into_iter()
                                    .map(|(k, v)| SlotIndex::new(k as usize).map(|fin| (fin, v)))
                                    .collect::<Option<Vec<(SlotIndex, NodeId)>>>()
                                    .ok_or(SlotsSnafu.build())?,
                            }
                        }
                        protobuf::hash_ring_request::Payload::Insert(hash_ring_insert) => {
                            Request::InsertNodes {
                                nodes: hash_ring_insert.nodes.ok_or(NodesSnafu.build())?.into(),
                            }
                        }
                        protobuf::hash_ring_request::Payload::Remove(hash_ring_remove) => {
                            Request::RemoveNodes {
                                nodes: hash_ring_remove.nodes.ok_or(NodesSnafu.build())?.into(),
                            }
                        }
                        protobuf::hash_ring_request::Payload::Slots(slots) => Request::SetSlots {
                            slots: slots
                                .slots
                                .into_iter()
                                .map(|protobuf::SlotAssignment { index, node }| {
                                    SlotIndex::new(index as usize).map(|fin| (fin, node))
                                })
                                .collect::<Option<Vec<(SlotIndex, Option<NodeId>)>>>()
                                .ok_or(SlotsSnafu.build())?,
                        },
                    },
                )
            }
            protobuf::entry::Payload::Membership(membership) => {
                OpenRaftPayload::Membership(membership.try_into()?)
            }
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                             OpenRaftEntry <=> protobuf::Entry                              //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftEntry> for protobuf::Entry {
    fn from(value: OpenRaftEntry) -> protobuf::Entry {
        protobuf::Entry {
            log_id: Some(value.log_id.into()),
            payload: Some(value.payload.into()),
        }
    }
}

impl TryFrom<protobuf::Entry> for OpenRaftEntry {
    type Error = Error;
    fn try_from(value: protobuf::Entry) -> Result<OpenRaftEntry> {
        Ok(OpenRaftEntry {
            log_id: value.log_id.ok_or(LogIdSnafu.build())?.try_into()?,
            payload: value.payload.ok_or(PayloadSnafu.build())?.try_into()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                 OpenRaftVote <=> protobuf::Vote                                //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<OpenRaftVote> for protobuf::Vote {
    fn from(value: OpenRaftVote) -> protobuf::Vote {
        protobuf::Vote {
            leader_id: Some(value.leader_id.into()),
            committed: value.committed,
        }
    }
}

impl TryFrom<protobuf::Vote> for OpenRaftVote {
    type Error = Error;
    fn try_from(value: protobuf::Vote) -> Result<OpenRaftVote> {
        Ok(OpenRaftVote {
            leader_id: value.leader_id.ok_or(LeaderIdSnafu.build())?.into(),
            committed: value.committed,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//              AppendEntriesRequest<TypeConfig> <=> protobuf::AppendEntriesRequest               //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<AppendEntriesRequest<TypeConfig>> for protobuf::AppendEntriesRequest {
    fn from(value: AppendEntriesRequest<TypeConfig>) -> protobuf::AppendEntriesRequest {
        protobuf::AppendEntriesRequest {
            vote: Some(value.vote.into()),
            prev_log_id: value.prev_log_id.map(|x| x.into()),
            entries: value.entries.into_iter().map(|x| x.into()).collect(),
            leader_commit: value.leader_commit.map(|x| x.into()),
        }
    }
}

impl TryFrom<protobuf::AppendEntriesRequest> for AppendEntriesRequest<TypeConfig> {
    type Error = Error;
    fn try_from(value: protobuf::AppendEntriesRequest) -> Result<AppendEntriesRequest<TypeConfig>> {
        Ok(AppendEntriesRequest::<TypeConfig> {
            vote: value.vote.ok_or(VoteSnafu.build())?.try_into()?,
            prev_log_id: value.prev_log_id.map(|id| id.try_into()).transpose()?,
            entries: value
                .entries
                .into_iter()
                .map(|e| e.try_into())
                .collect::<Result<Vec<OpenRaftEntry>>>()?,
            leader_commit: value.leader_commit.map(|id| id.try_into()).transpose()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                     AppendEntriesResponse                                      //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl TryFrom<AppendEntriesResponse<TypeConfig>> for protobuf::AppendEntriesResponse {
    type Error = Error;
    fn try_from(
        value: AppendEntriesResponse<TypeConfig>,
    ) -> Result<protobuf::AppendEntriesResponse> {
        Ok(protobuf::AppendEntriesResponse {
            payload: Some(match value {
                AppendEntriesResponse::Success => {
                    protobuf::append_entries_response::Payload::Success(())
                }
                AppendEntriesResponse::PartialSuccess(log_id) => {
                    protobuf::append_entries_response::Payload::PartialSuccess(
                        protobuf::MaybeLogId {
                            log_id: log_id.map(|id| id.into()),
                        },
                    )
                }
                AppendEntriesResponse::Conflict => {
                    protobuf::append_entries_response::Payload::Conflict(())
                }
                AppendEntriesResponse::HigherVote(vote) => {
                    protobuf::append_entries_response::Payload::HigherVote(vote.into())
                }
            }),
        })
    }
}

impl TryFrom<protobuf::AppendEntriesResponse> for AppendEntriesResponse<TypeConfig> {
    type Error = Error;
    fn try_from(
        value: protobuf::AppendEntriesResponse,
    ) -> Result<AppendEntriesResponse<TypeConfig>> {
        Ok(match value.payload.ok_or(PayloadSnafu.build())? {
            protobuf::append_entries_response::Payload::Success(_) => {
                AppendEntriesResponse::Success
            }
            protobuf::append_entries_response::Payload::PartialSuccess(log_id) => {
                AppendEntriesResponse::PartialSuccess(
                    log_id.log_id.map(|id| id.try_into()).transpose()?,
                )
            }
            protobuf::append_entries_response::Payload::Conflict(_) => {
                AppendEntriesResponse::Conflict
            }
            protobuf::append_entries_response::Payload::HigherVote(vote) => {
                AppendEntriesResponse::HigherVote(vote.try_into()?)
            }
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                  SnapshotMeta<NodeId, ClusterNode> <=> protobuf::SnapshotMeta                  //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<LegacySnapshotMeta<TypeConfig>> for protobuf::SnapshotMeta {
    fn from(value: LegacySnapshotMeta<TypeConfig>) -> protobuf::SnapshotMeta {
        protobuf::SnapshotMeta {
            last_log_id: value.last_log_id.map(|id| id.into()),
            last_membership: Some(protobuf::StoredMembership {
                log_id: (*value.last_membership.log_id()).map(|id| id.into()),
                membership: Some(value.last_membership.membership().clone().into()),
            }),
            snapshot_id: value.snapshot_id,
        }
    }
}

impl TryFrom<protobuf::SnapshotMeta> for LegacySnapshotMeta<TypeConfig> {
    type Error = Error;
    fn try_from(value: protobuf::SnapshotMeta) -> Result<LegacySnapshotMeta<TypeConfig>> {
        Ok(LegacySnapshotMeta::<TypeConfig> {
            last_log_id: value.last_log_id.map(|id| id.try_into()).transpose()?,
            last_membership: value
                .last_membership
                .ok_or(MembershipSnafu.build())?
                .try_into()?,
            snapshot_id: value.snapshot_id,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//            InstallSnapshotRequest<TypeConfig> <=> protobuf::InstallSnapshotRequest             //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<InstallSnapshotRequest<TypeConfig>> for protobuf::InstallSnapshotRequest {
    fn from(value: InstallSnapshotRequest<TypeConfig>) -> protobuf::InstallSnapshotRequest {
        protobuf::InstallSnapshotRequest {
            vote: Some(value.vote.into()),
            meta: Some(value.meta.into()),
            offset: value.offset,
            data: value.data,
            done: value.done,
        }
    }
}

impl TryFrom<protobuf::InstallSnapshotRequest> for InstallSnapshotRequest<TypeConfig> {
    type Error = Error;
    fn try_from(
        value: protobuf::InstallSnapshotRequest,
    ) -> Result<InstallSnapshotRequest<TypeConfig>> {
        Ok(InstallSnapshotRequest::<TypeConfig> {
            vote: value.vote.ok_or(VoteSnafu.build())?.try_into()?,
            meta: value.meta.ok_or(MetaSnafu.build())?.try_into()?,
            offset: value.offset,
            data: value.data,
            done: value.done,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//             InstallSnapshotResponse<NodeId> <=> protobuf::InstallSnapshotResponse              //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<InstallSnapshotResponse<TypeConfig>> for protobuf::InstallSnapshotResponse {
    fn from(value: InstallSnapshotResponse<TypeConfig>) -> protobuf::InstallSnapshotResponse {
        protobuf::InstallSnapshotResponse {
            vote: Some(value.vote.into()),
        }
    }
}

impl TryFrom<protobuf::InstallSnapshotResponse> for InstallSnapshotResponse<TypeConfig> {
    type Error = Error;
    fn try_from(
        value: protobuf::InstallSnapshotResponse,
    ) -> Result<InstallSnapshotResponse<TypeConfig>> {
        Ok(InstallSnapshotResponse::<TypeConfig> {
            vote: value.vote.ok_or(VoteSnafu.build())?.try_into()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                         VoteRequest<NodeId> <=> protobuf::VoteRequest                          //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<VoteRequest<TypeConfig>> for protobuf::VoteRequest {
    fn from(value: VoteRequest<TypeConfig>) -> protobuf::VoteRequest {
        protobuf::VoteRequest {
            vote: Some(value.vote.into()),
            last_log_id: value.last_log_id.map(|id| id.into()),
            leadership_transfer_from: value.leadership_transfer_from.map(Into::into),
        }
    }
}

impl TryFrom<protobuf::VoteRequest> for VoteRequest<TypeConfig> {
    type Error = Error;
    fn try_from(value: protobuf::VoteRequest) -> Result<VoteRequest<TypeConfig>> {
        Ok(VoteRequest::<TypeConfig> {
            vote: value.vote.ok_or(VoteSnafu.build())?.try_into()?,
            last_log_id: value.last_log_id.map(|id| id.try_into()).transpose()?,
            leadership_transfer_from: value
                .leadership_transfer_from
                .map(TryInto::try_into)
                .transpose()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                        VoteResponse<NodeId> <=> protobuf::VoteResponse                         //
////////////////////////////////////////////////////////////////////////////////////////////////////

impl From<VoteResponse<TypeConfig>> for protobuf::VoteResponse {
    fn from(value: VoteResponse<TypeConfig>) -> protobuf::VoteResponse {
        protobuf::VoteResponse {
            vote: Some(value.vote.into()),
            vote_granted: value.vote_granted,
            last_log_id: value.last_log_id.map(|id| id.into()),
        }
    }
}

impl TryFrom<protobuf::VoteResponse> for VoteResponse<TypeConfig> {
    type Error = Error;
    fn try_from(value: protobuf::VoteResponse) -> Result<VoteResponse<TypeConfig>> {
        Ok(VoteResponse::<TypeConfig> {
            vote: value.vote.ok_or(VoteSnafu.build())?.try_into()?,
            vote_granted: value.vote_granted,
            last_log_id: value.last_log_id.map(|id| id.try_into()).transpose()?,
        })
    }
}

////////////////////////////////////////////////////////////////////////////////////////////////////
//                                         Cache Requests                                         //
////////////////////////////////////////////////////////////////////////////////////////////////////

pub fn try_into_cache_insert_request<K: Serialize, V: Serialize>(
    cache: CacheId,
    key: impl Into<K>,
    value: impl Into<V>,
) -> Result<protobuf::CacheInsertRequest> {
    Ok(protobuf::CacheInsertRequest {
        cache_id: cache,
        key: rmp_serde::to_vec_named(&key.into()).context(SerSnafu)?,
        value: rmp_serde::to_vec_named(&value.into()).context(SerSnafu)?,
    })
}

pub fn try_into_cache_lookup_request<K: Serialize>(
    cache_id: CacheId,
    key: impl Into<K>,
) -> Result<protobuf::CacheLookupRequest> {
    Ok(protobuf::CacheLookupRequest {
        cache_id,
        key: rmp_serde::to_vec_named(&key.into()).context(SerSnafu)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log_id(index: u64) -> OpenRaftLogId {
        OpenRaftLogId::new(
            OpenRaftLeaderId {
                term: 4,
                node_id: 7,
            },
            index,
        )
    }

    fn membership() -> OpenRaftMembership {
        OpenRaftMembership::new(
            vec![BTreeSet::from([7])],
            BTreeMap::from([(7, ClusterNode::default())]),
        )
        .expect("the voter has a corresponding node")
    }

    #[test]
    fn vote_request_round_trip_preserves_leadership_transfer() {
        let request = VoteRequest::<TypeConfig> {
            vote: OpenRaftVote::new(5, 8),
            last_log_id: Some(log_id(13)),
            leadership_transfer_from: Some(OpenRaftVote::new_committed(4, 7)),
        };

        let protobuf = protobuf::VoteRequest::from(request.clone());
        let decoded = VoteRequest::<TypeConfig>::try_from(protobuf)
            .expect("the generated protobuf should decode");

        assert_eq!(decoded, request);
    }

    #[test]
    fn legacy_snapshot_metadata_round_trip_preserves_snapshot_id() {
        let metadata = LegacySnapshotMeta::<TypeConfig> {
            last_log_id: Some(log_id(13)),
            last_membership: OpenRaftStoredMembership::new(Some(log_id(12)), membership()),
            snapshot_id: "snapshot-transfer-17".to_owned(),
        };

        let protobuf = protobuf::SnapshotMeta::from(metadata.clone());
        let decoded = LegacySnapshotMeta::<TypeConfig>::try_from(protobuf)
            .expect("the generated protobuf should decode");

        assert_eq!(decoded, metadata);
    }
}
