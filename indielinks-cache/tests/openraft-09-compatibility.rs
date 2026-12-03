// Copyright (C) 2026 Michael Herstine <sp1ff@pobox.com>
//
// This file is part of indielinks.
//
// indielinks is free software: you can redistribute it and/or modify it under the terms of the GNU
// General Public License as published by the Free Software Foundation, either version 3 of the
// License, or (at your option) any later version.

use std::{
    collections::{BTreeMap, BTreeSet},
    io::Cursor,
};

use indielinks_cache::types::{ClusterNode, NodeId, Request, Response, TypeConfig};
use openraft::type_config::alias::{EntryOf, SnapshotMetaOf, StoredMembershipOf, VoteOf};
use rmp_serde::to_vec as encode_legacy_fixture;

openraft_09::declare_raft_types!(
    LegacyTypeConfig:
        D = Request,
        R = Response,
        Node = ClusterNode,
        SnapshotData = Cursor<Vec<u8>>,
);

fn round_trip_from_09<Old, New>(old: &Old) -> New
where
    Old: serde::Serialize,
    New: serde::de::DeserializeOwned,
{
    // Production 0.9 stored these values with MessagePack's positional encoding.
    let fixture = encode_legacy_fixture(old).expect("the 0.9 value should serialize");
    rmp_serde::from_slice(&fixture).expect("OpenRaft 0.10 should read the 0.9 fixture")
}

fn legacy_log_id(index: u64) -> openraft_09::LogId<NodeId> {
    openraft_09::LogId::new(
        openraft_09::CommittedLeaderId {
            term: 3,
            node_id: 7,
        },
        index,
    )
}

fn legacy_membership() -> openraft_09::Membership<NodeId, ClusterNode> {
    openraft_09::Membership::new(
        vec![BTreeSet::from([7])],
        BTreeMap::from([(7, ClusterNode::default())]),
    )
}

#[test]
fn reads_openraft_09_vote() {
    let vote = round_trip_from_09::<_, VoteOf<TypeConfig>>(
        &openraft_09::Vote::<NodeId>::new_committed(3, 7),
    );

    assert_eq!(vote, VoteOf::<TypeConfig>::new_committed(3, 7));
}

#[test]
fn reads_openraft_09_entry() {
    let entry =
        round_trip_from_09::<_, EntryOf<TypeConfig>>(&openraft_09::Entry::<LegacyTypeConfig> {
            log_id: legacy_log_id(11),
            payload: openraft_09::EntryPayload::Blank,
        });

    assert_eq!(entry.log_id.index, 11);
    assert!(matches!(entry.payload, openraft::EntryPayload::Blank));
}

#[test]
fn reads_openraft_09_membership() {
    let membership =
        round_trip_from_09::<_, openraft::Membership<NodeId, ClusterNode>>(&legacy_membership());
    assert_eq!(membership.voter_ids().collect::<Vec<_>>(), vec![7]);

    let stored = round_trip_from_09::<_, StoredMembershipOf<TypeConfig>>(
        &openraft_09::StoredMembership::new(Some(legacy_log_id(12)), legacy_membership()),
    );
    assert_eq!(stored.log_id().map(|log_id| log_id.index), Some(12));
    assert_eq!(stored.membership().voter_ids().collect::<Vec<_>>(), vec![7]);
}

#[test]
fn reads_openraft_09_snapshot_metadata() {
    let metadata =
        round_trip_from_09::<_, SnapshotMetaOf<TypeConfig>>(&openraft_09::SnapshotMeta {
            last_log_id: Some(legacy_log_id(13)),
            last_membership: openraft_09::StoredMembership::new(
                Some(legacy_log_id(12)),
                legacy_membership(),
            ),
            snapshot_id: "0.9-snapshot".to_owned(),
        });

    assert_eq!(metadata.last_log_id.map(|log_id| log_id.index), Some(13));
    assert_eq!(
        metadata.last_membership.log_id().map(|log_id| log_id.index),
        Some(12)
    );
}
