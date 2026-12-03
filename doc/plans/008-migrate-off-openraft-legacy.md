# Migrate off `openraft-legacy`

Status: **planned; not implemented**.

## Goal and success criterion

Replace `openraft-legacy` with OpenRaft 0.10's native `RaftNetworkV2` interface while preserving
Raft storage, cache behavior, and the ability of lagging nodes to catch up from a snapshot.

The migration is complete when:

- `indielinks-cache` implements `RaftNetworkV2<TypeConfig>` directly;
- the application transports use OpenRaft's native append, vote, and full-snapshot contracts;
- no crate in the workspace depends directly or transitively on `openraft-legacy`;
- the cache integration tests cover elections, replication, snapshot catch-up, and restart; and
- existing OpenRaft 0.10 data can be reopened without purging or reinitializing the cluster.

This is a network migration. It must not change the durable vote, log, committed-log, state
machine, or snapshot formats established by `007-raft-0.10-upgrade.md`.

## Deployment constraint

Continue to require the cold restart documented in `007-raft-0.10-upgrade.md`: stop every node,
upgrade every node, and then restart the cluster. Mixed binaries are unsupported. This permits a
clean replacement of the Raft RPC protocol without maintaining two protocols or retaining the
legacy crate for rolling compatibility.

If this work ships after the OpenRaft 0.10 upgrade has already been deployed, it requires another
cold restart. Supporting a rolling migration would be a separate project: it would require
versioned RPC endpoints and both client protocols until every node had been upgraded.

## Current state

`openraft-legacy` currently provides two facilities:

1. `network_v1::Adapter`, which wraps `indielinks-cache`'s V1 `RaftNetwork` implementation and
   presents it to OpenRaft as `RaftNetworkV2`.
2. The chunked snapshot sender and receiver, including `InstallSnapshotRequest`,
   `InstallSnapshotResponse`, `SnapshotReceiverFactory`, and `ChunkedSnapshotReceiver`.

The dependency appears in the workspace manifest, `indielinks-cache`, and `indielinks`.
Legacy types cross the following boundaries:

- `indielinks-cache/src/network.rs` exposes V1 append and chunked-snapshot methods through its
  application-facing `Client` trait and returns an `Adapter` from `RaftNetworkFactory`.
- `indielinks-cache/src/raft.rs` implements the legacy snapshot receiver and exposes the V1
  append/snapshot server entry points.
- `indielinks/src/cache.rs` implements the client side over tonic.
- `indielinks/src/grpc.rs` implements the server side over tonic.
- `indielinks/src/protobuf-interop.rs` translates the legacy messages.
- `indielinks/proto/indielinks.proto` defines the V1 append response and chunked snapshot RPC.
- The in-memory and on-disk cache test binaries implement the same protocol over JSON/HTTP.

The target architecture keeps `indielinks-cache` independent of any concrete transport. It
defines a Rust client contract in terms of native OpenRaft 0.10 types; `indielinks` implements that
contract with gRPC, and the cache test binaries implement it with HTTP.

## Decisions

1. Implement `openraft::network::RaftNetworkV2<TypeConfig>` directly on the existing
   `Connection<C>` type. Do not copy the legacy adapter into the repository.
2. Begin with unary `append_entries` and use `RaftNetworkV2`'s default sequential
   `stream_append`. Native bidirectional append streaming is an independent performance
   improvement and is outside this migration.
3. Use `openraft::raft::StreamAppendResult<TypeConfig>` as the wire-level append result. It
   preserves the accepted log identifier and represents conflicts and higher votes, while
   deliberately omitting OpenRaft's optional conflict hint. A follower that omits the hint is
   still correct; the leader falls back to probing for the matching log.
4. Make full-snapshot fragmentation a transport responsibility. The network implementation
   receives a complete `Snapshot<Cursor<Vec<u8>>>`; the gRPC implementation streams bounded data
   frames, and the receiver calls `Raft::install_full_snapshot` only after receiving the complete
   snapshot.
5. Preserve the current 200 ms retry backoff explicitly in the native network implementation.
   Switching to `Config::backoff` should be a deliberate, separately reviewed behavior change.
6. Preserve the current behavior for optional V2 operations. Let `pre_vote` use OpenRaft's
   compatibility default, and let `transfer_leader` retain the current unimplemented/unreachable
   behavior. Add those RPCs separately before enabling the corresponding features.
7. Apply `RPCOption::soft_ttl()` in the transport. Unary RPCs use it as their request deadline;
   full-snapshot transfer uses it as a setup and idle-progress timeout rather than as a limit on
   the duration of the entire stream.

## Target wire contracts

### AppendEntries

Keep `AppendEntriesRequest` unchanged. Replace the legacy response with a protobuf message that
maps exactly to `StreamAppendResult<TypeConfig>`:

```proto
message AppendResult {
    oneof result {
        MaybeLogId accepted = 1;
        LogId conflict = 2;
        Vote higher_vote = 3;
    }
}
```

`accepted.log_id` is the last log identifier accepted by the follower. It may be absent when no
log identifier is acknowledged. `conflict` is the rejected request's `prev_log_id`.

Change the gRPC `AppendEntries` return type to `AppendResult`. Retire the old
`AppendEntriesResponse` definition and reserve its removed field numbers if the message name is
retained. Conversion code must match every `StreamAppendError` variant explicitly so a later
OpenRaft addition causes a compile error rather than being silently discarded.

### Full snapshot

Replace the unary legacy `InstallSnapshot` RPC with a client-streaming `InstallFullSnapshot` RPC:

```proto
message FullSnapshotHeader {
    Vote vote = 1;
    SnapshotMeta meta = 2;
    uint64 size_bytes = 3;
}

message FullSnapshotFrame {
    oneof payload {
        FullSnapshotHeader header = 1;
        bytes data = 2;
    }
}

message SnapshotResponse {
    Vote vote = 1;
}

service GrpcService {
    rpc InstallFullSnapshot(stream FullSnapshotFrame) returns (SnapshotResponse) {}
}
```

The first frame must contain exactly one header. Every subsequent frame must contain data. End of
stream marks the end of the snapshot; an empty snapshot consists of a zero-length header followed
by a clean end of stream. Reject a second header, data before the header, a missing header,
malformed metadata, more data than `size_bytes`, and a stream that ends before `size_bytes` have
arrived. Convert `size_bytes` to `usize` with a checked conversion, reject sizes that the process
cannot represent, and use fallible buffer reservation so allocation failure becomes an error.

`SnapshotMeta` should contain only OpenRaft 0.10's `last_log_id` and `last_membership`. Remove the
legacy `snapshot_id`; reserve its protobuf field number. The gRPC stream itself identifies one
transfer, so an application-level snapshot identifier is unnecessary.

On the sender, choose bounded frame sizes from `RPCOption::snapshot_chunk_size()` when present and
otherwise from a named local default below tonic's message-size limit. Observe the cancellation
future while reading and sending. On cancellation, drop the stream and return
`StreamingError::Closed`.

On the receiver, accumulate the bytes into the state machine's `Cursor<Vec<u8>>`, construct the
native `Snapshot`, and call:

```rust
raft.install_full_snapshot(vote, snapshot).await
```

Return the resulting `SnapshotResponse` unchanged. Do not return success after merely receiving
or staging the bytes: OpenRaft treats success as proof that the target has installed the snapshot
or already durably holds the covered logs.

The HTTP test transports may use an owned request containing `{ vote, meta, data }` in one JSON
request because their snapshots are test data. They must still call the same native
`install_full_snapshot` entry point.

## Detailed task list

### 1. Introduce native network types in `indielinks-cache`

- In `indielinks-cache/src/network.rs`, remove all imports and re-exports from
  `openraft_legacy::network_v1`.
- Re-export or locally alias the native request and response types needed by applications:
  `AppendEntriesRequest`, `AppendResult`, `StreamAppendResult`, `VoteRequest`, `VoteResponse`,
  `SnapshotResponse`, `Snapshot`, `SnapshotMeta`, `Vote`, `RPCError`, `StreamingError`, and
  `RPCOption`.
- Change `Client::append_entries` to return `AppendResult<TypeConfig>` and native
  `RPCError<TypeConfig>`.
- Replace `Client::install_snapshot` with `Client::full_snapshot`. Mirror the required V2 inputs:
  the leader vote, `Snapshot<TypeConfig, Cursor<Vec<u8>>>`, cancellation future, and `RPCOption`.
  Return `SnapshotResponse<TypeConfig>` or `StreamingError<TypeConfig>`.
- Keep the cache-specific `cache_insert` and `cache_lookup` methods unchanged.
- Update `null_client` for the new method signatures. Its Raft methods remain unreachable in a
  one-node cluster, but their signatures must compile against the native API.

### 2. Replace the adapter with `RaftNetworkV2`

- Implement `RaftNetworkV2<TypeConfig>` directly for `Connection<C>`.
- Set `type SnapshotData = Cursor<Vec<u8>>`.
- Forward `append_entries`, `vote`, and `full_snapshot` to the underlying application `Client`,
  unboxing errors only where the public `Client` contract still boxes them.
- Do not override `stream_append` initially; verify that OpenRaft selects its sequential adapter.
- Implement `backoff()` as an infinite 200 ms backoff to preserve the legacy adapter's behavior.
- Leave `pre_vote` and `transfer_leader` at the behavior described in the Decisions section.
- Change `RaftNetworkFactory::Network` from
  `Adapter<TypeConfig, Connection<_>, Cursor<Vec<u8>>>` to `Connection<_>`.
- Verify that the factory's default `new_heartbeat_client` and `new_snapshot_client` create
  independent client values. Override them only if inspection shows the concrete client shares a
  nonmultiplexed connection that can cause head-of-line blocking.

### 3. Replace the receiving API in `CacheNode`

- In `indielinks-cache/src/raft.rs`, remove the legacy append response, install-snapshot,
  receiver, and receiver-factory imports.
- Delete `SnapshotReceiverFactory` for `StateMachineStorage`; it is not part of the native V2
  storage contract.
- Change `CacheNode::append_entries` to return OpenRaft's native `AppendResult<TypeConfig>` from
  `Raft::append_entries` without translating through the legacy response.
- Replace `CacheNode::install_snapshot` with `CacheNode::install_full_snapshot`, accepting a vote
  and complete native snapshot and forwarding them to `Raft::install_full_snapshot`.
- Keep state-machine snapshot construction, persistence, installation, and restart recovery
  unchanged.

### 4. Redesign protobuf conversions

- Update `indielinks/proto/indielinks.proto` with `AppendResult`, `FullSnapshotHeader`,
  `FullSnapshotFrame`, and `SnapshotResponse`; update the service methods accordingly.
- Remove the legacy `InstallSnapshotRequest` and `InstallSnapshotResponse` definitions. Reserve
  removed message field numbers rather than reusing them.
- In `indielinks/src/protobuf-interop.rs`, remove `LegacySnapshotMeta` and every conversion whose
  source or destination is an `openraft-legacy` type.
- Add conversions between native `SnapshotMeta<TypeConfig>` and protobuf `SnapshotMeta`.
- Add explicit conversions between native `StreamAppendResult<TypeConfig>` and protobuf
  `AppendResult`.
- Add conversions for `SnapshotResponse<TypeConfig>` and the full-snapshot header.
- Keep existing vote, log identifier, entry, membership, and vote-request conversions.
- Add focused round-trip tests for every append result variant, optional accepted log identifier,
  snapshot metadata with and without `last_log_id`, and snapshot response votes.

### 5. Implement the gRPC sender

- In `indielinks/src/cache.rs`, change `GrpcClient::append_entries` to decode protobuf
  `AppendResult`, convert it to `StreamAppendResult`, and then convert its error into native
  `AppendError` for the `AppendResult` required by `Client`.
- Implement `GrpcClient::full_snapshot` as a tonic client-streaming call.
- Send one header followed by bounded data frames read from the `Cursor<Vec<u8>>`.
- Race setup and progress against the cancellation future and the applicable soft TTL. Map
  cancellation to `StreamingError::Closed`, connection failure to `Unreachable` when appropriate,
  and other tonic failures to `Network` or `Timeout` consistently with existing RPC mapping.
- Ensure a canceled or failed call cannot leave a partially consumed response attached to a
  connection reused by a later snapshot call. Tonic streams are independent HTTP/2 streams, so
  dropping the failed stream should be sufficient; cover this assumption with a retry test.
- Apply `RPCOption::soft_ttl()` to append and vote calls as well as snapshot setup/progress.

### 6. Implement the gRPC receiver

- In `indielinks/src/grpc.rs`, change `append_entries` to return protobuf `AppendResult` produced
  from the native result.
- Replace the legacy `install_snapshot` handler with the client-streaming
  `install_full_snapshot` handler.
- Validate the frame ordering described in Target wire contracts and reject invalid streams with
  `tonic::Status::invalid_argument`.
- Treat transport errors and incomplete streams as failures and discard accumulated bytes.
- After clean completion, construct `Snapshot<Cursor<Vec<u8>>>`, call
  `CacheNode::install_full_snapshot`, and return its vote in `SnapshotResponse`.
- Do not hold the `CacheNode` write lock while receiving network bytes. Acquire access only when
  invoking the completed Raft operation.

### 7. Port the HTTP cache test transports

- Update `tests-indielinks-cache/src/bin/in-memory.rs` and `on-disk.rs` to implement the native
  `Client` signatures.
- Change the append endpoint to serialize `StreamAppendResult<TypeConfig>` rather than the legacy
  response.
- Replace the chunked install endpoint with a full-snapshot endpoint carrying the vote, metadata,
  and byte vector.
- Have the server reconstruct the native snapshot and call `CacheNode::install_full_snapshot`.
- Preserve the cache insert/lookup endpoints and all non-Raft behavior.

### 8. Remove the dependency and update documentation

- Remove `openraft-legacy` from the workspace dependencies in `Cargo.toml`.
- Remove it from `indielinks-cache/Cargo.toml` and `indielinks/Cargo.toml`.
- Regenerate `Cargo.lock` and confirm `cargo tree -i openraft-legacy` reports that the package is
  absent.
- Rewrite the networking section of `indielinks-cache/src/_docs.rs` around `RaftNetworkV2`, native
  full snapshots, and the separation between the transport-neutral library and application-owned
  wire formats.
- Update `HACKING.org` if its cluster or snapshot troubleshooting instructions mention the legacy
  RPC.
- Add an `UNRELEASED` NEWS entry only if this migration changes an already-released deployment
  procedure. If it ships as part of the still-unreleased 0.10 upgrade, fold the detail into that
  existing entry instead of announcing a second user-visible change.

## Tests

Add focused tests that directly demonstrate the new boundary:

1. Protobuf append-result round trips for accepted `Some(log_id)`, accepted `None`, conflict, and
   higher vote.
2. Snapshot metadata and response round trips without a legacy snapshot identifier.
3. Full-snapshot receive tests for an empty snapshot, several data frames, data before header,
   duplicate header, missing header, malformed metadata, and interrupted stream.
4. A sender cancellation test proving it returns `StreamingError::Closed` and does not install a
   partial snapshot.
5. A retry test proving a canceled or failed snapshot transfer does not contaminate the next
   transfer on the same client.
6. A higher-vote snapshot response test proving the leader receives the response unchanged.
7. A cache-cluster test that forces snapshot catch-up: create enough committed state to form a
   snapshot, purge the covered logs, start or restart a lagging node, and verify that it receives
   and installs the snapshot before serving the expected cache state.
8. Existing election, heartbeat, append, membership, cache operation, and restart tests.

Do not add tests that merely reproduce type conversions already enforced by the compiler. Focus
on wire semantics, cancellation, error mapping, and observable cluster recovery.

## Validation order

Run in this order so failures stay attributable:

1. `cargo fmt --check`
2. focused `indielinks-cache` unit and storage tests
3. focused protobuf interoperability tests
4. in-memory and on-disk cache integration tests
5. the single-fixture `010raft_ops` cache test
6. snapshot catch-up and restart tests
7. `cargo test --workspace --exclude indielinks-fe`
8. `admin/run-linters`
9. `admin/cargo-build-test-smoke` when Docker services are available
10. `cargo tree -i openraft-legacy`, which must report that no package matches

Use the bugfix stack wrappers and fixture-specific environment described in `AGENTS.md`; do not
run cluster fixtures concurrently against the same stack.

For the focused Raft operation test, use one fixture and retain the per-node logs:

```bash
time systemd-run --user -p CPUQuota=800% --pipe --pty --same-dir \
  -E PATH="$PATH" \
  -E INDIELINKS_TEST_FIXTURES=dynamodb-cluster \
  -E INDIELINKS_CACHE_TESTS_CONFIG="conf/cache-tests-${worktree_name}-dev.toml" \
  -E INDIELINKS_CACHE_TESTS_NO_ASYNC=t \
  -E RUST_LOG="${rust_log}" \
  -- cargo test -p tests-indielinks --test=cache-tests 010raft_ops
```

For the `bugfix` stack, inspect retained node logs under
`/tmp/indielinks-bugfix-{0,1,2,3,4}/` after a failure.

## Completion checklist

- [ ] `Connection<C>` implements native `RaftNetworkV2<TypeConfig>`.
- [ ] Append RPCs carry the native accepted log identifier and native rejection semantics.
- [ ] Snapshot transmission uses `full_snapshot` and `install_full_snapshot` end to end.
- [ ] Cancellation and soft TTLs are enforced by each transport.
- [ ] No partial snapshot is installed or acknowledged.
- [ ] Existing OpenRaft 0.10 data reopens without migration or reinitialization.
- [ ] The forced snapshot catch-up integration test passes.
- [ ] `openraft-legacy` is absent from manifests, the lockfile, and `cargo tree`.
- [ ] Design and operational documentation describe only the native network path.

## Sources

- OpenRaft `RaftNetworkV2`:
  https://docs.rs/openraft/latest/openraft/network/v2/trait.RaftNetworkV2.html
- OpenRaft `NetSnapshot`:
  https://docs.rs/openraft/latest/openraft/network/trait.NetSnapshot.html
- OpenRaft `Raft::append_entries` and `Raft::install_full_snapshot`:
  https://docs.rs/openraft/latest/openraft/raft/struct.Raft.html
- OpenRaft `StreamAppendResult`:
  https://docs.rs/openraft/latest/openraft/raft/type.StreamAppendResult.html
- OpenRaft 0.9 to 0.10 upgrade guide:
  https://docs.rs/openraft/latest/openraft/docs/upgrade_guide/upgrade_09_10/
