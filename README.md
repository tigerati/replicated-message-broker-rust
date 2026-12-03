# Replicated Message Broker in Rust

A small educational message broker backed by a **three-node OpenRaft cluster**.
One elected leader orders publishes; a majority of two nodes must durably store
an entry before it can commit. The cluster can resume service after losing any
one broker process. Independent consumers fetch committed messages by offset.

The previous fixed-leader implementation is preserved at commit `f99e414` on
`main`. This branch replaces its replication protocol; use **fresh broker data
directories**. There is no automatic conversion of the old broker WALs.

## Build and start three nodes

Requires Rust 1.89+ on macOS or Linux:

```sh
cargo build --locked
```

Run each command in a separate terminal. All nodes must use the identical
cluster ID and member list, with a unique ID, port, and data directory:

```sh
target/debug/rmb broker --id 1 --listen 127.0.0.1:7001 --data run/raft/node1 --cluster demo --members 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

```sh
target/debug/rmb broker --id 2 --listen 127.0.0.1:7002 --data run/raft/node2 --cluster demo --members 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

```sh
target/debug/rmb broker --id 3 --listen 127.0.0.1:7003 --data run/raft/node3 --cluster demo --members 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
```

Bootstrap the new cluster **once**, through the lowest-ID node:

```sh
target/debug/rmb init --addr 127.0.0.1:7001
```

On restart, reuse the same IDs, membership, and directories. Do not run `init`
again. Initialization records all three members; an uninitialized node cannot
accept publishes. Cluster membership changes and disk-loss replacement are not
exposed by this application's CLI.

## Publish, fetch, and replay

Supply all three seed addresses for client failover. A follower returns a leader
hint, and clients retry transient failures against the available seeds. A single
seed also works, but if that endpoint dies the client needs another address.

```sh
target/debug/rmb publish --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --id manual-1 --json '{"event":"view","itemid":42}'
target/debug/rmb fetch --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --offset 0 --limit 64
target/debug/rmb replay --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --csv examples/events.csv --source sample --limit 100
```

The included CSV is a synthetic sample in Retailrocket format. Replay validates
numeric fields and event types (`view`, `addtocart`, `transaction`), accepts an
empty `transactionid`, and assigns stable IDs `<source>:<zero-based-row>`.
Keep input order and source stable on retries. A changed dataset needs a different
source. A malformed row stops replay; earlier rows remain published.

The full [Retailrocket dataset](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset)
is not included or downloaded. Replay reads local files, preserves their order,
and runs as quickly as acknowledgments allow. Configurable replay rate remains
future work.

## Independent consumers

```sh
target/debug/rmb consume --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --data run/storage --name storage --source demo --mode storage
target/debug/rmb consume --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --data run/analytics --name analytics --source demo --mode analytics
```

Each consumer has its own local WAL and `committed.json` checkpoint. Storage mode
prints newly journaled records; analytics reports cumulative event-type counts.
Restart uses complete journal records to restore progress and rebuild analytics.
Terminal output is a convenience view, not a transactional sink: a crash can
suppress output for a record already journaled.

Append `--follow` to poll every 250 ms after reaching the end. Transient cluster
failures are retried for up to 30 seconds per batch; a longer outage exits with
an error. Rerun the consumer with its original directory to resume. The consumer
`--source` is a user-supplied identity label; use a new source and directory for
a different message history.

## Demonstrate failover

Inspect each node with `status`:

```sh
target/debug/rmb status --addr 127.0.0.1:7001
target/debug/rmb status --addr 127.0.0.1:7002
target/debug/rmb status --addr 127.0.0.1:7003
```

Responses show `node_id`, process `pid`, `state`, `leader_id`, `term`, local
`high_watermark`, log/applied positions, and snapshot/purge progress. Status is
a local diagnostic observation, not a quorum-confirmed read of the cluster.

1. Publish several messages and record their successful responses and offsets.
2. Identify the node whose state is `Leader`. Stop that terminal process, or
   terminate its exact reported PID for an abrupt-failure experiment.
3. Repeat the publish/fetch commands using all seed addresses. After an election,
   the two survivors continue serving requests. Previously acknowledged records
   remain retrievable.
4. Restart the stopped node with its original command and directory. It rejoins
   as appropriate and catches up automatically.
5. Stop a follower instead: the remaining majority can continue publishing.
6. Stop two nodes: new writes and quorum-confirmed fetches cannot succeed.
   Restore a majority to resume. A timeout has an unknown publish outcome.

With a 2+1 network partition, only the communicating majority can commit new
writes. An old isolated leader must confirm leadership with a quorum before
serving fetches. Processes on one laptop test process failures, not host failure;
separate machines are needed to survive a machine outage.

## Ordering, retries, and persistence

- Message offsets start at zero and are assigned **when a command is applied to
  the replicated state machine**. They are separate from Raft log indices, which
  also include membership and blank entries.
- A publish succeeds only after Raft commitment and durable leader-side state
  machine application. The third node may still be catching up; commitment needs
  two durable Raft log copies, not all three.
- Deduplication is part of the replicated state machine. The same ID and payload
  returns the original message offset even across elections, snapshots, and
  restarts. The same ID with different content is rejected. Duplicate attempts
  can occupy Raft entries without adding duplicate messages.
- A timeout or failed connection does not prove a publish failed. The client
  retries transient failures using the same event ID. After its retry deadline,
  retry manually with that ID and identical payload. Consumer external side
  effects are not guaranteed exactly once.
- Fetch calls OpenRaft's `ensure_linearizable()` and waits for the necessary
  state-machine application before returning records. It does not serve stale
  follower reads. `high_watermark` is the exclusive end of applied messages;
  requesting it returns an empty batch. Limits must be 1–64.
- Every broker locks its directory and binds it to the node/cluster/member
  identity. Raft votes, logs, commit metadata, state-machine records, event-ID
  index, and snapshots are persisted in `raft.state` with a CRC32 checksum.
- Storage writes atomically replace a whole-state file: sync temporary file,
  rename, then sync the directory. A leftover temporary file is ignored on
  recovery. A corrupt committed file fails closed. Storage I/O failure stops
  further access and is reported to Raft; restart is required.
- Snapshots capture applied state and its deduplication index. They are triggered
  after 64 Raft entries; recent log entries are retained. Lagging replicas can
  receive snapshots in bounded chunks after older Raft logs have been purged.
  This does not delete historical messages from the broker's application state.

Durability assumes a filesystem/device that honors sync operations. Permanent
majority disk loss is outside the recovery model. Never reuse a lost node's ID
with an empty directory as a replacement procedure; membership replacement
needs a separate, controlled design.

## Code and course connections

| Module | Responsibility |
| --- | --- |
| `broker.rs` | Broker operations, bootstrap, leader redirects, quorum-confirmed reads |
| `raft_types.rs` | Publish commands and Raft type configuration |
| `raft_store.rs` | Durable Raft log, votes, message state machine, snapshots |
| `raft_network.rs` | OpenRaft peer RPCs over framed JSON TCP |
| `server.rs` | Async sockets with separate client and peer admission limits |
| `protocol.rs` | Framing, wire envelopes, client retries and leader discovery |
| `client.rs`, `replay.rs` | Independent consumer journals and CSV producer |
| `log.rs` | Checksummed append-only WAL used by consumers |

The design applies GOMs networking/concurrency, RPC duplicate suppression,
ordered replication, consensus/elections, and crash-consistent persistence.
OpenRaft implements the consensus algorithm; this project supplies the message
state machine, durable storage adapter, transport, clients, and experiments.
See the [OpenRaft integration guide](https://docs.rs/openraft/0.9.21/openraft/docs/getting_started/index.html).
The dependency is pinned to the tested 0.9.21 API; upgrades require adapter review.

## Verify

```sh
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

Tests include OpenRaft's storage conformance suite; vote, state, and snapshot
persistence; checksums and directory locks; wire membership serialization; and
real three-process tests for leader failure, follower downtime, quorum loss,
full-cluster restart, snapshot catch-up, concurrent deduplication, CSV replay,
and independent consumers. Integration tests require loopback TCP permission.
CI runs formatting, Clippy, and tests on Linux.

## Remaining scope and limits

This is an educational bounded-workload implementation. The full application
history is in memory, and whole-state storage rewrites are expensive. It makes
no throughput claim and has no message retention, dynamic membership CLI, TLS,
or authentication. Cluster IDs and target node IDs detect misrouting, not attacks;
run on a trusted local/private network. Payloads are limited to 16 KiB of JSON
and frames to 2 MiB. Raft traffic has separate admission capacity from clients.

PostgreSQL ingestion, per-product view counts, configurable replay rate,
standalone-versus-replicated benchmarks, measured results, and the final
presentation/report remain separate proposal work.
