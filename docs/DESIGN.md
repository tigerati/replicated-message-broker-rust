# Design and evaluation report

## Project objective

This project implements a durable ordered message stream in Rust. A replay
producer submits historical e-commerce events, and independent consumers fetch
them by offset. PostgreSQL ingestion demonstrates a durable external sink, while
an analytics consumer counts event types and views per product.

The original proposal used one fixed leader and one backup. The implemented
extension uses three voting brokers with OpenRaft so a communicating majority
can elect a new leader after one process fails. A separate one-node Raft mode is
an explicit experimental baseline and has no replication fault tolerance.

## Architecture and responsibilities

The broker uses Tokio for network concurrency and length-prefixed JSON over TCP.
Clients know seed addresses and follow leader hints. The default configuration
contains exactly three fixed voting members. Only an explicit `--standalone`
flag permits a one-member experiment.

```mermaid
flowchart LR
    P[CSV replay producer] --> L[Elected leader]
    subgraph R[Three broker processes]
        L --> F1[Follower]
        L --> F2[Other follower]
    end
    L --> S[Storage consumer]
    L --> A[Analytics consumer]
    S --> DB[(PostgreSQL)]
```

Arrows show conceptual event flow. Consumers actively fetch batches; the broker
does not push them. Roles change after elections, and peer RPCs also carry votes,
heartbeats, acknowledgments, and snapshots beyond the arrows shown here.

OpenRaft supplies elections, terms, replication, commitment rules, and leader
checks. Application code supplies peer transport, durable storage, the message
state machine, retries, and consumers. This is an application of a Raft library,
not an independently implemented consensus protocol.

| Component | Responsibility |
| --- | --- |
| `broker.rs` | Validation, bootstrap, leader routing, publishing and strong reads |
| `raft_store.rs` | Persistent votes/logs, message application, snapshots |
| `raft_network.rs` | Peer RPC delivery with cluster/destination checks |
| `protocol.rs`, `server.rs` | Framing, async admission limits, client retries |
| `replay.rs` | Stable source-row identifiers and optional replay pacing |
| `client.rs` | Independent journal checkpoints and analytics |
| `postgres_sink.rs` | SQL batch commit before local checkpoint advancement |

## Ordering and publish acknowledgment

A publish contains an event ID and JSON payload. Validation bounds the ID and
payload sizes. The leader proposes a command to Raft. After majority commitment,
the replicated state machine applies that command, assigns the next application
offset, persists its state, and returns the result to the client.

Application offsets are independent of Raft indices. Membership entries, blank
entries, and repeated commands may occupy Raft indices without creating messages.
Every replica derives the same application offsets by applying commands in the
same committed order.
This is ingestion/commit order, not sorting by the payload's historical event
timestamp. Replay preserves CSV row order even when timestamps are out of order.

The state machine also maintains an event-ID index. An identical ID/payload
returns the original offset; a changed payload is an error. This metadata is
included in snapshots and persistence, so retries remain consistent after an
election or restart. A missing reply still has an unknown outcome: the client
retries with the same ID rather than assuming that nothing committed.

## Fetch and independent consumer progress

The leader calls `ensure_linearizable()` before reading applied message state.
This confirms leadership with a quorum and waits for the required application
progress. A follower redirects clients. An isolated old leader cannot simply
serve its local copy as a fresh cluster read.

Fetch returns at most 64 records, a next offset, and an exclusive high watermark.
Reading leaves the log intact. Each consumer maintains its own progress, so
pausing one consumer does not consume or advance another consumer's messages.

Journal-based consumers persist complete records and recover their next offset
from that durable journal. Analytics reconstructs event/product counts from it.
Terminal output is a view of the journal, not a transactional external sink.

The PostgreSQL consumer instead inserts a fetched batch in one SQL transaction,
then atomically saves a local checkpoint. A crash between these steps repeats
the batch. A unique `(stream_id,event_id)` key prevents duplicate rows, while
offset/payload comparison rejects conflicting reuse. This gives idempotent
insertion under at-least-once delivery, not arbitrary exactly-once side effects.

## Storage and recovery

The Raft adapter atomically replaces a CRC32-protected whole-state file. Votes,
logs, commit metadata, applied messages, ID index, and snapshots share that file.
Writes sync the temporary file, rename it, and sync the directory before
reporting persistence. Storage errors stop further access until restart.

Recovery validates the checksum and application offset/ID index. Snapshot
transfer lets a replica catch up after older Raft log entries have been purged.
Snapshots retain the full message history at the application level.

This intentionally simple storage choice rewrites increasing amounts of data.
The benchmark records first/last-100 publish latency to expose growth effects.
A segmented WAL or transactional embedded store is a future optimization, with
the same durability ordering and storage conformance requirements.

## Failure model and correctness criteria

Assumptions are crash-stop/restart processes, intact persistent files, trusted
nodes/network, and a filesystem/device honoring synchronization. The local
experiment runs all processes on one host. It does not test host loss, power
failure, permanent majority disk loss, or malicious peers.

The required invariants are:

1. Each application offset identifies the same committed message on every
   up-to-date replica.
2. Every successfully acknowledged event remains retrievable after supported
   process restarts.
3. A majority is necessary for new commitment and quorum-confirmed fetches.
4. A retry with the same ID/payload does not create another application message.
5. Consumers resume independently; PostgreSQL checkpoint advancement follows
   database commit.

## Verification

Automated tests cover OpenRaft storage conformance, persistent votes/state,
snapshot installation, corruption rejection, directory locking, numeric member
ID serialization, and three-process failure/recovery scenarios. They also cover
concurrent deduplication, CSV validation/pacing, independent checkpoints, product
counts after restart, and explicit standalone-mode validation.

Database-specific tests use an isolated PostgreSQL instance. They exercise batch
rollback, deduplicated replay after a stale checkpoint, checkpoint-write failure,
consumer restart, and database ingestion across a Raft leader change.

## Course connections

- GOMs Lecture 4, slides 19-21: serialized operations, synchronous replication,
  and the communication/availability costs of strong consistency.
- Lecture 5, slides 9-16: unknown RPC outcomes, stable request IDs, and persisted
  duplicate detection.
- Lecture 7, slides 8 and 14-15: primary/backup ordering and the need to avoid
  competing primaries during recovery.
- Lectures 8-9: majority quorums, terms, elections, persistent Raft state, and
  snapshots. These mechanisms support automatic leader changes here.
- Lecture 12, slides 25-27: persistence ordering and crash-consistency validation.

## Evaluation methodology

`scripts/evaluate.py` runs fresh isolated processes and directories, loads the
first N CSV rows in original order, and records dataset/sample/binary/source
fingerprints. Release builds compare one-node Raft against three-node Raft with
the same application, transport, and persistence code. This baseline includes
Raft's local overhead; it is not a raw disk benchmark.

One publisher sends requests synchronously without concurrent consumers during
publish timing. Throughput includes client bookkeeping and acknowledgment-trace
writes. Per-request latency includes connection setup and redirects/retries.
Startup, final catch-up, verification, and consumer drain are timed separately.
Median/p95 use nearest-rank percentiles and current monotonic execution time.

Consumers drain the completed history afterward. Their reported lag describes
initial backlog and final catch-up, not continuous steady-state behavior.
Verification compares every message offset, ID, and payload and validates the
consumer WAL checksums/checkpoints and expected analytics counts.

The separate recovery experiment kills only the runner-owned leader process,
measures time to the next successful publish, tests follower downtime, and
restarts all brokers. Recovery duration includes client retry and process startup
delays, not only the internal election timer.

See [the evaluation results](EVALUATION.md) for measured values and sample limits.
