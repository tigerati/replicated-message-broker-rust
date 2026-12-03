# Replicated Message Broker in Rust

A small educational message broker backed by a **three-node OpenRaft cluster**.
One elected leader orders publishes; a majority of two nodes must durably store
an entry before it can commit. The cluster can resume service after losing any
one broker process. Independent consumers fetch committed messages by offset.

The previous fixed-leader implementation is preserved at commit `12be0ff` on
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

For evaluation only, `broker --standalone` explicitly permits a one-member list.
The default still requires three nodes. This baseline runs the same durable
Raft storage and broker API with a quorum of one; it provides **no replica or
failover tolerance**. Use fresh directories and never change an existing
three-member cluster into standalone mode.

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
and runs as quickly as acknowledgments allow by default. Add `--rate 100` for
at most 100 new row publishes per second. The first row is immediate; later
rows are spaced using a monotonic clock. Slow acknowledgments reduce the
achieved rate, and delays do not cause a catch-up burst. This does not reproduce
historical timestamp intervals or rate-limit transport retries. Rates must be
finite, positive, and at most 1,000,000 events/second.

## Independent consumers

```sh
target/debug/rmb consume --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --data run/storage --name storage --source demo --mode storage
target/debug/rmb consume --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --data run/analytics --name analytics --source demo --mode analytics
```

Each consumer has its own local WAL and `committed.json` checkpoint. Storage mode
prints newly journaled records; analytics reports cumulative `event_counts` and
`product_view_counts`. Product keys are numeric `itemid` values rendered as
strings, counted only for `view` events. Views lacking a numeric item ID remain
in the event total but do not contribute to a product count.
Restart uses complete journal records to restore progress and rebuild analytics.
Terminal output is a convenience view, not a transactional sink: a crash can
suppress output for a record already journaled.

Append `--follow` to poll every 250 ms after reaching the end. Transient cluster
failures are retried for up to 30 seconds per batch; a longer outage exits with
an error. Rerun the consumer with its original directory to resume. The consumer
`--source` is a user-supplied identity label; use a new source and directory for
a different message history.

### PostgreSQL storage consumer

Use `--mode postgres` to insert events into a PostgreSQL database instead of the
local storage journal. Create a dedicated demo database with your PostgreSQL
tools and configure its connection through an environment variable:

```sh
createdb rmb_demo
export RMB_DATABASE_URL='host=127.0.0.1 user=YOUR_POSTGRES_USER dbname=rmb_demo'
target/debug/rmb consume --addr 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 --data run/postgres --name postgres-storage --source demo --mode postgres --follow
```

Replace the connection configuration with your local PostgreSQL credentials.
`--database-env NAME` selects another environment variable. Connection strings
and passwords are not written to checkpoint identities. This implementation
uses unencrypted local/private database connections, consistent with the demo's
trusted-network scope.

The consumer creates `public.rmb_events` if absent; its database role needs the
appropriate schema/table privileges. Rows contain `stream_id`, `event_id`,
`broker_offset`, the original JSON `payload`, and `inserted_at`. The primary key
is `(stream_id,event_id)`; `(stream_id,broker_offset)` is also unique.
`--source` supplies the stream namespace: keep it stable across restarts and
choose a fresh value for a different broker history.

Each batch is one SQL transaction with synchronous commit enabled. Only after
that transaction commits does the consumer atomically replace its local
`next_offset.json` checkpoint. PostgreSQL mode uses a separate directory from
journal-based storage/analytics, and binds it to the consumer/stream/database
identity. It does not advance a journal checkpoint before the external insert.

A crash between SQL commit and checkpoint persistence repeats the batch. Existing
IDs with identical offsets and payloads are accepted without inserting duplicate
rows; conflicting rows cause the whole batch to roll back. A database error
leaves the checkpoint unchanged. A checkpoint-write error stops further processing
until restart, when the database can safely deduplicate the repeated batch.
This is at-least-once processing with idempotent inserts, not a general
exactly-once guarantee for external side effects. Restoring a database to an older
backup requires coordinating the local checkpoint; database recovery is outside
the broker's Raft recovery model.

Inspect results using your PostgreSQL client:

```sql
SELECT stream_id, event_id, broker_offset, payload
FROM public.rmb_events
WHERE stream_id = 'demo'
ORDER BY broker_offset;
```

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
| `postgres_sink.rs` | Transactional database inserts followed by local checkpoint persistence |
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

The default test suite leaves database-dependent tests explicitly ignored. Run
them against a **dedicated test database**, using connection configuration in
`RMB_TEST_DATABASE_URL`:

```sh
cargo test --locked --test postgres_sink -- --ignored --test-threads=1
```

These tests create the application table if needed and use unique test stream
names. They verify database deduplication, batch rollback, checkpoint-write
failure/recovery, consumer restart, and end-to-end ingestion across leader
failover. CI provisions PostgreSQL 16 and runs them explicitly. The local
verification also used an isolated temporary PostgreSQL instance.

Tests include OpenRaft's storage conformance suite; vote, state, and snapshot
persistence; checksums and directory locks; wire membership serialization; and
real three-process tests for leader failure, follower downtime, quorum loss,
full-cluster restart, snapshot catch-up, concurrent deduplication, CSV replay,
independent consumers, product-view counts after restart, and replay pacing.
Integration tests require loopback TCP permission.
CI runs formatting, Clippy, and tests on Linux.

## Reproducible evaluation

See [the measured evaluation](docs/EVALUATION.md) and
[design report](docs/DESIGN.md) for the project evidence.

Build the optimized binary, then use a local Retailrocket CSV. The runner creates
fresh broker directories and owns all processes it starts; it does not attach to
an existing cluster. Output directories must not already exist.

```sh
cargo build --release --locked
python3 scripts/evaluate.py --csv /path/to/events.csv --messages 1000 --trials 3 --recovery --output run/evaluation-comparison
python3 scripts/evaluate.py --csv /path/to/events.csv --messages 10000 --trials 1 --modes replicated --output run/evaluation-10000
```

The first command compares one-node Raft with three-node Raft using three fresh
trials per mode, alternating execution order. The second performs the proposed
10,000-row bounded workload. Both preserve the first N source rows in file order.
The report fingerprints the full CSV, sampled payloads, executable, and source
revision; no dataset download is performed.

`results.json` contains per-trial throughput, nearest-rank median/p95 publish
latency, first/last-100 latency, and consumer catch-up observations. Each trial
also writes an acknowledgment trace and verifies every fetched offset, ID, and
payload. Uncertain requests are marked separately in the trace and abort that
trial rather than being counted as successful.

Publish timing uses one synchronous publisher without concurrent consumers and
excludes startup, final replica catch-up, verification, and consumer drain.
Throughput includes client bookkeeping and trace writes; per-request latency
includes connection setup, redirects/retries, and the success response. Source
event timestamps are not used as execution timestamps.

After publishing, independent storage and analytics consumers drain the history.
Their journals/checkpoints and analytics totals are verified, then reopened to
check restart behavior. Reported lag is the **initial and final lag of these
drain experiments**, not a continuous steady-state lag measurement. PostgreSQL
is covered by integration tests and is not part of these throughput timings.

With `--recovery`, a separate three-node experiment loads at most 200 records,
kills the exact leader child, measures time to the next successful publish,
checks a publish during follower downtime, and abruptly restarts all nodes.
All acknowledged payloads and a deduplicated retry are verified afterward.
Timing includes client retry/startup delays and is specific to the local host.

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
```

## Remaining scope and limits

This is an educational bounded-workload implementation. The full application
history is in memory, and whole-state storage rewrites are expensive. It makes
no throughput claim and has no message retention, dynamic membership CLI, TLS,
or authentication. Cluster IDs and target node IDs detect misrouting, not attacks;
run on a trusted local/private network. Payloads are limited to 16 KiB of JSON
and frames to 2 MiB. Raft traffic has separate admission capacity from clients.

Full-dataset streaming beyond bounded samples, performance optimization, and
the final presentation/report remain separate proposal work. The evaluation
runner supports measured experiments; its output should be reported with the
sample, build, workload, and failure-model limitations above.
