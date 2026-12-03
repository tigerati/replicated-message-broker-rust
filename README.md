# Replicated Message Broker in Rust

A runnable educational broker with one topic, one partition, one fixed leader,
and one backup. Publishers send JSON events; independent consumers fetch ordered
batches by offset and keep durable local journals and checkpoints.

## Run the demo

Requires Rust 1.89+ on macOS or Linux. Build once:

```sh
cargo build --locked
```

Start the backup and leader in separate terminals:

```sh
target/debug/rmb broker --role backup --listen 127.0.0.1:7001 --data run/backup --cluster demo
```

```sh
target/debug/rmb broker --role leader --listen 127.0.0.1:7000 --data run/leader --cluster demo --backup 127.0.0.1:7001
```

Replay the included synthetic sample in Retailrocket format:

```sh
target/debug/rmb replay --addr 127.0.0.1:7000 --csv examples/events.csv --source sample --limit 100
target/debug/rmb fetch --addr 127.0.0.1:7000 --offset 0 --limit 64
target/debug/rmb status --addr 127.0.0.1:7000
```

Run two consumers. Each starts at zero and resumes from its own directory:

```sh
target/debug/rmb consume --addr 127.0.0.1:7000 --data run/storage --name storage --source demo --mode storage
target/debug/rmb consume --addr 127.0.0.1:7000 --data run/analytics --name analytics --source demo --mode analytics
```

The storage consumer prints newly journaled records as JSON lines. Analytics
reports cumulative event counts. Append `--follow` to poll every 250 ms after
reaching the end. Without it, consumers drain the available log and exit.
Connection errors exit with a nonzero status; rerunning resumes from the journal.

Publish arbitrary JSON events directly:

```sh
target/debug/rmb publish --addr 127.0.0.1:7000 --id manual-1 --json '{"event":"view","itemid":42}'
```

Use `target/debug/rmb help` for all commands. Addresses use numeric IPs.

## Delivery and recovery

- Offsets are contiguous and zero-based. `high_watermark` is the exclusive end
  of the leader's committed log; fetch `next_offset` is the next position to
  request. Fetching at the watermark returns an empty batch. Offsets beyond it
  and limits outside 1–64 are errors.
- The leader syncs its WAL, sends the record to the backup, waits for the backup
  WAL sync, and atomically persists its commit watermark before acknowledging
  the publisher. Fetch serves committed records only.
- Before each publish, the leader compares the entire overlapping replica
  history and sends the missing suffix. Run explicit reconciliation with
  `target/debug/rmb sync --addr 127.0.0.1:7000`. Conflicting or ahead replicas
  cause an error and require manual recovery; records are never overwritten.
- If the backup is down, publishing fails while committed records remain
  fetchable. After restart, sync or the next publish catches up the backup.
  If the leader stops, service waits for that same leader. The backup rejects
  public fetch/publish and is never promoted. Its status reports local log
  length; only the leader owns a public commit watermark.
- A failed or timed-out publish may already be durable; later reconciliation
  can commit it. Retry with the **same event ID and payload** to obtain its
  original offset. Reusing an ID with different content is rejected. This is
  broker deduplication, not exactly-once external processing.
- Each consumer's durable WAL is its storage sink. Its `committed.json` stores
  the next offset. On restart, complete journal records restore the checkpoint
  even if the process died before updating it. Analytics rebuilds from this
  journal, avoiding double counts. Terminal output is a convenience view, not
  a transactional sink: a crash can suppress output already journaled.
- Data directories are exclusively locked and bound to their cluster/role or
  consumer name/source. Use a fresh cluster ID and consumer source for a new
  history; `--source` on consumers is a user-supplied identity label.

WAL records have length framing and CRC32 checksums. Recovery truncates only an
incomplete final record, rejects complete corruption and non-contiguous offsets,
and fails if the commit watermark exceeds the recovered log. Appends are synced;
watermark updates use file sync, rename, and directory sync. Durability assumes
a filesystem/device that honors sync operations.

## Historical CSV input

Replay accepts the Retailrocket `events.csv` header:

```csv
timestamp,visitorid,event,itemid,transactionid
1433221332117,257597,view,355908,
```

Numeric fields are validated, `transactionid` may be empty, and event types are
`view`, `addtocart`, or `transaction`. CSV quoting is supported. `--limit` bounds
the rows published. Replay preserves input order and runs as fast as acknowledgements
allow; it does not reproduce historical time intervals. IDs are
`<source>:<zero-based-row>`. Keep the source and input order stable when retrying;
use another source for a different dataset. A malformed later row stops replay;
earlier rows remain published and can be safely retried.

The full [Retailrocket dataset](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset)
is not included or downloaded. Replay reads local files without external API calls.

## Verify

```sh
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
```

Tests cover WAL recovery/corruption/locking, wire framing, real TCP processes,
CSV replay and deduplication, concurrent publishers, backup outages, termination
and restart, uncommitted suffix recovery, ambiguous publish retries, conflicting
and ahead replicas, replacement backup catch-up, and independent checkpoints.
Integration tests require permission to bind loopback sockets. CI runs these
checks on Linux.

## Scope and limits

The complete log is held in memory and the full shared history is verified on
each publish, trading throughput for simple recovery rules. Use bounded samples.
There is no retention, compaction, automatic election, or throughput benchmark
claim. Payloads are limited to 16 KiB of encoded JSON, frames to 2 MiB, and active
server connections to 64.

There is no TLS or authentication; the cluster ID is an identity check, not a
secret. Use a trusted local/private network with exactly one leader and one
backup per cluster. Leader disk loss and multiple leaders require operator
intervention and are outside the automatic recovery model.
