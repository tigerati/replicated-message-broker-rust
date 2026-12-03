# Retailrocket evaluation results

## Workload and environment

Measurements collected on 3 December 2026 use a release build on macOS-26.6.2-arm64-arm-64bit,
with rustc 1.91.0 (f8297e351 2025-10-28) and Python 3.9.6. All broker processes share one host and its
storage. There is one synchronous publisher, no artificial replay rate limit,
and no concurrent consumers during publish timing.

The comparison uses the first 1,000 data rows of the local Retailrocket `events.csv`, in
original file order. Three fresh trials per mode alternate execution order.
There are no application warm-up rows, so log growth, snapshots, and startup
effects within the measured message sequence remain in the latency distribution.
This is a bounded-prefix experiment, not a random sample or full-dataset study.

- Full input file SHA256: `3745aa83238b1e6d44d8fda209807899f420084398f94ddf745f3cbcfecbf9e7`.
- Sample payload SHA256: `63550f022bb9bbcd0a750db1b8197547c87de7a694ebaa9d86784067470476c9`.
- Source revision at run start: `a850554105c14334b855306dda18182744cec0f5` (clean).
- Release executable SHA256: `e597c0d250d70668fb6da3f502d022caa50d0e361ec6630522159f6a82d900eb`.
- Run start UTC: `2026-12-03T08:51:11Z`.
- Raw summary: [retailrocket-1000-comparison.json](../results/retailrocket-1000-comparison.json).

A later local history cleanup changed commit IDs without changing application
files. The raw measurement records retain their original source hashes. Their
equivalent cleaned revisions are:

| Original measured source | Equivalent cleaned source |
| --- | --- |
| `a850554105c14334b855306dda18182744cec0f5` | `f54b823f76c54532f5d841ea966a8873445b3016` |
| `f932bf1899e2bd2a258c3f1c9096d3f4fa682339` | `8d8e0d80f74b34b1c36055de954b269e8ad91318` |

The dataset itself is not copied into this repository. The local source file
contains 2,756,101 events plus its header. The benchmark uses stable source-row
IDs and verifies the original payloads rather than synthetic fixed messages.

## Standalone and replicated comparison

The standalone mode runs the same broker API, state machine, and durable storage
with a one-member Raft group. It has no replication fault tolerance. The replicated
mode has three voting members and a quorum of two. Both use fresh directories.

| Mode | Trial | Publish duration s | Successful publishes/s | Median latency ms | p95 latency ms |
| --- | --- | --- | --- | --- | --- |
| standalone | 1 | 33.13 | 30.18 | 33.13 | 37.78 |
| replicated | 1 | 76.04 | 13.15 | 75.89 | 86.34 |
| replicated | 2 | 75.97 | 13.16 | 75.29 | 86.01 |
| standalone | 2 | 33.69 | 29.68 | 33.84 | 39.99 |
| standalone | 3 | 33.77 | 29.61 | 33.96 | 39.02 |
| replicated | 3 | 75.56 | 13.23 | 75.77 | 85.07 |

All six trials acknowledged every requested publish, with zero uncertain
outcomes. Verification checked every fetched message offset, ID, and payload.
All brokers reached the expected applied watermark before consumer evaluation.

The following aggregates are medians of the three trial statistics. In
particular, the p95 column is the median of per-trial p95 values, not a pooled
percentile or a confidence interval.

| Mode | Median trial publishes/s | Median trial median latency ms | Median trial p95 latency ms |
| --- | --- | --- | --- |
| standalone | 29.68 | 33.84 | 39.02 |
| replicated | 13.16 | 75.77 | 86.01 |

Under this workload, the replicated configuration delivers about 44% of the
standalone throughput and about 2.24 times its median publish latency. This
difference includes replication, additional persistence, and contention among
processes sharing one host. The measurements do not isolate each component's
causal contribution or predict performance on separate machines.
With only one outstanding publish RPC, these figures describe this producer
workload rather than the broker's maximum throughput under batching or concurrency.

## Consumer catch-up

After each timed publish phase, storage and analytics consumers separately
drained a 1,000-message backlog to zero lag. Their WAL checksums, message contents,
checkpoints, event counts, and product-view counts matched the input.

Across the replicated trials, storage catch-up took 4.18-4.26 seconds and analytics
catch-up took 4.21-4.30 seconds. Reopening each completed consumer confirmed its
checkpoint and required no repeated message insertion in the local journal.

These are backlog-drain observations. They do not measure continuous consumer
lag under sustained concurrent publishing, and PostgreSQL is outside these
throughput timings.

## Ten thousand event bounded workload

A separate replicated run processed the first 10,000 original CSV rows using the
same release executable and input file as the comparison. It completed all
10,000 publishes with zero uncertain outcomes. Full readback matched every
offset, event ID, and payload.

- Source revision at run start: `f932bf1899e2bd2a258c3f1c9096d3f4fa682339` (clean).
- Sample payload SHA256: `dde725c56e36722c9ec4e507afe9738a75f890f2e03230123d44b3320a1deade`.
- Run start UTC: `2026-12-03T08:58:01Z`.
- Raw summary: [retailrocket-10000-replicated.json](../results/retailrocket-10000-replicated.json).
- Publish phase duration: 951.27 seconds, excluding verification and consumer drain.

| Replicated sample | Trials | Successful publishes/s | Median latency ms | p95 latency ms |
| --- | --- | --- | --- | --- |
| 1,000 rows | 3, medians of trial statistics | 13.16 | 75.77 | 86.01 |
| 10,000 rows | 1 | 10.51 | 90.88 | 125.47 |

Within the 10,000-row run, median latency increased from
69.93 ms for the first 100 messages to
127.41 ms for the last 100. The growing whole-state
rewrite is a relevant design limitation. These observations do not separate its
cost from filesystem synchronization, snapshot work, or shared-host effects.

Both independent consumers drained all 10,000 records to zero lag. Storage
catch-up took 42.84 seconds and analytics
catch-up took 43.32 seconds. Checksums, payloads,
checkpoints, and analytics totals matched. Reopening the completed consumers
preserved their checkpoints, with empty restart drains taking approximately
0.034 seconds each.

The 10,000-row experiment is one trial and covers a prefix of the 2,756,101-event
file. It meets the proposal's initial bounded workload, not full-dataset
processing or a statistical scaling study.

## Process recovery experiment

A separate three-node run loaded 200 messages before injecting failures. It
added one acknowledged message after leader failure and one while a follower was
down, then abruptly restarted all three brokers with their original directories.
The two additional probe events reuse the first payload with new IDs; they are
not claimed to be the next two original CSV rows.

| Observation | Measured result |
| --- | --- |
| Leader kill to next successful publish | 2.421 s |
| Publish while one follower was down | 0.050 s |
| Full process restart through verification of fetched history | 0.184 s |
| Messages verified after restart | 202 |
| Retry of the first event | Original offset 0 preserved |

The leader changed from node 1 to node 3. Durations include client
retries and process startup where applicable. They are single observations, not
recovery-time distributions or guarantees about election latency.

## Interpretation and limits

Whole-state persistence makes storage work grow with retained history. The
1,000-row results show higher latency in later messages than in the first 100.
The experiment supports further investigation of this scaling cost, while a CPU
or I/O profile would be needed to quantify its contribution.

The tests and experiments target process failure/restart with intact disks.
They do not simulate power loss, permanent majority disk loss, every network
partition/interleaving, adversarial peers, or failure of the shared host.
CRC32 detects accidental corruption and is not authentication.

Three short trials are descriptive evidence. CPU model, thermal/power state, and
other host activity were not controlled. Avoid comparing these figures with
production broker claims or presenting the bounded sample as all Retailrocket
events. See [the design report](DESIGN.md) for correctness criteria.
