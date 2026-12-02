# Replicated Message Broker in Rust

A Distributed Systems project implementing a small message broker with a fixed
leader, one backup, persistent logs, and independent consumers.

## Planned features

- Publish JSON events and receive their message offsets.
- Fetch batches from a requested offset.
- Save messages on both brokers before acknowledging a successful publish.
- Resume consumers from their saved checkpoints.
- Replay historical Retailrocket e-commerce events without external API calls.
- Demonstrate storage and analytics consumers and measure recovery behavior.

## Project status

Repository setup and early implementation. The broker is not runnable yet.

The first implementation files cover the wire protocol and persistent log;
they still require compilation and verification alongside the server code.

## Intended scope

One topic, one partition, one fixed leader, and one backup. Automatic leader
election and exactly-once processing are outside the initial scope. If the
backup is unavailable, publishing cannot succeed; if the leader stops, service
waits for that same leader to restart.

## Implementation milestones

1. Single-node publishing, persistent storage, and offset-based fetching.
2. Backup replication and restart reconciliation.
3. Event replay, consumer checkpoints, and example consumers.
4. Recovery checks, benchmarks, and documentation.

## Dataset

The demonstration will replay a bounded sample of `events.csv` from the
[Retailrocket dataset](https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset).
The dataset is not included in this repository. Replayed historical events are
test inputs, not live customer activity.
