mod common;
use common::{Cluster, Directory};
use postgres::{Client, NoTls};
use rmb::{log::Record, postgres_sink::PostgresConsumer, protocol::Request, replay};
use serde_json::json;
use std::{fs, path::Path};

fn connection() -> String {
    std::env::var("RMB_TEST_DATABASE_URL")
        .expect("set RMB_TEST_DATABASE_URL to a dedicated PostgreSQL test database")
}
fn source() -> String {
    format!(
        "test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    )
}
fn record(offset: u64, id: &str) -> Record {
    Record {
        offset,
        event_id: id.into(),
        payload: json!({"event":"view","itemid":42}),
    }
}

#[test]
#[ignore = "requires a dedicated PostgreSQL test database"]
fn postgres_commit_retry_conflict_rollback_and_checkpoint_failure() {
    let url = connection();
    let stream = source();
    let dir = Directory::new();
    let mut consumer = PostgresConsumer::open(&dir.0, "storage", &stream, &url).unwrap();
    let mut db = Client::connect(&url, NoTls).unwrap();
    assert!(PostgresConsumer::open(&dir.0, "storage", &stream, &url).is_err());
    let first = vec![record(0, "first"), record(1, "second")];
    consumer.process_batch(&first).unwrap();
    assert_eq!(consumer.next_offset(), 2);
    drop(consumer);
    // Simulate dying after transaction commit but before checkpoint replacement.
    fs::write(dir.0.join("next_offset.json"), b"0").unwrap();
    let mut consumer = PostgresConsumer::open(&dir.0, "storage", &stream, &url).unwrap();
    consumer.process_batch(&first).unwrap();
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM public.rmb_events WHERE stream_id=$1",
            &[&stream]
        )
        .unwrap()
        .get::<_, i64>(0),
        2
    );
    assert_eq!(consumer.next_offset(), 2);
    // The first INSERT in this batch must roll back when the second conflicts.
    assert!(
        consumer
            .process_batch(&[record(2, "third"), record(3, "first")])
            .is_err()
    );
    assert_eq!(consumer.next_offset(), 2);
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM public.rmb_events WHERE stream_id=$1 AND event_id='third'",
            &[&stream]
        )
        .unwrap()
        .get::<_, i64>(0),
        0
    );
    assert!(consumer.process_batch(&[record(9, "gap")]).is_err());
    // Force only the checkpoint rename to fail after a successful SQL commit.
    fs::remove_file(dir.0.join("next_offset.json")).unwrap();
    fs::create_dir(dir.0.join("next_offset.json")).unwrap();
    assert!(consumer.process_batch(&[record(2, "third")]).is_err());
    assert_eq!(consumer.next_offset(), 2);
    assert!(consumer.process_batch(&[record(2, "third")]).is_err());
    assert_eq!(
        db.query_one(
            "SELECT count(*) FROM public.rmb_events WHERE stream_id=$1",
            &[&stream]
        )
        .unwrap()
        .get::<_, i64>(0),
        3
    );
    drop(consumer);
    fs::remove_dir(dir.0.join("next_offset.json")).unwrap();
    fs::write(dir.0.join("next_offset.json"), b"2").unwrap();
    let mut consumer = PostgresConsumer::open(&dir.0, "storage", &stream, &url).unwrap();
    consumer.process_batch(&[record(2, "third")]).unwrap();
    assert_eq!(consumer.next_offset(), 3);
    drop(consumer);
    assert!(PostgresConsumer::open(&dir.0, "storage", "different-stream", &url).is_err());
    db.execute(
        "DELETE FROM public.rmb_events WHERE stream_id=$1",
        &[&stream],
    )
    .unwrap();
}

#[test]
#[ignore = "requires a dedicated PostgreSQL test database and loopback TCP"]
fn postgres_cli_replay_consumer_restart_and_raft_failover() {
    let mut cluster = Cluster::new();
    let stream = source();
    let url = connection();
    replay::replay_cluster(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/events.csv"),
        &cluster.addresses,
        "sample",
        3,
    )
    .unwrap();
    let dir = cluster.directory.0.join("postgres");
    let mut consumer = PostgresConsumer::open(&dir, "storage", &stream, &url).unwrap();
    assert_eq!(consumer.poll(&cluster.addresses).unwrap(), 3);
    assert_eq!(consumer.next_offset(), 3);
    drop(consumer);
    let leader = cluster.leader();
    cluster.stop(leader);
    cluster.leader();
    cluster.request(Request::Publish {
        event_id: "after-failover".into(),
        payload: json!({"event":"view","itemid":42}),
    });
    cluster.start(leader);
    cluster.all_applied(4);
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rmb"))
        .args([
            "consume",
            "--addr",
            &cluster
                .addresses
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
            "--data",
            dir.to_str().unwrap(),
            "--name",
            "storage",
            "--source",
            &stream,
            "--mode",
            "postgres",
        ])
        .env("RMB_DATABASE_URL", &url)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("\"next_offset\":4"));
    let mut db = Client::connect(&url, NoTls).unwrap();
    let rows=db.query("SELECT event_id,broker_offset,payload FROM public.rmb_events WHERE stream_id=$1 ORDER BY broker_offset",&[&stream]).unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[3].get::<_, String>(0), "after-failover");
    assert_eq!(rows[3].get::<_, i64>(1), 3);
    assert_eq!(rows[3].get::<_, serde_json::Value>(2)["itemid"], 42);
    let mut consumer = PostgresConsumer::open(&dir, "storage", &stream, &url).unwrap();
    assert_eq!(consumer.poll(&cluster.addresses).unwrap(), 0);
    db.execute(
        "DELETE FROM public.rmb_events WHERE stream_id=$1",
        &[&stream],
    )
    .unwrap();
}
