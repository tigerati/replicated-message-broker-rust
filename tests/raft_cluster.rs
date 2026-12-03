mod common;
use common::Cluster;
use rmb::{
    client::Consumer,
    protocol::{Request, Response, cluster_rpc, read_frame, write_frame},
    replay,
};
use serde_json::json;
use std::{net::TcpStream, path::Path, thread, time::Duration};

fn publish(id: &str) -> Request {
    Request::Publish {
        event_id: id.into(),
        payload: json!({"event":"view","itemid":42}),
    }
}
fn fetch() -> Request {
    Request::Fetch {
        offset: 0,
        limit: 64,
    }
}

#[test]
fn standalone_baseline_is_explicit_and_preserves_restart_semantics() {
    let mut cluster = Cluster::with_count(1);
    assert_eq!(cluster.request(publish("one"))["offset"], 0);
    cluster.stop(0);
    cluster.start(0);
    cluster.leader();
    assert_eq!(cluster.request(publish("one"))["duplicate"], true);
    assert_eq!(
        cluster.request(fetch())["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rmb"))
        .args([
            "broker",
            "--id",
            "1",
            "--listen",
            "127.0.0.1:1",
            "--data",
            cluster.directory.0.join("invalid").to_str().unwrap(),
            "--cluster",
            "invalid",
            "--members",
            "1=127.0.0.1:1",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("exactly three members"));
}

#[test]
fn leader_failover_follower_restart_and_full_cluster_restart_preserve_messages() {
    let mut cluster = Cluster::new();
    for i in 0..5 {
        assert_eq!(cluster.request(publish(&format!("event-{i}")))["offset"], i);
    }
    cluster.all_applied(5);
    let old_leader = cluster.leader();
    cluster.stop(old_leader);
    let new_leader = cluster.leader();
    assert_ne!(old_leader, new_leader);
    assert_eq!(cluster.request(publish("after-election"))["offset"], 5);
    assert_eq!(cluster.request(publish("event-0"))["duplicate"], true);
    assert_eq!(
        cluster.request(fetch())["records"]
            .as_array()
            .unwrap()
            .len(),
        6
    );
    cluster.start(old_leader);
    cluster.all_applied(6);
    // A failed follower must not block a surviving majority.
    let follower = (cluster.leader() + 1) % 3;
    cluster.stop(follower);
    assert_eq!(cluster.request(publish("follower-down"))["offset"], 6);
    cluster.start(follower);
    cluster.all_applied(7);
    for i in 0..3 {
        cluster.stop(i);
    }
    for i in 0..3 {
        cluster.start(i);
    }
    cluster.leader();
    let records = cluster.request(fetch());
    assert_eq!(records["records"].as_array().unwrap().len(), 7);
    assert_eq!(cluster.request(publish("event-0"))["offset"], 0);
    assert_eq!(cluster.request(publish("after-restart"))["offset"], 7);
}

#[test]
fn no_majority_cannot_acknowledge_writes_or_serve_strong_reads() {
    let mut cluster = Cluster::new();
    cluster.request(publish("safe"));
    cluster.all_applied(1);
    let leader = cluster.leader();
    let followers: Vec<_> = (0..3).filter(|i| *i != leader).collect();
    for i in &followers {
        cluster.stop(*i);
    }
    for request in [publish("uncertain"), fetch()] {
        let mut stream = TcpStream::connect(cluster.addresses[leader]).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(7)))
            .unwrap();
        write_frame(&mut stream, &request).unwrap();
        assert!(!matches!(
            read_frame::<Response>(&mut stream).unwrap(),
            Response::Ok { .. }
        ));
    }
    assert_eq!(cluster.status(leader).unwrap()["high_watermark"], 1);
    // A timed-out request may commit when quorum is restored. Retry its ID.
    for i in followers {
        cluster.start(i);
    }
    cluster.leader();
    let response = cluster.request(publish("uncertain"));
    assert_eq!(response["offset"], 1);
    assert_eq!(
        cluster.request(fetch())["records"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn csv_consumers_validation_and_concurrent_deduplication_survive_elections() {
    let mut cluster = Cluster::new();
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/events.csv");
    assert_eq!(
        replay::replay_cluster(&path, &cluster.addresses, "sample", 100).unwrap(),
        3
    );
    replay::replay_cluster(&path, &cluster.addresses, "sample", 100).unwrap();
    let mut storage =
        Consumer::open(&cluster.directory.0.join("storage"), "storage", "test").unwrap();
    let mut analytics =
        Consumer::open(&cluster.directory.0.join("analytics"), "analytics", "test").unwrap();
    assert_eq!(storage.poll_cluster(&cluster.addresses).unwrap().len(), 3);
    assert_eq!(analytics.next_offset(), 0);
    assert_eq!(analytics.poll_cluster(&cluster.addresses).unwrap().len(), 3);
    assert_eq!(
        analytics.analytics()["event_counts"],
        json!({"view":1,"addtocart":1,"transaction":1})
    );
    assert_eq!(
        analytics.analytics()["product_view_counts"],
        json!({"355908":1})
    );
    let workers: Vec<_> = (0..6)
        .map(|_| {
            let addresses = cluster.addresses.clone();
            thread::spawn(move || {
                cluster_rpc(&addresses, &publish("same-id"), Duration::from_secs(15)).unwrap()
            })
        })
        .collect();
    for worker in workers {
        assert_eq!(worker.join().unwrap()["offset"], 3);
    }
    assert!(
        cluster_rpc(
            &cluster.addresses,
            &Request::Publish {
                event_id: "same-id".into(),
                payload: json!({"changed":true})
            },
            Duration::from_secs(5)
        )
        .is_err()
    );
    assert!(
        cluster_rpc(
            &cluster.addresses,
            &Request::Publish {
                event_id: "big".into(),
                payload: json!("x".repeat(16385))
            },
            Duration::from_secs(5)
        )
        .is_err()
    );
    assert!(
        cluster_rpc(
            &cluster.addresses,
            &Request::Fetch {
                offset: 0,
                limit: 0
            },
            Duration::from_secs(5)
        )
        .is_err()
    );
    let leader = cluster.leader();
    cluster.stop(leader);
    cluster.leader();
    assert_eq!(storage.poll_cluster(&cluster.addresses).unwrap().len(), 1);
    drop(storage);
    let mut storage =
        Consumer::open(&cluster.directory.0.join("storage"), "storage", "test").unwrap();
    assert_eq!(storage.next_offset(), 4);
    assert!(storage.poll_cluster(&cluster.addresses).unwrap().is_empty());
    assert_eq!(analytics.poll_cluster(&cluster.addresses).unwrap().len(), 1);
    assert_eq!(
        analytics.analytics()["product_view_counts"],
        json!({"355908":1,"42":1})
    );
    drop(analytics);
    let analytics =
        Consumer::open(&cluster.directory.0.join("analytics"), "analytics", "test").unwrap();
    assert_eq!(
        analytics.analytics()["product_view_counts"],
        json!({"355908":1,"42":1})
    );
}

#[test]
fn replay_cli_limits_rows_and_spaces_publish_attempts() {
    let cluster = Cluster::new();
    let start = std::time::Instant::now();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_rmb"))
        .args([
            "replay",
            "--addr",
            &cluster
                .addresses
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
            "--csv",
            concat!(env!("CARGO_MANIFEST_DIR"), "/examples/events.csv"),
            "--source",
            "paced",
            "--limit",
            "2",
            "--rate",
            "5",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(start.elapsed() >= Duration::from_millis(200));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()["replayed"],
        2
    );
    assert_eq!(
        cluster.request(fetch())["records"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn lagging_node_recovers_from_snapshot_after_log_purge() {
    let mut cluster = Cluster::new();
    cluster.request(publish("first"));
    cluster.all_applied(1);
    let follower = (cluster.leader() + 1) % 3;
    cluster.stop(follower);
    for i in 1..90 {
        cluster.request(publish(&format!("event-{i}")));
    }
    let leader = cluster.leader();
    cluster.wait(|| {
        cluster
            .status(leader)
            .is_some_and(|s| !s["snapshot"].is_null() && !s["purged"].is_null())
    });
    cluster.start(follower);
    cluster.all_applied(90);
    assert!(!cluster.status(follower).unwrap()["snapshot"].is_null());
    // Snapshot state includes deduplication metadata, not only message bodies.
    cluster.stop(leader);
    cluster.leader();
    assert_eq!(cluster.request(publish("first"))["offset"], 0);
    assert_eq!(
        cluster.request(Request::Fetch {
            offset: 89,
            limit: 1
        })["records"][0]["event_id"],
        "event-89"
    );
}
