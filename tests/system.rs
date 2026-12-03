use rmb::{
    client::Consumer,
    log::{Log, Record},
    protocol::{Request, rpc},
    replay,
};
use serde_json::{Value, json};
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "rmb-system-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Node(Child);
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn address() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}
fn call(address: SocketAddr, request: Request) -> std::io::Result<Value> {
    rpc(address, &request, Duration::from_secs(10))
}
fn start(dir: &Path, role: &str, addr: SocketAddr, backup: Option<SocketAddr>) -> Node {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rmb"));
    command
        .args([
            "broker",
            "--role",
            role,
            "--listen",
            &addr.to_string(),
            "--data",
            dir.to_str().unwrap(),
            "--cluster",
            "test",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());
    if let Some(backup) = backup {
        command.args(["--backup", &backup.to_string()]);
    }
    let mut node = Node(command.spawn().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if call(addr, Request::Status).is_ok() {
            return node;
        }
        assert!(
            node.0.try_wait().unwrap().is_none(),
            "broker exited during startup"
        );
        assert!(Instant::now() < deadline, "broker startup timed out");
        thread::sleep(Duration::from_millis(20));
    }
}
fn publish(addr: SocketAddr, id: &str, payload: Value) -> std::io::Result<Value> {
    call(
        addr,
        Request::Publish {
            event_id: id.into(),
            payload,
        },
    )
}

#[test]
fn replay_restart_backup_outage_and_independent_consumers() {
    let dir = Directory::new();
    let backup_addr = address();
    let leader_addr = address();
    let backup = start(&dir.0.join("backup"), "backup", backup_addr, None);
    let leader = start(
        &dir.0.join("leader"),
        "leader",
        leader_addr,
        Some(backup_addr),
    );
    let sample = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/events.csv");
    assert_eq!(
        replay::replay(&sample, leader_addr, "sample", 100).unwrap(),
        3
    );
    assert_eq!(
        replay::replay(&sample, leader_addr, "sample", 100).unwrap(),
        3
    );
    assert_eq!(
        call(leader_addr, Request::Status).unwrap()["high_watermark"],
        3
    );
    assert!(publish(leader_addr, "sample:0", json!({"changed":true})).is_err());
    assert!(
        call(
            backup_addr,
            Request::Fetch {
                offset: 0,
                limit: 64
            }
        )
        .is_err()
    );
    assert!(
        call(
            backup_addr,
            Request::ReplicaStatus {
                cluster_id: "wrong".into()
            }
        )
        .is_err()
    );
    assert!(
        call(
            leader_addr,
            Request::Fetch {
                offset: 4,
                limit: 64
            }
        )
        .is_err()
    );
    assert!(
        call(
            leader_addr,
            Request::Fetch {
                offset: 0,
                limit: 0
            }
        )
        .is_err()
    );
    let batch = call(
        leader_addr,
        Request::Fetch {
            offset: 1,
            limit: 1,
        },
    )
    .unwrap();
    assert_eq!(batch["next_offset"], 2);
    assert_eq!(batch["records"][0]["offset"], 1);
    let mut storage = Consumer::open(&dir.0.join("storage"), "storage", "test").unwrap();
    assert_eq!(storage.poll(leader_addr).unwrap().len(), 3);
    let mut analytics = Consumer::open(&dir.0.join("analytics"), "analytics", "test").unwrap();
    assert_eq!(analytics.next_offset(), 0);
    assert_eq!(analytics.poll(leader_addr).unwrap().len(), 3);
    assert_eq!(
        analytics.analytics()["event_counts"],
        json!({"view":1,"addtocart":1,"transaction":1})
    );
    drop(backup);
    assert!(publish(leader_addr, "four", json!({"event":"view"})).is_err());
    assert_eq!(
        call(leader_addr, Request::Status).unwrap()["high_watermark"],
        3
    );
    let backup = start(&dir.0.join("backup"), "backup", backup_addr, None);
    assert_eq!(
        publish(leader_addr, "four", json!({"event":"view"})).unwrap()["offset"],
        3
    );
    drop(leader);
    drop(backup);
    drop(storage);
    let _backup = start(&dir.0.join("backup"), "backup", backup_addr, None);
    let _leader = start(
        &dir.0.join("leader"),
        "leader",
        leader_addr,
        Some(backup_addr),
    );
    let mut storage = Consumer::open(&dir.0.join("storage"), "storage", "test").unwrap();
    assert_eq!(storage.next_offset(), 3);
    assert_eq!(storage.poll(leader_addr).unwrap().len(), 1);
    assert!(storage.poll(leader_addr).unwrap().is_empty());
    assert_eq!(analytics.next_offset(), 3);
    assert_eq!(analytics.poll(leader_addr).unwrap().len(), 1);
    assert_eq!(analytics.analytics()["event_counts"]["view"], 2);
    assert_eq!(
        publish(leader_addr, "four", json!({"event":"view"})).unwrap()["duplicate"],
        true
    );
}

#[test]
fn reconciles_uncommitted_suffix_and_rejects_conflicting_history() {
    let dir = Directory::new();
    let backup_addr = address();
    let leader_addr = address();
    let identity = r#"{"cluster_id":"test","role":"Leader"}"#;
    let record = Record {
        offset: 0,
        event_id: "pending".into(),
        payload: json!({"event":"view"}),
    };
    {
        let mut log = Log::open(&dir.0.join("leader"), identity).unwrap();
        log.append(&record).unwrap();
    }
    let backup = start(&dir.0.join("backup"), "backup", backup_addr, None);
    let leader = start(
        &dir.0.join("leader"),
        "leader",
        leader_addr,
        Some(backup_addr),
    );
    assert_eq!(
        call(
            leader_addr,
            Request::Fetch {
                offset: 0,
                limit: 64
            }
        )
        .unwrap()["records"],
        json!([])
    );
    call(leader_addr, Request::Sync).unwrap();
    assert_eq!(
        call(
            leader_addr,
            Request::Fetch {
                offset: 0,
                limit: 64
            }
        )
        .unwrap()["records"][0]["event_id"],
        "pending"
    );
    assert_eq!(
        call(
            backup_addr,
            Request::ReplicaStatus {
                cluster_id: "test".into()
            }
        )
        .unwrap()["next_offset"],
        1
    );
    drop(leader);
    drop(backup);
    // A separately configured backup with a conflicting history must never be overwritten.
    let _backup = start(&dir.0.join("conflict"), "backup", backup_addr, None);
    let mut conflict = record.clone();
    conflict.payload = json!({"different":true});
    call(
        backup_addr,
        Request::ReplicaAppend {
            cluster_id: "test".into(),
            record: conflict,
        },
    )
    .unwrap();
    let _leader = start(
        &dir.0.join("leader"),
        "leader",
        leader_addr,
        Some(backup_addr),
    );
    assert!(call(leader_addr, Request::Sync).is_err());
    assert!(publish(leader_addr, "new", json!({})).is_err());
}

#[test]
fn serializes_publishers_and_catches_up_a_fresh_backup() {
    let dir = Directory::new();
    let backup_addr = address();
    let leader_addr = address();
    let backup = start(&dir.0.join("backup"), "backup", backup_addr, None);
    let _leader = start(
        &dir.0.join("leader"),
        "leader",
        leader_addr,
        Some(backup_addr),
    );
    let workers: Vec<_> = (0..8)
        .map(|index| {
            thread::spawn(move || {
                publish(
                    leader_addr,
                    &format!("event-{index}"),
                    json!({"index":index}),
                )
                .unwrap()["offset"]
                    .as_u64()
                    .unwrap()
            })
        })
        .collect();
    let mut offsets: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
    offsets.sort_unstable();
    assert_eq!(offsets, (0..8).collect::<Vec<_>>());
    assert!(publish(leader_addr, "too-large", json!("x".repeat(16385))).is_err());
    drop(backup);
    let _backup = start(&dir.0.join("replacement"), "backup", backup_addr, None);
    call(leader_addr, Request::Sync).unwrap();
    let data = call(
        backup_addr,
        Request::ReplicaFetch {
            cluster_id: "test".into(),
            offset: 0,
            limit: 64,
        },
    )
    .unwrap();
    assert_eq!(data["records"].as_array().unwrap().len(), 8);
    call(
        backup_addr,
        Request::ReplicaAppend {
            cluster_id: "test".into(),
            record: Record {
                offset: 8,
                event_id: "rogue".into(),
                payload: json!({}),
            },
        },
    )
    .unwrap();
    assert!(call(leader_addr, Request::Sync).is_err());
}

#[test]
fn retry_after_both_wals_synced_before_commit_returns_original_offset() {
    let dir = Directory::new();
    let backup_addr = address();
    let leader_addr = address();
    let record = Record {
        offset: 0,
        event_id: "uncertain".into(),
        payload: json!({"event":"view"}),
    };
    {
        let mut log = Log::open(
            &dir.0.join("leader"),
            r#"{"cluster_id":"test","role":"Leader"}"#,
        )
        .unwrap();
        log.append(&record).unwrap();
    }
    let _backup = start(&dir.0.join("backup"), "backup", backup_addr, None);
    call(
        backup_addr,
        Request::ReplicaAppend {
            cluster_id: "test".into(),
            record: record.clone(),
        },
    )
    .unwrap();
    let _leader = start(
        &dir.0.join("leader"),
        "leader",
        leader_addr,
        Some(backup_addr),
    );
    assert_eq!(
        call(leader_addr, Request::Status).unwrap()["high_watermark"],
        0
    );
    let retry = publish(leader_addr, "uncertain", record.payload).unwrap();
    assert_eq!(retry["offset"], 0);
    assert_eq!(retry["duplicate"], true);
    assert_eq!(
        call(leader_addr, Request::Status).unwrap()["high_watermark"],
        1
    );
}
