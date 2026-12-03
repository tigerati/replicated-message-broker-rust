use rmb::protocol::{Request, cluster_rpc, rpc};
use serde_json::Value;
use std::{
    fs,
    net::{SocketAddr, TcpListener},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

static NEXT: AtomicU64 = AtomicU64::new(0);
pub struct Directory(pub PathBuf);
impl Directory {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "rmb-raft-{}-{}",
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
pub struct Node(Child);
impl Drop for Node {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
pub struct Cluster {
    pub directory: Directory,
    pub addresses: Vec<SocketAddr>,
    pub nodes: Vec<Option<Node>>,
}
impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            drop(node.take());
        }
    }
}
impl Cluster {
    pub fn new() -> Self {
        Self::with_count(3)
    }

    pub fn with_count(count: usize) -> Self {
        // Reserve all three ports together before starting processes.
        let sockets: Vec<_> = (0..count)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addresses = sockets.iter().map(|s| s.local_addr().unwrap()).collect();
        drop(sockets);
        let mut cluster = Self {
            directory: Directory::new(),
            addresses,
            nodes: (0..count).map(|_| None).collect(),
        };
        for index in 0..count {
            cluster.start(index);
        }
        rpc(
            cluster.addresses[0],
            &Request::Initialize,
            Duration::from_secs(5),
        )
        .unwrap();
        cluster.leader();
        cluster
    }
    pub fn start(&mut self, index: usize) {
        assert!(self.nodes[index].is_none());
        let members = self
            .addresses
            .iter()
            .enumerate()
            .map(|(i, a)| format!("{}={a}", i + 1))
            .collect::<Vec<_>>()
            .join(",");
        let mut command = Command::new(env!("CARGO_BIN_EXE_rmb"));
        command.args([
            "broker",
            "--id",
            &(index + 1).to_string(),
            "--listen",
            &self.addresses[index].to_string(),
            "--data",
            self.directory
                .0
                .join(format!("node{}", index + 1))
                .to_str()
                .unwrap(),
            "--cluster",
            "test",
            "--members",
            &members,
        ]);
        if self.nodes.len() == 1 {
            command.arg("--standalone");
        }
        let child = command
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        self.nodes[index] = Some(Node(child));
        self.wait(|| self.status(index).is_some());
    }
    pub fn stop(&mut self, index: usize) {
        drop(self.nodes[index].take());
    }
    pub fn status(&self, index: usize) -> Option<Value> {
        rpc(
            self.addresses[index],
            &Request::Status,
            Duration::from_millis(500),
        )
        .ok()
    }
    pub fn wait(&self, mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !condition() {
            assert!(Instant::now() < deadline, "cluster condition timed out");
            thread::sleep(Duration::from_millis(50));
        }
    }
    pub fn leader(&self) -> usize {
        let mut result = None;
        self.wait(|| {
            result = (0..self.nodes.len())
                .filter(|i| self.nodes[*i].is_some())
                .find(|i| self.status(*i).is_some_and(|s| s["state"] == "Leader"));
            result.is_some()
        });
        result.unwrap()
    }
    pub fn request(&self, request: Request) -> Value {
        cluster_rpc(&self.addresses, &request, Duration::from_secs(15)).unwrap()
    }
    pub fn all_applied(&self, count: u64) {
        self.wait(|| {
            (0..self.nodes.len()).all(|i| {
                self.status(i)
                    .is_some_and(|s| s["high_watermark"].as_u64() == Some(count))
            })
        });
    }
}
