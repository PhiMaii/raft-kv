//! The client library against real nodes on localhost.
//!
//! Each node runs in a Tokio runtime of its own, so a node can be killed
//! together with its connections, like a crashed process, and restarted
//! from its data directory.

use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use client::{Client, ClientConfig, Swapped};
use raft_core::Role;
use server::{DataDir, PeerAddress, ReadMode, ServerConfig, StartError};
use tokio::runtime::Runtime;
use transport::{KvClient, NodeStatus};

struct Node {
    config: ServerConfig,
    runtime: Option<Runtime>,
}

impl Node {
    fn start(&mut self, data_dir: DataDir) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("runtime");
        let config = self.config.clone();
        // The previous run's listener may close in the background for a
        // moment after a kill.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match runtime.block_on(server::start(config.clone(), data_dir)) {
                Ok(_server) => break,
                Err(StartError::Bind(..)) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(error) => panic!("node {} failed to start: {error}", config.id),
            }
        }
        self.runtime = Some(runtime);
    }

    fn kill(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }

    fn address(&self) -> String {
        self.config.listen.to_string()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.kill();
    }
}

struct Cluster {
    nodes: Vec<Node>,
    client_runtime: Runtime,
    _dir: tempfile::TempDir,
}

fn free_addresses(n: usize) -> Vec<SocketAddr> {
    let listeners: Vec<_> = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind"))
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().expect("address"))
        .collect()
}

impl Cluster {
    fn start(size: u64, read_mode: ReadMode) -> Self {
        Self::start_with(size, |config| config.read_mode = read_mode)
    }

    fn start_with(size: u64, configure: impl Fn(&mut ServerConfig)) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let addresses = free_addresses(usize::try_from(size).expect("small"));
        let nodes = (1..=size)
            .map(|id| {
                let index = usize::try_from(id - 1).expect("small");
                let peers = (1..=size)
                    .filter(|&peer| peer != id)
                    .map(|peer| PeerAddress {
                        id: peer,
                        address: addresses[usize::try_from(peer - 1).expect("small")].to_string(),
                        client_address: None,
                    })
                    .collect();
                let mut config = ServerConfig {
                    id,
                    listen: addresses[index],
                    data_dir: dir.path().join(format!("node{id}")),
                    peers,
                    tick_ms: 10,
                    request_timeout_ms: 2_000,
                    read_mode: ReadMode::ReadIndex,
                    snapshot_threshold_bytes: 64 << 20,
                    retained_entries: 1024,
                    batch_appends: true,
                    max_append_bytes: 1 << 20,
                    send_before_persist: true,
                    metrics_listen: None,
                };
                configure(&mut config);
                let mut node = Node {
                    config,
                    runtime: None,
                };
                node.start(DataDir::CreateIfMissing);
                node
            })
            .collect();
        Self {
            nodes,
            client_runtime: Runtime::new().expect("runtime"),
            _dir: dir,
        }
    }

    fn client(&self, nodes: &[usize]) -> Client {
        let addresses = nodes.iter().map(|&i| self.nodes[i].address()).collect();
        Client::new(addresses, ClientConfig::default())
    }

    fn status(&self, i: usize) -> Option<NodeStatus> {
        let address = format!("http://{}", self.nodes[i].address());
        self.client_runtime.block_on(async {
            let mut client = KvClient::connect(&address).await.ok()?;
            client.status().await.ok()
        })
    }

    /// Waits until a node is leader and returns its index.
    fn leader(&self) -> usize {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            for i in 0..self.nodes.len() {
                if self.nodes[i].runtime.is_some()
                    && self.status(i).is_some_and(|s| s.role == Role::Leader)
                {
                    return i;
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("no leader elected within 10 s");
    }

    fn block_on<F: std::future::Future>(&self, future: F) -> F::Output {
        self.client_runtime.block_on(future)
    }

    /// Waits until node `i` has applied everything the leader `leader`
    /// committed so far.
    fn wait_caught_up(&self, i: usize, leader: usize) {
        let target = self.status(leader).expect("leader answers").commit_index;
        let deadline = Instant::now() + Duration::from_secs(10);
        while self
            .status(i)
            .is_none_or(|status| status.last_applied < target)
        {
            assert!(Instant::now() < deadline, "node {i} did not catch up");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn has_snapshot(&self, i: usize) -> bool {
        self.nodes[i].config.data_dir.join("snapshot").is_file()
    }
}

#[test]
fn a_client_that_only_knows_a_follower_finds_the_leader() {
    every_operation_through_a_follower(|_| {});
}

#[test]
fn reads_through_the_log_give_the_same_answers() {
    every_operation_through_a_follower(|config| config.read_mode = ReadMode::Log);
}

#[test]
fn unbatched_replication_persisted_before_sending_gives_the_same_answers() {
    every_operation_through_a_follower(|config| {
        config.batch_appends = false;
        config.send_before_persist = false;
    });
}

fn every_operation_through_a_follower(configure: impl Fn(&mut ServerConfig)) {
    let cluster = Cluster::start_with(3, configure);
    let leader = cluster.leader();
    let follower = (leader + 1) % 3;
    let mut client = cluster.client(&[follower]);
    cluster.block_on(async {
        client.put(b"k".to_vec(), b"1".to_vec()).await.expect("put");
        assert_eq!(
            client.get(b"k".to_vec()).await.expect("get"),
            Some(b"1".to_vec())
        );
        let swapped = client
            .compare_and_swap(b"k".to_vec(), Some(b"1".to_vec()), b"2".to_vec())
            .await
            .expect("cas");
        assert_eq!(
            swapped,
            Swapped {
                succeeded: true,
                previous: Some(b"1".to_vec()),
            }
        );
        assert!(client.delete(b"k".to_vec()).await.expect("delete"));
        assert_eq!(client.get(b"k".to_vec()).await.expect("get"), None);
    });
}

#[test]
fn writes_survive_a_leader_crash_and_the_old_leader_catches_up() {
    let mut cluster = Cluster::start(3, ReadMode::ReadIndex);
    let mut client = cluster.client(&[0, 1, 2]);
    cluster.block_on(async {
        client
            .put(b"before".to_vec(), b"1".to_vec())
            .await
            .expect("put before the crash");
    });

    let old_leader = cluster.leader();
    cluster.nodes[old_leader].kill();
    cluster.block_on(async {
        client
            .put(b"after".to_vec(), b"2".to_vec())
            .await
            .expect("put after the crash");
        assert_eq!(
            client.get(b"before".to_vec()).await.expect("get"),
            Some(b"1".to_vec()),
            "an acknowledged write survives the leader's crash"
        );
    });
    let new_leader = cluster.leader();
    assert_ne!(new_leader, old_leader);

    // The old leader restarts from its disk and catches up.
    cluster.nodes[old_leader].start(DataDir::MustExist);
    let target = cluster
        .status(new_leader)
        .expect("leader answers")
        .commit_index;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let status = cluster.status(old_leader);
        if status.as_ref().is_some_and(|s| s.last_applied >= target) {
            assert_eq!(status.expect("checked").role, Role::Follower);
            break;
        }
        assert!(Instant::now() < deadline, "restarted node did not catch up");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn a_follower_that_missed_compacted_entries_catches_up_from_a_snapshot() {
    let mut cluster = Cluster::start_with(3, |config| {
        config.snapshot_threshold_bytes = 512;
        config.retained_entries = 4;
    });
    let leader = cluster.leader();
    let lagging = (leader + 1) % 3;
    cluster.nodes[lagging].kill();

    let mut client = cluster.client(&[0, 1, 2]);
    let keys: Vec<(Vec<u8>, Vec<u8>)> = (0..100)
        .map(|i| (format!("k{i}").into_bytes(), format!("v{i}").into_bytes()))
        .collect();
    cluster.block_on(async {
        for (key, value) in &keys {
            client.put(key.clone(), value.clone()).await.expect("put");
        }
    });
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cluster.has_snapshot(leader) {
        assert!(Instant::now() < deadline, "the leader took no snapshot");
        std::thread::sleep(Duration::from_millis(20));
    }

    // The entries the lagging node needs are gone from the leader's log;
    // it can only catch up through InstallSnapshot.
    cluster.nodes[lagging].start(DataDir::MustExist);
    cluster.wait_caught_up(lagging, leader);
    assert!(cluster.has_snapshot(lagging), "no snapshot installed");

    // Every node restarts from its snapshot and keeps every write.
    for node in &mut cluster.nodes {
        node.kill();
    }
    for node in &mut cluster.nodes {
        node.start(DataDir::MustExist);
    }
    let mut client = cluster.client(&[0, 1, 2]);
    cluster.block_on(async {
        for (key, value) in &keys {
            assert_eq!(
                client.get(key.clone()).await.expect("get").as_ref(),
                Some(value)
            );
        }
    });
}

#[test]
fn a_node_without_its_data_directory_refuses_to_start() {
    let dir = tempfile::tempdir().expect("temp dir");
    let missing: PathBuf = dir.path().join("lost");
    let config = ServerConfig {
        id: 1,
        listen: "127.0.0.1:0".parse().expect("address"),
        data_dir: missing.clone(),
        peers: Vec::new(),
        tick_ms: 10,
        request_timeout_ms: 1_000,
        read_mode: ReadMode::ReadIndex,
        snapshot_threshold_bytes: 1 << 20,
        retained_entries: 16,
        batch_appends: true,
        max_append_bytes: 1 << 20,
        send_before_persist: true,
        metrics_listen: None,
    };
    let runtime = Runtime::new().expect("runtime");
    let result = runtime.block_on(server::start(config, DataDir::MustExist));
    assert!(matches!(result, Err(StartError::MissingDataDir(dir)) if dir == missing));
    assert!(!missing.exists(), "nothing was created");
}

/// `GET path` on a local HTTP endpoint; returns the body.
fn http_get(address: SocketAddr, path: &str) -> String {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(address).expect("connect");
    write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n").expect("send");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read");
    let (head, body) = response.split_once("\r\n\r\n").expect("a response");
    assert!(head.starts_with("HTTP/1.1 200"), "{head}");
    body.to_owned()
}

#[test]
fn every_node_exports_prometheus_metrics() {
    let ports = free_addresses(3);
    let cluster = Cluster::start_with(3, |config| {
        config.metrics_listen = Some(ports[usize::try_from(config.id - 1).expect("small")]);
    });
    let leader = cluster.leader();
    let mut client = cluster.client(&[0, 1, 2]);
    cluster.block_on(async {
        client.put(b"k".to_vec(), b"v".to_vec()).await.expect("put");
        client.get(b"k".to_vec()).await.expect("get");
    });

    let text = http_get(ports[leader], "/metrics");
    for name in [
        "raftkv_term ",
        "raftkv_role{role=\"leader\"} 1",
        "raftkv_role{role=\"follower\"} 0",
        "raftkv_commit_index ",
        "raftkv_applied_index ",
        "raftkv_last_log_index ",
        "raftkv_snapshot_index ",
        "raftkv_elections_total ",
        "raftkv_leader_changes_total ",
        "raftkv_replication_lag_entries{peer=",
        "raftkv_batch_entries_bucket",
        "raftkv_fsync_seconds_bucket",
        "raftkv_snapshots_taken_total ",
        "raftkv_snapshots_installed_total ",
        "raftkv_requests_total{operation=\"put\",outcome=\"ok\"} 1",
        "raftkv_requests_total{operation=\"get\",outcome=\"ok\"} 1",
        "raftkv_request_seconds_bucket{le=",
    ] {
        assert!(text.contains(name), "missing {name:?} in:\n{text}");
    }
    // The leader reports both followers' lag; a follower reports none.
    assert_eq!(
        text.matches("raftkv_replication_lag_entries{peer=").count(),
        2
    );
    let follower = http_get(ports[(leader + 1) % 3], "/metrics");
    assert!(follower.contains("raftkv_role{role=\"follower\"} 1"));
    assert!(!follower.contains("raftkv_replication_lag_entries{peer="));
}
