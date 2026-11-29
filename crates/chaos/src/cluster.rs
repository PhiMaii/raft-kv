//! A cluster of real `raft-kv server` processes, wired through proxies.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::OpenOptions;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use raft_core::Role;
use transport::{KvClient, NodeStatus};

use crate::proxy::{CutMode, Proxy};

/// One node's process. Its data directory outlives every crash: the
/// harness never wipes a disk, because a node that lost its data must not
/// rejoin under its old id.
#[derive(Debug)]
struct Node {
    config: PathBuf,
    log: PathBuf,
    child: Option<Child>,
    paused: bool,
}

/// A running cluster.
#[derive(Debug)]
pub struct Cluster {
    binary: PathBuf,
    /// Where clients reach each node: its real address.
    addresses: Vec<SocketAddr>,
    /// The proxy node `from` uses to reach node `to`.
    proxies: BTreeMap<(usize, usize), Proxy>,
    nodes: Vec<Node>,
}

/// Something went wrong with a node process.
#[derive(Debug)]
pub enum ClusterError {
    /// Starting, stopping or signalling a process failed.
    Io(io::Error),
    /// A node exited although the harness did not stop it.
    Exited {
        /// The node, counting from 1.
        node: usize,
        /// How it exited.
        status: String,
        /// The end of its log.
        log_tail: String,
    },
}

impl std::fmt::Display for ClusterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "process control failed: {error}"),
            Self::Exited {
                node,
                status,
                log_tail,
            } => write!(
                f,
                "node {node} exited on its own ({status}); its log ends:\n{log_tail}"
            ),
        }
    }
}

impl std::error::Error for ClusterError {}

impl From<io::Error> for ClusterError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl Cluster {
    /// Writes the configuration of `size` nodes into `dir` and starts them.
    pub async fn start(binary: &Path, dir: &Path, size: usize) -> Result<Self, ClusterError> {
        let addresses = free_addresses(size)?;
        let mut proxies = BTreeMap::new();
        for from in 0..size {
            for (to, &target) in addresses.iter().enumerate() {
                if from != to {
                    proxies.insert((from, to), Proxy::start(target).await?);
                }
            }
        }
        let mut nodes = Vec::new();
        for i in 0..size {
            let mut config = format!(
                "id = {}\nlisten = \"{}\"\ndata_dir = \"{}\"\nrequest_timeout_ms = 2000\n\
                 snapshot_threshold_bytes = 65536\nretained_entries = 64\n",
                i + 1,
                addresses[i],
                dir.join(format!("node{}", i + 1)).display(),
            );
            for j in (0..size).filter(|&j| j != i) {
                // Nodes reach each other through the proxies; clients reach
                // every node directly, also when following a leader hint.
                let _ = write!(
                    config,
                    "\n[[peers]]\nid = {}\naddress = \"{}\"\nclient_address = \"{}\"\n",
                    j + 1,
                    proxies[&(i, j)].address(),
                    addresses[j]
                );
            }
            let path = dir.join(format!("node{}.toml", i + 1));
            std::fs::write(&path, config)?;
            nodes.push(Node {
                config: path,
                log: dir.join(format!("node{}.log", i + 1)),
                child: None,
                paused: false,
            });
        }
        let mut cluster = Self {
            binary: binary.to_owned(),
            addresses,
            proxies,
            nodes,
        };
        for i in 0..size {
            cluster.spawn(i, true)?;
        }
        Ok(cluster)
    }

    /// The number of nodes.
    pub fn size(&self) -> usize {
        self.nodes.len()
    }

    /// The addresses clients use.
    pub fn addresses(&self) -> Vec<String> {
        self.addresses.iter().map(ToString::to_string).collect()
    }

    fn spawn(&mut self, i: usize, init: bool) -> Result<(), ClusterError> {
        let node = &mut self.nodes[i];
        let log = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&node.log)?;
        let mut command = Command::new(&self.binary);
        command
            .args(["server", "--config"])
            .arg(&node.config)
            .env("RUST_LOG", "info")
            .stdin(Stdio::null())
            .stdout(log.try_clone()?)
            .stderr(log);
        if init {
            command.arg("--init");
        }
        node.child = Some(command.spawn()?);
        node.paused = false;
        Ok(())
    }

    /// Whether node `i` is running (paused or not).
    pub fn is_up(&self, i: usize) -> bool {
        self.nodes[i].child.is_some()
    }

    /// Whether node `i` is paused.
    pub fn is_paused(&self, i: usize) -> bool {
        self.nodes[i].paused
    }

    /// Kills node `i` with SIGKILL, like a crash.
    pub fn kill(&mut self, i: usize) -> Result<(), ClusterError> {
        if let Some(mut child) = self.nodes[i].child.take() {
            child.kill()?;
            child.wait()?;
        }
        self.nodes[i].paused = false;
        Ok(())
    }

    /// Starts a killed node again from its data directory.
    pub fn restart(&mut self, i: usize) -> Result<(), ClusterError> {
        if self.nodes[i].child.is_none() {
            self.spawn(i, false)?;
        }
        Ok(())
    }

    /// Freezes node `i` with SIGSTOP, as in a long garbage-collection pause
    /// or a stuck VM.
    pub fn pause(&mut self, i: usize) -> Result<(), ClusterError> {
        if self.signal(i, "-STOP")? {
            self.nodes[i].paused = true;
        }
        Ok(())
    }

    /// Lets a paused node continue with SIGCONT.
    pub fn resume(&mut self, i: usize) -> Result<(), ClusterError> {
        if self.nodes[i].paused && self.signal(i, "-CONT")? {
            self.nodes[i].paused = false;
        }
        Ok(())
    }

    /// Sends a signal with `kill(1)`, which needs no unsafe code.
    fn signal(&self, i: usize, signal: &str) -> Result<bool, ClusterError> {
        let Some(child) = &self.nodes[i].child else {
            return Ok(false);
        };
        let status = Command::new("kill")
            .arg(signal)
            .arg(child.id().to_string())
            .status()?;
        Ok(status.success())
    }

    /// Cuts the direction `from` → `to` of one link.
    pub fn cut(&self, from: usize, to: usize, mode: CutMode) {
        if let Some(proxy) = self.proxies.get(&(from, to)) {
            proxy.cut(mode);
        }
    }

    /// Heals every link.
    pub fn heal_network(&self) {
        for proxy in self.proxies.values() {
            proxy.heal();
        }
    }

    /// The number of cut link directions.
    pub fn cut_links(&self) -> usize {
        self.proxies.values().filter(|p| p.is_cut()).count()
    }

    /// Resumes paused nodes, restarts killed ones and heals the network.
    pub fn heal_everything(&mut self) -> Result<(), ClusterError> {
        self.heal_network();
        for i in 0..self.size() {
            self.resume(i)?;
            self.restart(i)?;
        }
        Ok(())
    }

    /// Fails if a node exited without being killed by the harness: a panic,
    /// a storage error, or anything else a node should not do.
    pub fn check_alive(&mut self) -> Result<(), ClusterError> {
        for (i, node) in self.nodes.iter_mut().enumerate() {
            let Some(child) = &mut node.child else {
                continue;
            };
            if let Some(status) = child.try_wait()? {
                node.child = None;
                return Err(ClusterError::Exited {
                    node: i + 1,
                    status: status.to_string(),
                    log_tail: tail(&node.log, 15),
                });
            }
        }
        Ok(())
    }

    /// Asks node `i` for its status; `None` if it does not answer quickly.
    pub async fn status(&self, i: usize) -> Option<NodeStatus> {
        let address = format!("http://{}", self.addresses[i]);
        tokio::time::timeout(Duration::from_millis(500), async {
            let mut client = KvClient::connect(&address).await.ok()?;
            client.status().await.ok()
        })
        .await
        .ok()
        .flatten()
    }

    /// The node that currently claims to be leader, if one answers.
    pub async fn leader(&self) -> Option<usize> {
        for i in 0..self.size() {
            if !self.is_up(i) || self.is_paused(i) {
                continue;
            }
            if self.status(i).await.is_some_and(|s| s.role == Role::Leader) {
                return Some(i);
            }
        }
        None
    }

    /// Waits until one leader exists and every node has applied everything
    /// it committed.
    pub async fn wait_converged(&self, timeout: Duration) -> Result<(), String> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let mut statuses = Vec::new();
            for i in 0..self.size() {
                statuses.push(self.status(i).await);
            }
            let leaders: Vec<_> = statuses
                .iter()
                .flatten()
                .filter(|s| s.role == Role::Leader)
                .collect();
            if let [leader] = leaders.as_slice() {
                let target = leader.commit_index;
                if statuses
                    .iter()
                    .all(|s| s.as_ref().is_some_and(|s| s.last_applied >= target))
                {
                    return Ok(());
                }
            }
            let last = statuses
                .iter()
                .enumerate()
                .map(|(i, s)| match s {
                    Some(s) => format!(
                        "node {}: {:?} term {} commit {} applied {}",
                        i + 1,
                        s.role,
                        s.term.0,
                        s.commit_index.0,
                        s.last_applied.0
                    ),
                    None => format!("node {}: no answer", i + 1),
                })
                .collect::<Vec<_>>()
                .join("; ");
            if tokio::time::Instant::now() >= deadline {
                return Err(format!("the cluster did not converge: {last}"));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            if let Some(mut child) = node.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

/// Local addresses that were free a moment ago.
fn free_addresses(n: usize) -> io::Result<Vec<SocketAddr>> {
    let listeners = (0..n)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<io::Result<Vec<_>>>()?;
    listeners.iter().map(TcpListener::local_addr).collect()
}

/// The last `lines` lines of a file.
fn tail(path: &Path, lines: usize) -> String {
    let Ok(text) = std::fs::read_to_string(path) else {
        return String::from("(no log)");
    };
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}
