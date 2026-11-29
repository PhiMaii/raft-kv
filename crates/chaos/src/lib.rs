//! Real-process fault-injection harness.
//!
//! The simulator tests `raft-core` and `storage` in one process with a
//! simulated network and disk. This harness tests the real thing: `raft-kv
//! server` processes talking gRPC over TCP and syncing to a real disk, while
//! it
//!
//! - **kills** nodes with SIGKILL and starts them again from their data
//!   directory (it never wipes a disk),
//! - **pauses** nodes with SIGSTOP and resumes them with SIGCONT,
//! - **partitions** the network: every node reaches every other through a
//!   proxy of its own, so the harness can cut single directions of single
//!   links, isolate a node, or split the cluster, either dropping
//!   connections or stalling them so that their messages arrive late,
//!
//! often aimed at the current leader. Meanwhile, clients built on the client
//! library read, write, delete and compare-and-swap a few keys and record
//! every operation's invocation and result. A request that fails is recorded
//! with an unknown outcome: it may or may not have taken effect.
//!
//! At the end, every fault is healed, the cluster must converge, every key
//! is read once more (so that a lost acknowledged write shows up as a stale
//! read), and the history must be linearizable, checked with the same
//! checker as the simulator's histories.

mod cluster;
mod proxy;

use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use client::{Client, ClientConfig};
use kv::{Operation, Response};
use sim::linearizability::{Op, Outcome};
use sim::KvOp;
use tokio::time::Instant;

pub use cluster::{Cluster, ClusterError};
pub use proxy::{CutMode, Proxy};

/// Search steps the linearizability check may take per key.
const CHECK_BUDGET: u64 = 50_000_000;

/// What to run.
#[derive(Clone, Debug)]
pub struct ChaosConfig {
    /// The `raft-kv` binary to run nodes with.
    pub binary: PathBuf,
    /// Where to put the nodes' configurations, data and logs.
    pub dir: PathBuf,
    /// Seeds the fault schedule and the workload. Real timing still varies,
    /// so a seed does not reproduce a run exactly.
    pub seed: u64,
    /// Number of nodes.
    pub nodes: usize,
    /// Concurrent clients, each with one request in flight.
    pub clients: usize,
    /// Number of distinct keys. Few keys mean many concurrent operations on
    /// each.
    pub keys: u64,
    /// How long to inject faults and run the workload.
    pub duration: Duration,
    /// The pause between two faults: `(min, max)`.
    pub fault_interval: (Duration, Duration),
}

impl ChaosConfig {
    /// Defaults for a cluster of five nodes, run by `binary` in `dir`.
    pub fn new(binary: PathBuf, dir: PathBuf, seed: u64) -> Self {
        Self {
            binary,
            dir,
            seed,
            nodes: 5,
            clients: 8,
            keys: 5,
            duration: Duration::from_secs(30),
            fault_interval: (Duration::from_millis(300), Duration::from_millis(1500)),
        }
    }
}

/// What a passing run did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    /// Operations whose result the client received.
    pub completed: u64,
    /// Operations whose outcome the client never learned.
    pub unknown: u64,
    /// Nodes killed with SIGKILL.
    pub kills: u64,
    /// Nodes paused with SIGSTOP.
    pub pauses: u64,
    /// Partitions started.
    pub partitions: u64,
    /// Faults aimed at the node that was leader at the time.
    pub leader_faults: u64,
    /// Every fault and recovery, with its time since the start.
    pub events: Vec<String>,
}

/// Why a run failed.
#[derive(Debug)]
pub enum ChaosError {
    /// Setting up or controlling the processes failed.
    Setup(String),
    /// A node exited on its own.
    Crash(ClusterError),
    /// After every fault healed, the cluster did not recover.
    Liveness(String),
    /// The history is not linearizable: the cluster gave an answer no
    /// correct execution could give, for example lost an acknowledged write.
    NotLinearizable(String),
    /// The check ran out of search steps without an answer.
    Inconclusive(String),
}

impl std::fmt::Display for ChaosError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Setup(reason) => write!(f, "setup failed: {reason}"),
            Self::Crash(error) => error.fmt(f),
            Self::Liveness(reason) => write!(f, "liveness: {reason}"),
            Self::NotLinearizable(details) => write!(f, "not linearizable: {details}"),
            Self::Inconclusive(details) => write!(f, "check inconclusive: {details}"),
        }
    }
}

impl std::error::Error for ChaosError {}

/// A failed run: what went wrong, and the events leading up to it.
#[derive(Debug)]
pub struct Failure {
    /// What went wrong.
    pub error: ChaosError,
    /// Every fault and recovery, with its time since the start.
    pub events: Vec<String>,
    /// The recorded history, one operation per line.
    pub history: Vec<String>,
}

/// Runs one chaos run. On failure, the cluster's files stay in
/// `config.dir`.
///
/// # Panics
///
/// Panics if a client task panicked and poisoned the shared history.
pub async fn run(config: &ChaosConfig) -> Result<Report, Failure> {
    let started = Instant::now();
    let mut events = Events::new(started);
    let mut cluster = Cluster::start(&config.binary, &config.dir, config.nodes)
        .await
        .map_err(|error| Failure {
            error: ChaosError::Setup(error.to_string()),
            events: Vec::new(),
            history: Vec::new(),
        })?;
    let history = Arc::new(Mutex::new(Vec::new()));
    let fail = |error, events: Events, history: &Arc<Mutex<Vec<KvOp>>>| Failure {
        error,
        events: events.lines,
        history: describe(&history.lock().expect("history lock")),
    };
    if let Err(error) = cluster.wait_converged(Duration::from_secs(20)).await {
        return Err(fail(ChaosError::Setup(error), events, &history));
    }
    events.log("cluster up");

    let clock = Arc::new(AtomicU64::new(1));
    let until = Instant::now() + config.duration;
    let clients: Vec<_> = (0..config.clients)
        .map(|id| {
            tokio::spawn(client_loop(
                id as u64,
                cluster.addresses(),
                config.keys,
                config.seed ^ (id as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15),
                until,
                Arc::clone(&clock),
                Arc::clone(&history),
            ))
        })
        .collect();

    let mut report = Report::default();
    let mut faults = Faults::new(config.seed, cluster.size());
    if let Err(error) = faults
        .run(&mut cluster, config, until, &mut events, &mut report)
        .await
    {
        return Err(fail(ChaosError::Crash(error), events, &history));
    }
    for client in clients {
        let _ = client.await;
    }

    events.log("healing everything");
    if let Err(error) = cluster.heal_everything() {
        return Err(fail(ChaosError::Crash(error), events, &history));
    }
    if let Err(error) = cluster.wait_converged(Duration::from_secs(60)).await {
        return Err(fail(ChaosError::Liveness(error), events, &history));
    }
    if let Err(error) = cluster.check_alive() {
        return Err(fail(ChaosError::Crash(error), events, &history));
    }
    events.log("converged; reading every key once more");
    if let Err(error) = final_reads(&cluster, config.keys, &clock, &history).await {
        return Err(fail(ChaosError::Liveness(error), events, &history));
    }

    let ops = history.lock().expect("history lock").clone();
    for op in &ops {
        match op.outcome {
            Outcome::Returned { .. } => report.completed += 1,
            Outcome::Unknown => report.unknown += 1,
        }
    }
    if let Err(error) = sim::check_kv_history(&ops, CHECK_BUDGET) {
        let error = if error.inconclusive {
            ChaosError::Inconclusive(error.to_string())
        } else {
            ChaosError::NotLinearizable(error.to_string())
        };
        return Err(fail(error, events, &history));
    }
    report.events = events.lines;
    Ok(report)
}

/// Timestamped notes on what happened.
struct Events {
    started: Instant,
    lines: Vec<String>,
}

impl Events {
    fn new(started: Instant) -> Self {
        Self {
            started,
            lines: Vec::new(),
        }
    }

    fn log(&mut self, text: &str) {
        let elapsed = self.started.elapsed().as_secs_f64();
        self.lines.push(format!("{elapsed:7.2} s  {text}"));
    }
}

/// Something to undo later.
#[derive(Clone, Copy, Debug)]
enum Recovery {
    Restart(usize),
    Resume(usize),
    Heal,
}

/// The fault schedule.
struct Faults {
    rng: Xorshift,
    size: usize,
    /// Recoveries that are due, and when.
    pending: Vec<(Instant, Recovery)>,
}

impl Faults {
    fn new(seed: u64, size: usize) -> Self {
        Self {
            rng: Xorshift::new(seed),
            size,
            pending: Vec::new(),
        }
    }

    /// Injects faults until `until`, at random intervals.
    async fn run(
        &mut self,
        cluster: &mut Cluster,
        config: &ChaosConfig,
        until: Instant,
        events: &mut Events,
        report: &mut Report,
    ) -> Result<(), ClusterError> {
        let (low, high) = config.fault_interval;
        while Instant::now() < until {
            let pause = low + high.saturating_sub(low).mul_f64(self.rng.unit());
            tokio::time::sleep(pause.min(until.saturating_duration_since(Instant::now()))).await;
            cluster.check_alive()?;
            self.recover_due(cluster, events)?;
            if Instant::now() < until {
                self.inject(cluster, events, report).await?;
            }
        }
        Ok(())
    }

    fn recover_due(
        &mut self,
        cluster: &mut Cluster,
        events: &mut Events,
    ) -> Result<(), ClusterError> {
        let now = Instant::now();
        let (due, later): (Vec<_>, Vec<_>) = self.pending.drain(..).partition(|(at, _)| *at <= now);
        self.pending = later;
        for (_, recovery) in due {
            match recovery {
                Recovery::Restart(i) => {
                    cluster.restart(i)?;
                    events.log(&format!("restart node {}", i + 1));
                }
                Recovery::Resume(i) => {
                    cluster.resume(i)?;
                    events.log(&format!("resume node {}", i + 1));
                }
                Recovery::Heal => {
                    cluster.heal_network();
                    events.log("heal the network");
                }
            }
        }
        Ok(())
    }

    /// Nodes that are killed or paused, which together must stay a minority
    /// so that the cluster can make progress between faults.
    fn unavailable(&self, cluster: &Cluster) -> usize {
        (0..self.size)
            .filter(|&i| !cluster.is_up(i) || cluster.is_paused(i))
            .count()
    }

    async fn inject(
        &mut self,
        cluster: &mut Cluster,
        events: &mut Events,
        report: &mut Report,
    ) -> Result<(), ClusterError> {
        // Half of all faults go to the leader: that is where the hard cases
        // are (deposed leaders, lost proposals, stale reads).
        let leader = cluster.leader().await;
        let aim_at_leader = leader.is_some() && self.rng.below(2) == 0;
        let target = match (aim_at_leader, leader) {
            (true, Some(leader)) => leader,
            _ => self.rng.index(self.size),
        };
        let role = if Some(target) == leader {
            " (leader)"
        } else {
            ""
        };
        let node = target + 1;
        let healthy = cluster.is_up(target) && !cluster.is_paused(target);
        let room = self.unavailable(cluster) < (self.size - 1) / 2;
        let until = Instant::now() + Duration::from_millis(500 + self.rng.below(2_500));

        match self.rng.below(10) {
            0..=2 if healthy && room => {
                cluster.kill(target)?;
                self.pending.push((until, Recovery::Restart(target)));
                report.kills += 1;
                report.leader_faults += u64::from(!role.is_empty());
                events.log(&format!("kill node {node}{role}"));
            }
            3..=4 if healthy && room => {
                cluster.pause(target)?;
                self.pending.push((until, Recovery::Resume(target)));
                report.pauses += 1;
                report.leader_faults += u64::from(!role.is_empty());
                events.log(&format!("pause node {node}{role}"));
            }
            5..=8 => {
                let mode = if self.rng.below(2) == 0 {
                    CutMode::Drop
                } else {
                    CutMode::Stall
                };
                let (what, long) = self.partition(cluster, target, mode);
                // An isolated node, above all an isolated leader, stays cut
                // off longer: long enough for the others to elect a new
                // leader and complete writes while it still believes it
                // leads.
                let until = if long {
                    Instant::now() + Duration::from_millis(1_000 + self.rng.below(4_000))
                } else {
                    until
                };
                self.pending.push((until, Recovery::Heal));
                report.partitions += 1;
                report.leader_faults += u64::from(!role.is_empty());
                events.log(&format!("{what} ({mode:?}){role}"));
            }
            _ => {
                if cluster.cut_links() > 0 {
                    cluster.heal_network();
                    events.log("heal the network early");
                }
            }
        }
        Ok(())
    }

    /// Cuts the network in one of three ways. Returns what it did, and
    /// whether the cut should last long (an isolated node).
    fn partition(&mut self, cluster: &Cluster, target: usize, mode: CutMode) -> (String, bool) {
        let what = match self.rng.below(3) {
            0 => {
                for other in (0..self.size).filter(|&o| o != target) {
                    cluster.cut(target, other, mode);
                    cluster.cut(other, target, mode);
                }
                return (format!("isolate node {}", target + 1), true);
            }
            1 => {
                // The target and a random minority on one side.
                let mut side = vec![target];
                for other in 0..self.size {
                    if other != target && side.len() < (self.size - 1) / 2 && self.rng.below(2) == 0
                    {
                        side.push(other);
                    }
                }
                for &a in &side {
                    for b in (0..self.size).filter(|b| !side.contains(b)) {
                        cluster.cut(a, b, mode);
                        cluster.cut(b, a, mode);
                    }
                }
                let names: Vec<String> = side.iter().map(|i| (i + 1).to_string()).collect();
                format!("split off nodes {}", names.join(", "))
            }
            _ => {
                // One direction of one link: the target can still hear the
                // other node, but not reach it.
                let mut other = self.rng.index(self.size - 1);
                if other >= target {
                    other += 1;
                }
                cluster.cut(target, other, mode);
                format!("cut link {} -> {}", target + 1, other + 1)
            }
        };
        (what, false)
    }
}

/// One client: picks operations at random and records each one.
async fn client_loop(
    id: u64,
    addresses: Vec<String>,
    keys: u64,
    seed: u64,
    until: Instant,
    clock: Arc<AtomicU64>,
    history: Arc<Mutex<Vec<KvOp>>>,
) {
    let config = ClientConfig {
        attempt_timeout: Duration::from_secs(1),
        deadline: Duration::from_secs(5),
        backoff: Duration::from_millis(50),
    };
    let mut client = Client::new(addresses, config);
    let mut rng = Xorshift::new(seed);
    // Clients differ in how much they read. A client that mostly reads
    // stays with the node it believes is leader for a long time, even one
    // that was deposed behind a partition, which is where reads that skip
    // confirming leadership go wrong.
    let read_percent = [90, 50, 30][usize::try_from(id % 3).expect("small")];
    let mut written = 0u64;
    // The last value this client saw for each key, for compare-and-swap.
    let mut observed: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
    while Instant::now() < until {
        let key = format!("k{}", rng.below(keys)).into_bytes();
        written += 1;
        // Unique values, so a read shows exactly which write it saw.
        let value = format!("c{id}-{written}").into_bytes();
        let operation = if rng.below(100) < read_percent {
            Operation::Get { key }
        } else {
            match rng.below(14) {
                0..=8 => Operation::Put { key, value },
                9..=11 => Operation::CompareAndSwap {
                    expected: observed.get(&key).cloned().flatten(),
                    key,
                    new: value,
                },
                _ => Operation::Delete { key },
            }
        };
        let call = clock.fetch_add(1, Ordering::SeqCst);
        let output = execute(&mut client, &operation).await;
        let at = clock.fetch_add(1, Ordering::SeqCst);
        if let Some(Response::Value(value)) = &output {
            observed.insert(operation.key().to_vec(), value.clone());
        }
        let outcome = match output {
            Some(output) => Outcome::Returned { at, output },
            // Failed after all retries: it may still have taken effect.
            None => Outcome::Unknown,
        };
        history.lock().expect("history lock").push(Op {
            client: id,
            call,
            input: operation,
            outcome,
        });
    }
}

/// Runs one operation through the client library. `None` if it failed:
/// its outcome is then unknown.
async fn execute(client: &mut Client, operation: &Operation) -> Option<Response> {
    match operation.clone() {
        Operation::Get { key } => client.get(key).await.ok().map(Response::Value),
        Operation::Put { key, value } => client
            .put(key, value)
            .await
            .ok()
            .map(|()| Response::Written),
        Operation::Delete { key } => client
            .delete(key)
            .await
            .ok()
            .map(|existed| Response::Deleted { existed }),
        Operation::CompareAndSwap { key, expected, new } => client
            .compare_and_swap(key, expected, new)
            .await
            .ok()
            .map(|swapped| Response::Swapped {
                succeeded: swapped.succeeded,
                previous: swapped.previous,
            }),
    }
}

/// Reads every key after the cluster converged and records the reads, so
/// that a lost write shows up as a stale read.
async fn final_reads(
    cluster: &Cluster,
    keys: u64,
    clock: &AtomicU64,
    history: &Mutex<Vec<KvOp>>,
) -> Result<(), String> {
    let mut client = Client::new(cluster.addresses(), ClientConfig::default());
    for k in 0..keys {
        let key = format!("k{k}").into_bytes();
        let call = clock.fetch_add(1, Ordering::SeqCst);
        let value = client
            .get(key.clone())
            .await
            .map_err(|error| format!("final read of k{k} failed: {error}"))?;
        let at = clock.fetch_add(1, Ordering::SeqCst);
        history.lock().expect("history lock").push(Op {
            client: u64::MAX,
            call,
            input: Operation::Get { key },
            outcome: Outcome::Returned {
                at,
                output: Response::Value(value),
            },
        });
    }
    Ok(())
}

/// The history as text, one operation per line, in invocation order.
fn describe(history: &[KvOp]) -> Vec<String> {
    let mut ops: Vec<&KvOp> = history.iter().collect();
    ops.sort_by_key(|op| op.call);
    ops.iter()
        .map(|op| {
            let mut line = format!("client {:>3} at {:>6}: {:?}", op.client, op.call, op.input);
            match &op.outcome {
                Outcome::Returned { at, output } => {
                    let _ = write!(line, " -> {output:?} at {at}");
                }
                Outcome::Unknown => line.push_str(" -> unknown"),
            }
            line
        })
        .collect()
}

/// A small seeded generator for the fault schedule and the workload.
struct Xorshift(u64);

impl Xorshift {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(len as u64)).expect("index fits")
    }

    /// A number in `0..1`.
    fn unit(&mut self) -> f64 {
        #[allow(clippy::cast_precision_loss)] // 53 bits are plenty
        let value = (self.next() >> 11) as f64 / (1u64 << 53) as f64;
        value
    }
}
