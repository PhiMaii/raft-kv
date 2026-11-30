//! The node's Prometheus metrics.
//!
//! The node loop updates the Raft gauges once per round and times its
//! fsyncs; the request handler times client requests. Every metric is an
//! atomic, so updating one costs next to nothing, and the HTTP endpoint
//! encodes them on demand.

use std::sync::Arc;
use std::time::Duration;

use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::{exponential_buckets, Histogram};
use prometheus_client::registry::Registry;
use raft_core::{Raft, Role};

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RoleLabel {
    role: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct PeerLabel {
    peer: u64,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OperationLabel {
    operation: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RequestLabel {
    operation: &'static str,
    outcome: &'static str,
}

type HistogramFamily<L> = Family<L, Histogram, fn() -> Histogram>;

/// Latency buckets from 0.1 ms to about 3.3 s.
fn latency_histogram() -> Histogram {
    Histogram::new(exponential_buckets(0.000_1, 2.0, 16))
}

/// Every metric a node exports.
#[derive(Debug)]
pub(crate) struct Metrics {
    registry: Registry,
    term: Gauge,
    role: Family<RoleLabel, Gauge>,
    commit_index: Gauge,
    applied_index: Gauge,
    last_log_index: Gauge,
    snapshot_index: Gauge,
    elections: Counter,
    leader_changes: Counter,
    replication_lag: Family<PeerLabel, Gauge>,
    batch_entries: Histogram,
    fsync_seconds: Histogram,
    snapshots_taken: Counter,
    snapshots_installed: Counter,
    requests: Family<RequestLabel, Counter>,
    request_seconds: HistogramFamily<OperationLabel>,
}

impl Metrics {
    pub(crate) fn new() -> Arc<Self> {
        let mut registry = Registry::with_prefix("raftkv");
        let metrics = Self {
            term: Gauge::default(),
            role: Family::default(),
            commit_index: Gauge::default(),
            applied_index: Gauge::default(),
            last_log_index: Gauge::default(),
            snapshot_index: Gauge::default(),
            elections: Counter::default(),
            leader_changes: Counter::default(),
            replication_lag: Family::default(),
            batch_entries: Histogram::new(exponential_buckets(1.0, 2.0, 12)),
            fsync_seconds: latency_histogram(),
            snapshots_taken: Counter::default(),
            snapshots_installed: Counter::default(),
            requests: Family::default(),
            request_seconds: Family::new_with_constructor(latency_histogram),
            registry: Registry::default(),
        };
        registry.register(
            "term",
            "The latest term this node has seen",
            metrics.term.clone(),
        );
        registry.register(
            "role",
            "1 for the role this node currently has, 0 for the others",
            metrics.role.clone(),
        );
        registry.register(
            "commit_index",
            "The highest log index known to be committed",
            metrics.commit_index.clone(),
        );
        registry.register(
            "applied_index",
            "The highest log index applied to the state machine",
            metrics.applied_index.clone(),
        );
        registry.register(
            "last_log_index",
            "The index of the last entry in this node's log",
            metrics.last_log_index.clone(),
        );
        registry.register(
            "snapshot_index",
            "The last log index included in this node's latest snapshot",
            metrics.snapshot_index.clone(),
        );
        registry.register(
            "elections",
            "Elections this node started",
            metrics.elections.clone(),
        );
        registry.register(
            "leader_changes",
            "Times this node saw a new leader",
            metrics.leader_changes.clone(),
        );
        registry.register(
            "replication_lag_entries",
            "On the leader: how many entries each follower is behind",
            metrics.replication_lag.clone(),
        );
        registry.register(
            "batch_entries",
            "Log entries persisted together with one fsync",
            metrics.batch_entries.clone(),
        );
        registry.register(
            "fsync_seconds",
            "Time to make a round's hard state, snapshot and entries durable",
            metrics.fsync_seconds.clone(),
        );
        registry.register(
            "snapshots_taken",
            "Snapshots this node took of its own state machine",
            metrics.snapshots_taken.clone(),
        );
        registry.register(
            "snapshots_installed",
            "Snapshots this node installed from a leader",
            metrics.snapshots_installed.clone(),
        );
        registry.register(
            "requests",
            "Client requests by operation and outcome",
            metrics.requests.clone(),
        );
        registry.register(
            "request_seconds",
            "Time from receiving a client request to answering it",
            metrics.request_seconds.clone(),
        );
        Arc::new(Self {
            registry,
            ..metrics
        })
    }

    /// The metrics in the Prometheus text format.
    pub(crate) fn encode(&self) -> String {
        let mut text = String::new();
        prometheus_client::encoding::text::encode(&mut text, &self.registry)
            .expect("writing to a string cannot fail");
        text
    }

    /// Updates the gauges from the node's current state.
    pub(crate) fn observe(&self, raft: &Raft) {
        set(&self.term, raft.term().0);
        for (role, name) in [
            (Role::Follower, "follower"),
            (Role::Candidate, "candidate"),
            (Role::Leader, "leader"),
        ] {
            self.role
                .get_or_create(&RoleLabel { role: name })
                .set(i64::from(raft.role() == role));
        }
        set(&self.commit_index, raft.commit_index().0);
        set(&self.applied_index, raft.last_applied().0);
        set(&self.last_log_index, raft.log().last_index().0);
        set(
            &self.snapshot_index,
            raft.snapshot().map_or(0, |snapshot| snapshot.index.0),
        );
        // Only a leader knows its followers' progress; elsewhere the series
        // disappear instead of showing stale numbers.
        self.replication_lag.clear();
        let last = raft.log().last_index().0;
        for (peer, matched) in raft.followers() {
            set(
                &self
                    .replication_lag
                    .get_or_create(&PeerLabel { peer: peer.0 }),
                last.saturating_sub(matched.0),
            );
        }
    }

    pub(crate) fn election_started(&self) {
        self.elections.inc();
    }

    pub(crate) fn leader_changed(&self) {
        self.leader_changes.inc();
    }

    pub(crate) fn persisted(&self, entries: usize, took: Duration) {
        if entries > 0 {
            #[allow(clippy::cast_precision_loss)] // batches are far below 2^52
            self.batch_entries.observe(entries as f64);
        }
        self.fsync_seconds.observe(took.as_secs_f64());
    }

    pub(crate) fn snapshot_taken(&self) {
        self.snapshots_taken.inc();
    }

    pub(crate) fn snapshot_installed(&self) {
        self.snapshots_installed.inc();
    }

    /// Records a client request that took `took` and succeeded or not.
    pub(crate) fn request(&self, operation: &'static str, ok: bool, took: Duration) {
        let outcome = if ok { "ok" } else { "error" };
        self.requests
            .get_or_create(&RequestLabel { operation, outcome })
            .inc();
        self.request_seconds
            .get_or_create(&OperationLabel { operation })
            .observe(took.as_secs_f64());
    }
}

fn set(gauge: &Gauge, value: u64) {
    gauge.set(i64::try_from(value).unwrap_or(i64::MAX));
}
