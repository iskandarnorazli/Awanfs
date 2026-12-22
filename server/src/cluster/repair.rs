//! Background anti-entropy catch-up repair, rack-aware partition rebalancing,
//! and graceful epoch-fenced lease handover (`CLUSTERING.md` Sections 4.5, 5, 9; #799 Step 5).
//!
//! Never modifies stored volume or needle bytes (`FORMAT_VERSION` remains untouched).

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
#[cfg(any(test, debug_assertions, feature = "fault-injection"))]
use std::sync::Mutex as StdMutex;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use xxhash_rust::xxh3::xxh3_64;

use crate::clock::Clock;
use crate::cluster::raft::FileStateMachine;
use crate::cluster::replication::{
    FenceEpochRequest, FenceEpochResponse, InstallReplicaSnapshotRequest,
    InstallReplicaSnapshotResponse, PartitionReplicaState, ReplicaStatusRequest, ReplicaStore,
    ReplicateRequest, ReplicateResponse, ReplicationFrame,
};
use crate::cluster::router::ClusterRouter;
use crate::cluster::rpc::{
    send_fence_epoch_with_auth, send_install_replica_snapshot_with_auth,
    send_replica_status_with_auth, send_replicate_frame_with_auth, ClusterRpcAuth,
};
use crate::cluster::types::{
    ClusterSnapshot, ControlCommand, ControlResponse, Epoch, NodeId, NodeInfo, NodeStatus,
    PartitionAssignment, PartitionId,
};
use crate::fsm::{rebalance_move_step, RebalanceMoveEvent, RebalanceMovePhase};
use crate::volume::Durability;

const STATE_CONVERGE_TIMEOUT: Duration = Duration::from_secs(3);

/// Explicit errors returned by anti-entropy repair, rebalancing, and lease handover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RepairError {
    NoSuchPartition(PartitionId),
    NotLeader {
        partition: PartitionId,
        node_id: NodeId,
        actual_leader: Option<NodeId>,
    },
    LeaseExpired {
        partition: PartitionId,
        epoch: Epoch,
    },
    UnknownNode(NodeId),
    CatchUpFailed {
        partition: PartitionId,
        target: NodeId,
        reason: String,
    },
    HandoverFailed {
        partition: PartitionId,
        reason: String,
    },
    ControlPlane(String),
    ConsistencyMismatch {
        partition: PartitionId,
        details: Vec<String>,
    },
    InvalidState(String),
}

impl std::fmt::Display for RepairError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSuchPartition(p) => write!(f, "partition {p} does not exist"),
            Self::NotLeader {
                partition,
                node_id,
                actual_leader,
            } => write!(
                f,
                "node {node_id} is not leader for partition {partition} (actual: {actual_leader:?})"
            ),
            Self::LeaseExpired { partition, epoch } => {
                write!(f, "lease expired for partition {partition} at epoch {epoch}")
            }
            Self::UnknownNode(id) => write!(f, "unknown cluster node {id}"),
            Self::CatchUpFailed {
                partition,
                target,
                reason,
            } => write!(
                f,
                "catch-up failed for partition {partition} target node {target}: {reason}"
            ),
            Self::HandoverFailed { partition, reason } => {
                write!(f, "lease handover failed for partition {partition}: {reason}")
            }
            Self::ControlPlane(msg) => write!(f, "control plane error: {msg}"),
            Self::ConsistencyMismatch { partition, details } => write!(
                f,
                "consistency mismatch for partition {partition}: {}",
                details.join("; ")
            ),
            Self::InvalidState(msg) => write!(f, "invalid repair/rebalance state: {msg}"),
        }
    }
}

impl std::error::Error for RepairError {}

/// Fault-injection toggles used exclusively by negative-control tests to prove
/// that skipping pre-cutover catch-up before removing an old replica causes
/// detectable data loss / inconsistency.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RepairFaults {
    pub skip_pre_cutover_catchup: bool,
}

/// Atomic counters tracking anti-entropy repair and rebalancing activity.
#[derive(Debug, Default)]
pub struct RepairMetrics {
    frames_repaired: AtomicU64,
    snapshots_installed: AtomicU64,
    partitions_repaired: AtomicU64,
    repair_cycles: AtomicU64,
    repair_errors: AtomicU64,
    rebalance_moves: AtomicU64,
    lease_handovers: AtomicU64,
}

/// Point-in-time snapshot of [`RepairMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RepairMetricsSnapshot {
    pub frames_repaired: u64,
    pub snapshots_installed: u64,
    pub partitions_repaired: u64,
    pub repair_cycles: u64,
    pub repair_errors: u64,
    pub rebalance_moves: u64,
    pub lease_handovers: u64,
}

impl RepairMetrics {
    pub fn snapshot(&self) -> RepairMetricsSnapshot {
        RepairMetricsSnapshot {
            frames_repaired: self.frames_repaired.load(Ordering::Relaxed),
            snapshots_installed: self.snapshots_installed.load(Ordering::Relaxed),
            partitions_repaired: self.partitions_repaired.load(Ordering::Relaxed),
            repair_cycles: self.repair_cycles.load(Ordering::Relaxed),
            repair_errors: self.repair_errors.load(Ordering::Relaxed),
            rebalance_moves: self.rebalance_moves.load(Ordering::Relaxed),
            lease_handovers: self.lease_handovers.load(Ordering::Relaxed),
        }
    }
}

/// Result of repairing followers for a single partition.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionRepairResult {
    pub partition: PartitionId,
    pub followers_checked: usize,
    pub followers_repaired: usize,
    pub frames_shipped: u64,
    pub snapshots_shipped: u64,
    pub errors: Vec<String>,
}

/// Result of one full leader-driven anti-entropy repair pass across all locally led partitions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RepairCycleReport {
    pub partitions_checked: usize,
    pub partitions_repaired: usize,
    pub frames_shipped: u64,
    pub snapshots_shipped: u64,
    pub results: Vec<PartitionRepairResult>,
}

/// Planned safe two-phase move for one partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMovePlan {
    pub partition: PartitionId,
    pub current_replicas: Vec<NodeId>,
    pub target_replicas: Vec<NodeId>,
    pub incoming: Vec<NodeId>,
    pub outgoing: Vec<NodeId>,
    pub current_leader: Option<NodeId>,
    pub target_leader: Option<NodeId>,
}

/// Full cluster rebalance plan computed from current membership and rack topology.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebalancePlan {
    pub moves: Vec<PartitionMovePlan>,
}

/// Outcome of executing a single [`PartitionMovePlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMoveOutcome {
    pub partition: PartitionId,
    pub final_assignment: PartitionAssignment,
    pub frames_shipped: u64,
    pub snapshots_shipped: u64,
    pub handed_over: bool,
}

/// Summary of executing a [`RebalancePlan`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RebalanceReport {
    pub moves_attempted: usize,
    pub moves_completed: usize,
    pub handovers_completed: usize,
    pub frames_shipped: u64,
    pub snapshots_shipped: u64,
    pub errors: Vec<String>,
}

/// Per-replica watermark observed during a partition consistency check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaConsistencyEntry {
    pub node_id: NodeId,
    pub max_seen_epoch: Epoch,
    pub applied_seq: u64,
    pub state_digest: u64,
}

/// Result of verifying that all replicas of a partition match the leader's watermark and digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionConsistencyReport {
    pub partition: PartitionId,
    pub expected_epoch: Epoch,
    pub expected_seq: u64,
    pub expected_digest: u64,
    pub replicas: Vec<ReplicaConsistencyEntry>,
}

fn placement_score(partition: PartitionId, node_id: NodeId) -> u64 {
    let mut buf = [0u8; 12];
    buf[..4].copy_from_slice(&partition.to_le_bytes());
    buf[4..12].copy_from_slice(&node_id.to_le_bytes());
    xxh3_64(&buf)
}

/// Compute a deterministic, rack-aware, load-balanced rebalance plan over healthy nodes,
/// optionally excluding `exclude_nodes` (for node drain / removal).
///
/// Placement guarantees:
/// - Prefers distinct racks first (`CLUSTERING.md` Decision 64).
/// - Balances partition replica counts across eligible healthy nodes.
/// - Minimizes unnecessary replica movement by preferring existing replicas on ties.
/// - Plans graceful leadership handover when a partition's leader is being removed or
///   when `balance_leaders` is requested.
pub fn compute_rebalance_plan(
    snap: &ClusterSnapshot,
    exclude_nodes: &[NodeId],
    balance_leaders: bool,
) -> RebalancePlan {
    let mut eligible: Vec<&NodeInfo> = snap
        .nodes
        .values()
        .filter(|n| n.status == NodeStatus::Healthy && !exclude_nodes.contains(&n.id))
        .collect();
    eligible.sort_by_key(|n| n.id);

    if eligible.is_empty() || snap.partitions.is_empty() {
        return RebalancePlan::default();
    }

    let target_rf = snap.replication_factor.max(1).min(eligible.len());
    let mut assigned_counts: BTreeMap<NodeId, usize> =
        eligible.iter().map(|n| (n.id, 0usize)).collect();
    let mut leader_counts: BTreeMap<NodeId, usize> =
        eligible.iter().map(|n| (n.id, 0usize)).collect();

    let mut moves = Vec::new();

    for (&partition, current) in &snap.partitions {
        let mut chosen: Vec<NodeId> = Vec::with_capacity(target_rf);
        let mut used_racks: HashSet<&str> = HashSet::with_capacity(target_rf);
        let mut used_nodes: HashSet<NodeId> = HashSet::with_capacity(target_rf);

        // Pass 1: maximize failure-domain (rack) diversity while balancing load across nodes.
        while chosen.len() < target_rf {
            let best = eligible
                .iter()
                .filter(|n| !used_nodes.contains(&n.id) && !used_racks.contains(n.rack.as_str()))
                .min_by(|a, b| {
                    let ca = assigned_counts[&a.id];
                    let cb = assigned_counts[&b.id];
                    let keep_a = !current.replicas.contains(&a.id);
                    let keep_b = !current.replicas.contains(&b.id);
                    let sa = placement_score(partition, a.id);
                    let sb = placement_score(partition, b.id);
                    ca.cmp(&cb)
                        .then_with(|| keep_a.cmp(&keep_b))
                        .then_with(|| sb.cmp(&sa))
                        .then_with(|| a.id.cmp(&b.id))
                });
            match best {
                Some(n) => {
                    used_racks.insert(n.rack.as_str());
                    used_nodes.insert(n.id);
                    chosen.push(n.id);
                }
                None => break,
            }
        }

        // Pass 2: if fewer distinct racks than target_rf exist, fill remaining slots by load.
        while chosen.len() < target_rf {
            let best = eligible
                .iter()
                .filter(|n| !used_nodes.contains(&n.id))
                .min_by(|a, b| {
                    let ca = assigned_counts[&a.id];
                    let cb = assigned_counts[&b.id];
                    let keep_a = !current.replicas.contains(&a.id);
                    let keep_b = !current.replicas.contains(&b.id);
                    let sa = placement_score(partition, a.id);
                    let sb = placement_score(partition, b.id);
                    ca.cmp(&cb)
                        .then_with(|| keep_a.cmp(&keep_b))
                        .then_with(|| sb.cmp(&sa))
                        .then_with(|| a.id.cmp(&b.id))
                });
            match best {
                Some(n) => {
                    used_nodes.insert(n.id);
                    chosen.push(n.id);
                }
                None => break,
            }
        }

        for &id in &chosen {
            *assigned_counts.entry(id).or_insert(0) += 1;
        }

        let target_leader = match current.leader {
            Some(cur_leader) if chosen.contains(&cur_leader) && !balance_leaders => {
                Some(cur_leader)
            }
            _ => chosen
                .iter()
                .copied()
                .min_by(|a, b| {
                    let la = leader_counts[a];
                    let lb = leader_counts[b];
                    let keep_a = current.leader != Some(*a);
                    let keep_b = current.leader != Some(*b);
                    la.cmp(&lb)
                        .then_with(|| keep_a.cmp(&keep_b))
                        .then_with(|| a.cmp(b))
                }),
        };

        if let Some(tl) = target_leader {
            *leader_counts.entry(tl).or_insert(0) += 1;
        }

        let incoming: Vec<NodeId> = chosen
            .iter()
            .copied()
            .filter(|id| !current.replicas.contains(id))
            .collect();
        let outgoing: Vec<NodeId> = current
            .replicas
            .iter()
            .copied()
            .filter(|id| !chosen.contains(id))
            .collect();

        if !incoming.is_empty() || !outgoing.is_empty() || target_leader != current.leader {
            moves.push(PartitionMovePlan {
                partition,
                current_replicas: current.replicas.clone(),
                target_replicas: chosen,
                incoming,
                outgoing,
                current_leader: current.leader,
                target_leader,
            });
        }
    }

    RebalancePlan { moves }
}

/// Leader-driven anti-entropy repair, two-phase partition rebalancing, and graceful
/// lease handover coordinator (`CLUSTERING.md` Sections 4.5, 5, 9; #799 Step 5).
pub struct RepairCoordinator {
    node_id: NodeId,
    sm: FileStateMachine,
    replica_store: Arc<ReplicaStore>,
    router: Arc<ClusterRouter>,
    metrics: Arc<RepairMetrics>,
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    faults: StdMutex<RepairFaults>,
    rpc_auth: ClusterRpcAuth,
}

impl RepairCoordinator {
    pub fn new(
        node_id: NodeId,
        sm: FileStateMachine,
        replica_store: Arc<ReplicaStore>,
        router: Arc<ClusterRouter>,
    ) -> Self {
        let rpc_auth = router.rpc_auth().clone();
        Self {
            node_id,
            sm,
            replica_store,
            router,
            metrics: Arc::new(RepairMetrics::default()),
            #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
            faults: StdMutex::new(RepairFaults::default()),
            rpc_auth,
        }
    }

    /// Override the peer RPC authentication policy used for catch-up, snapshot, and fence RPCs.
    pub fn with_rpc_auth(mut self, rpc_auth: ClusterRpcAuth) -> Self {
        self.rpc_auth = rpc_auth;
        self
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    pub fn metrics(&self) -> RepairMetricsSnapshot {
        self.metrics.snapshot()
    }

    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    pub fn set_faults(&self, faults: RepairFaults) {
        let mut guard = self.faults.lock().unwrap_or_else(|e| e.into_inner());
        *guard = faults;
    }

    pub fn faults(&self) -> RepairFaults {
        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        {
            *self.faults.lock().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        {
            RepairFaults::default()
        }
    }

    /// Run an anti-entropy catch-up pass for all followers of `partition` led by this node.
    pub async fn repair_partition_followers(
        &self,
        partition: PartitionId,
        now_ms: u64,
    ) -> Result<PartitionRepairResult, RepairError> {
        let snap = self.sm.read_snapshot().await;
        let Some(assignment) = snap.partitions.get(&partition).cloned() else {
            return Err(RepairError::NoSuchPartition(partition));
        };
        if assignment.leader != Some(self.node_id) {
            return Err(RepairError::NotLeader {
                partition,
                node_id: self.node_id,
                actual_leader: assignment.leader,
            });
        }
        if now_ms >= assignment.lease_expires_ms {
            return Err(RepairError::LeaseExpired {
                partition,
                epoch: assignment.epoch,
            });
        }

        let leader_state = self.replica_store.partition_state(partition);
        let mut result = PartitionRepairResult {
            partition,
            ..Default::default()
        };

        for &follower_id in &assignment.replicas {
            if follower_id == self.node_id {
                continue;
            }
            result.followers_checked += 1;
            let Some(follower_addr) = snap.nodes.get(&follower_id).map(|n| n.addr.clone()) else {
                self.metrics.repair_errors.fetch_add(1, Ordering::Relaxed);
                result
                    .errors
                    .push(format!("missing address for follower {follower_id}"));
                continue;
            };

            match self
                .catch_up_target_from_local_state(
                    partition,
                    &leader_state,
                    assignment.epoch,
                    follower_id,
                    &follower_addr,
                )
                .await
            {
                Ok((frames, snaps)) => {
                    if frames > 0 || snaps > 0 {
                        result.followers_repaired += 1;
                        result.frames_shipped += frames;
                        result.snapshots_shipped += snaps;
                    }
                }
                Err(e) => {
                    self.metrics.repair_errors.fetch_add(1, Ordering::Relaxed);
                    result.errors.push(e.to_string());
                }
            }
        }

        if result.followers_repaired > 0 {
            self.metrics
                .partitions_repaired
                .fetch_add(1, Ordering::Relaxed);
        }

        Ok(result)
    }

    /// Run one leader-driven anti-entropy repair cycle over all partitions currently led by this node.
    pub async fn run_repair_cycle(&self, now_ms: u64) -> RepairCycleReport {
        self.metrics.repair_cycles.fetch_add(1, Ordering::Relaxed);
        let snap = self.sm.read_snapshot().await;
        let led_partitions: Vec<PartitionId> = snap
            .partitions
            .values()
            .filter(|p| p.leader == Some(self.node_id) && now_ms < p.lease_expires_ms)
            .map(|p| p.partition)
            .collect();

        let mut report = RepairCycleReport::default();
        for partition in led_partitions {
            report.partitions_checked += 1;
            match self.repair_partition_followers(partition, now_ms).await {
                Ok(res) => {
                    if res.followers_repaired > 0 {
                        report.partitions_repaired += 1;
                    }
                    report.frames_shipped += res.frames_shipped;
                    report.snapshots_shipped += res.snapshots_shipped;
                    report.results.push(res);
                }
                Err(e) => {
                    self.metrics.repair_errors.fetch_add(1, Ordering::Relaxed);
                    report.results.push(PartitionRepairResult {
                        partition,
                        errors: vec![e.to_string()],
                        ..Default::default()
                    });
                }
            }
        }

        report
    }

    async fn catch_up_target_from_local_state(
        &self,
        partition: PartitionId,
        leader_state: &PartitionReplicaState,
        min_epoch: Epoch,
        target_id: NodeId,
        target_addr: &str,
    ) -> Result<(u64, u64), RepairError> {
        let leader_digest = leader_state.state_digest();
        let target_status = send_replica_status_with_auth(
            target_addr,
            &ReplicaStatusRequest {
                partition,
                since_seq: u64::MAX,
            },
            &self.rpc_auth,
        )
        .await
        .map_err(|reason| RepairError::CatchUpFailed {
            partition,
            target: target_id,
            reason,
        })?;

        if target_status.applied_seq >= leader_state.applied_seq
            && (target_status.applied_seq > leader_state.applied_seq
                || target_status.state_digest == leader_digest)
        {
            return Ok((0, 0));
        }

        let target_epoch = target_status.max_seen_epoch.max(min_epoch).max(leader_state.max_seen_epoch).max(1);
        let mut frames_shipped = 0u64;
        let mut snapshots_shipped = 0u64;

        let missing_frames: Vec<&ReplicationFrame> = leader_state
            .log
            .iter()
            .filter(|f| f.seq > target_status.applied_seq)
            .collect();

        let contiguous_tail = target_status.applied_seq < leader_state.applied_seq
            && !missing_frames.is_empty()
            && missing_frames[0].seq == target_status.applied_seq.saturating_add(1)
            && missing_frames
                .last()
                .map(|f| f.seq == leader_state.applied_seq)
                .unwrap_or(false);

        if contiguous_tail {
            for frame in missing_frames {
                let mut stamped = frame.clone();
                stamped.epoch = stamped.epoch.max(target_epoch);
                let resp = send_replicate_frame_with_auth(
                    target_addr,
                    &ReplicateRequest {
                        frame: stamped,
                        durability: Durability::Group,
                    },
                    &self.rpc_auth,
                )
                .await
                .map_err(|reason| RepairError::CatchUpFailed {
                    partition,
                    target: target_id,
                    reason,
                })?;
                match resp {
                    ReplicateResponse::Ack { .. } => {
                        frames_shipped += 1;
                        self.metrics.frames_repaired.fetch_add(1, Ordering::Relaxed);
                    }
                    ReplicateResponse::Rejected(err) => {
                        return Err(RepairError::CatchUpFailed {
                            partition,
                            target: target_id,
                            reason: err.to_string(),
                        });
                    }
                }
            }
        } else {
            // Log was compacted/missing or digest diverged at the same seq: install full snapshot.
            let mut snap_state = leader_state.clone();
            snap_state.max_seen_epoch = target_epoch;
            let resp = send_install_replica_snapshot_with_auth(
                target_addr,
                &InstallReplicaSnapshotRequest {
                    partition,
                    state: snap_state,
                    durability: Durability::Group,
                },
                &self.rpc_auth,
            )
            .await
            .map_err(|reason| RepairError::CatchUpFailed {
                partition,
                target: target_id,
                reason,
            })?;
            match resp {
                InstallReplicaSnapshotResponse::Installed { .. } => {
                    snapshots_shipped += 1;
                    self.metrics
                        .snapshots_installed
                        .fetch_add(1, Ordering::Relaxed);
                }
                InstallReplicaSnapshotResponse::Rejected(err) => {
                    return Err(RepairError::CatchUpFailed {
                        partition,
                        target: target_id,
                        reason: err.to_string(),
                    });
                }
            }
        }

        // Verify post-repair watermark and state digest match.
        let after = send_replica_status_with_auth(
            target_addr,
            &ReplicaStatusRequest {
                partition,
                since_seq: u64::MAX,
            },
            &self.rpc_auth,
        )
        .await
        .map_err(|reason| RepairError::CatchUpFailed {
            partition,
            target: target_id,
            reason,
        })?;

        if after.applied_seq < leader_state.applied_seq
            || (after.applied_seq == leader_state.applied_seq && after.state_digest != leader_digest)
        {
            return Err(RepairError::CatchUpFailed {
                partition,
                target: target_id,
                reason: format!(
                    "post-repair verification mismatch: target seq={} digest={}, leader seq={} digest={}",
                    after.applied_seq, after.state_digest, leader_state.applied_seq, leader_digest
                ),
            });
        }

        Ok((frames_shipped, snapshots_shipped))
    }

    async fn catch_up_replica_from_source(
        &self,
        partition: PartitionId,
        source_id: NodeId,
        target_id: NodeId,
        min_epoch: Epoch,
        snap: &ClusterSnapshot,
    ) -> Result<(u64, u64), RepairError> {
        if source_id == target_id {
            return Ok((0, 0));
        }

        if source_id == self.node_id {
            let Some(target_addr) = snap.nodes.get(&target_id).map(|n| n.addr.clone()) else {
                return Err(RepairError::UnknownNode(target_id));
            };
            let leader_state = self.replica_store.partition_state(partition);
            return self
                .catch_up_target_from_local_state(
                    partition,
                    &leader_state,
                    min_epoch,
                    target_id,
                    &target_addr,
                )
                .await;
        }

        let Some(source_addr) = snap.nodes.get(&source_id).map(|n| n.addr.clone()) else {
            return Err(RepairError::UnknownNode(source_id));
        };

        let (target_seq, target_epoch, target_digest) = if target_id == self.node_id {
            let st = self.replica_store.partition_state(partition);
            (st.applied_seq, st.max_seen_epoch, st.state_digest())
        } else {
            let Some(target_addr) = snap.nodes.get(&target_id).map(|n| n.addr.clone()) else {
                return Err(RepairError::UnknownNode(target_id));
            };
            let st = send_replica_status_with_auth(
                &target_addr,
                &ReplicaStatusRequest {
                    partition,
                    since_seq: u64::MAX,
                },
                &self.rpc_auth,
            )
            .await
            .map_err(|reason| RepairError::CatchUpFailed {
                partition,
                target: target_id,
                reason,
            })?;
            (st.applied_seq, st.max_seen_epoch, st.state_digest)
        };

        let source_status = send_replica_status_with_auth(
            &source_addr,
            &ReplicaStatusRequest {
                partition,
                since_seq: target_seq,
            },
            &self.rpc_auth,
        )
        .await
        .map_err(|reason| RepairError::CatchUpFailed {
            partition,
            target: target_id,
            reason: format!("query source node {source_id}: {reason}"),
        })?;

        if target_seq >= source_status.applied_seq
            && (target_seq > source_status.applied_seq
                || target_digest == source_status.state_digest)
        {
            return Ok((0, 0));
        }

        let effective_epoch = target_epoch
            .max(min_epoch)
            .max(source_status.max_seen_epoch)
            .max(1);

        let mut frames_shipped = 0u64;
        for frame in source_status.frames {
            let mut stamped = frame;
            stamped.epoch = stamped.epoch.max(effective_epoch);
            if target_id == self.node_id {
                self.replica_store
                    .apply_frame(stamped, Durability::Group)
                    .map_err(|e| RepairError::CatchUpFailed {
                        partition,
                        target: target_id,
                        reason: e.to_string(),
                    })?;
            } else {
                let target_addr = snap.nodes[&target_id].addr.clone();
                let resp = send_replicate_frame_with_auth(
                    &target_addr,
                    &ReplicateRequest {
                        frame: stamped,
                        durability: Durability::Group,
                    },
                    &self.rpc_auth,
                )
                .await
                .map_err(|reason| RepairError::CatchUpFailed {
                    partition,
                    target: target_id,
                    reason,
                })?;
                if let ReplicateResponse::Rejected(err) = resp {
                    return Err(RepairError::CatchUpFailed {
                        partition,
                        target: target_id,
                        reason: err.to_string(),
                    });
                }
            }
            frames_shipped += 1;
            self.metrics.frames_repaired.fetch_add(1, Ordering::Relaxed);
        }

        // Verify target caught up with matching digest.
        let (after_seq, after_digest) = if target_id == self.node_id {
            let st = self.replica_store.partition_state(partition);
            (st.applied_seq, st.state_digest())
        } else {
            let target_addr = snap.nodes[&target_id].addr.clone();
            let st = send_replica_status_with_auth(
                &target_addr,
                &ReplicaStatusRequest {
                    partition,
                    since_seq: u64::MAX,
                },
                &self.rpc_auth,
            )
            .await
            .map_err(|reason| RepairError::CatchUpFailed {
                partition,
                target: target_id,
                reason,
            })?;
            (st.applied_seq, st.state_digest)
        };

        if after_seq < source_status.applied_seq
            || (after_seq == source_status.applied_seq
                && after_digest != source_status.state_digest)
        {
            return Err(RepairError::CatchUpFailed {
                partition,
                target: target_id,
                reason: format!(
                    "post-catchup mismatch: target seq={after_seq} digest={after_digest}, source seq={} digest={}",
                    source_status.applied_seq, source_status.state_digest
                ),
            });
        }

        Ok((frames_shipped, 0))
    }

    async fn wait_for_partition_condition<F>(&self, partition: PartitionId, pred: F) -> Result<(), RepairError>
    where
        F: Fn(&PartitionAssignment) -> bool,
    {
        let deadline = Instant::now() + STATE_CONVERGE_TIMEOUT;
        loop {
            let snap = self.sm.read_snapshot().await;
            if let Some(p) = snap.partitions.get(&partition) {
                if pred(p) {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(RepairError::ControlPlane(format!(
                    "timed out waiting for partition {partition} control-plane convergence"
                )));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn fence_replicas(
        &self,
        partition: PartitionId,
        epoch: Epoch,
        replicas: &[NodeId],
        snap: &ClusterSnapshot,
    ) -> Result<usize, RepairError> {
        let req = FenceEpochRequest { partition, epoch };
        let mut fenced = 0usize;
        let mut errors = Vec::new();
        for &id in replicas {
            if id == self.node_id {
                match self.replica_store.fence_epoch(partition, epoch) {
                    Ok(_) => fenced += 1,
                    Err(e) => errors.push(format!("local node {id}: {e}")),
                }
            } else if let Some(info) = snap.nodes.get(&id) {
                match send_fence_epoch_with_auth(&info.addr, &req, &self.rpc_auth).await {
                    Ok(FenceEpochResponse::Fenced { .. }) => fenced += 1,
                    Ok(FenceEpochResponse::Rejected(e)) => {
                        errors.push(format!("node {id} rejected fence: {e}"));
                    }
                    Err(e) => errors.push(format!("node {id} fence rpc error: {e}")),
                }
            } else {
                errors.push(format!("node {id} missing from cluster snapshot"));
            }
        }
        let quorum = (replicas.len() / 2) + 1;
        if fenced < quorum {
            return Err(RepairError::HandoverFailed {
                partition,
                reason: format!(
                    "epoch {epoch} fencing reached only {fenced}/{} replicas (need {quorum}): {}",
                    replicas.len(),
                    errors.join("; ")
                ),
            });
        }
        Ok(fenced)
    }

    /// Gracefully hand over partition leadership from the current leader to `to_leader`
    /// at `epoch + 1`:
    /// 1. Catch up `to_leader` to the current leader's `applied_seq` and `state_digest`.
    /// 2. Atomically commit `ControlCommand::TransferLease` (`epoch + 1`) in `openraft`.
    /// 3. Fence the old leader, new leader, and all replicas at `epoch + 1`.
    pub async fn handover_partition_lease(
        &self,
        partition: PartitionId,
        to_leader: NodeId,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<PartitionAssignment, RepairError> {
        let snap = self.sm.read_snapshot().await;
        let Some(assignment) = snap.partitions.get(&partition).cloned() else {
            return Err(RepairError::NoSuchPartition(partition));
        };
        let Some(from_leader) = assignment.leader else {
            return Err(RepairError::HandoverFailed {
                partition,
                reason: "partition has no active leader to hand over from".to_string(),
            });
        };
        if from_leader == to_leader {
            return Ok(assignment);
        }
        if !assignment.replicas.contains(&to_leader) {
            return Err(RepairError::HandoverFailed {
                partition,
                reason: format!("target leader {to_leader} is not in partition {partition} replica set"),
            });
        }

        if !self.faults().skip_pre_cutover_catchup {
            self.catch_up_replica_from_source(
                partition,
                from_leader,
                to_leader,
                assignment.epoch,
                &snap,
            )
            .await?;
        }

        let resp = self
            .router
            .submit_control_command(ControlCommand::TransferLease {
                partition,
                from_leader,
                from_epoch: assignment.epoch,
                to_leader,
                now_ms,
                lease_duration_ms,
            })
            .await
            .map_err(RepairError::ControlPlane)?;

        let new_assignment = match resp {
            ControlResponse::LeaseGranted(a) => a,
            ControlResponse::Rejected(err) => {
                return Err(RepairError::HandoverFailed {
                    partition,
                    reason: err.to_string(),
                });
            }
            other => {
                return Err(RepairError::HandoverFailed {
                    partition,
                    reason: format!("unexpected control response: {other:?}"),
                });
            }
        };

        self.wait_for_partition_condition(partition, |p| {
            p.epoch >= new_assignment.epoch && p.leader == Some(to_leader)
        })
        .await?;

        let mut fence_targets = assignment.replicas.clone();
        if !fence_targets.contains(&from_leader) {
            fence_targets.push(from_leader);
        }
        for &r in &new_assignment.replicas {
            if !fence_targets.contains(&r) {
                fence_targets.push(r);
            }
        }
        self.fence_replicas(partition, new_assignment.epoch, &fence_targets, &snap)
            .await?;

        self.metrics.lease_handovers.fetch_add(1, Ordering::Relaxed);
        Ok(new_assignment)
    }

    /// Execute a single safe two-phase partition move driven by [`rebalance_move_step`]:
    /// 1. Catch up every incoming replica to the current leader's `applied_seq` and `state_digest`.
    /// 2. If leadership must move (e.g., draining the current leader), expand replicas if needed
    ///    and perform graceful lease handover (`epoch + 1`).
    /// 3. Commit the final target replica set in the `openraft` control plane.
    pub async fn execute_partition_move(
        &self,
        plan: &PartitionMovePlan,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<PartitionMoveOutcome, RepairError> {
        let partition = plan.partition;
        let mut phase = RebalanceMovePhase::Planned;
        phase = rebalance_move_step(phase, RebalanceMoveEvent::StartCatchUp)
            .map_err(|r| RepairError::InvalidState(r.why.to_string()))?;

        let snap = self.sm.read_snapshot().await;
        let Some(current) = snap.partitions.get(&partition).cloned() else {
            let aborted = rebalance_move_step(phase, RebalanceMoveEvent::Abort);
            debug_assert_eq!(aborted, Ok(RebalanceMovePhase::Aborted));
            return Err(RepairError::NoSuchPartition(partition));
        };

        let source_id = current
            .leader
            .or_else(|| current.replicas.first().copied())
            .ok_or_else(|| {
                let aborted = rebalance_move_step(phase, RebalanceMoveEvent::Abort);
                debug_assert_eq!(aborted, Ok(RebalanceMovePhase::Aborted));
                RepairError::InvalidState(format!("partition {partition} has no source replica"))
            })?;

        let mut frames_shipped = 0u64;
        let mut snapshots_shipped = 0u64;

        // Phase 1: Pre-cutover catch-up of all incoming replicas BEFORE removing any outgoing replica.
        let skip_catchup = self.faults().skip_pre_cutover_catchup;
        if !skip_catchup {
            for &incoming_id in &plan.incoming {
                match self
                    .catch_up_replica_from_source(
                        partition,
                        source_id,
                        incoming_id,
                        current.epoch,
                        &snap,
                    )
                    .await
                {
                    Ok((f, s)) => {
                        frames_shipped += f;
                        snapshots_shipped += s;
                    }
                    Err(e) => {
                        let aborted = rebalance_move_step(phase, RebalanceMoveEvent::Abort);
                        debug_assert_eq!(aborted, Ok(RebalanceMovePhase::Aborted));
                        self.metrics.repair_errors.fetch_add(1, Ordering::Relaxed);
                        return Err(e);
                    }
                }
            }
            phase = rebalance_move_step(phase, RebalanceMoveEvent::CatchUpVerified)
                .map_err(|r| RepairError::InvalidState(r.why.to_string()))?;
            debug_assert_eq!(phase, RebalanceMovePhase::CaughtUp);
        }

        let abort_move = |cur_phase: RebalanceMovePhase| {
            let aborted = rebalance_move_step(cur_phase, RebalanceMoveEvent::Abort);
            debug_assert_eq!(aborted, Ok(RebalanceMovePhase::Aborted));
        };

        // Phase 2a: If leadership needs to move, ensure target_leader is in the replica set
        // and perform graceful lease handover at epoch + 1 before removing the old leader.
        let mut handed_over = false;
        if let Some(target_leader) = plan.target_leader {
            if current.leader != Some(target_leader) {
                if !current.replicas.contains(&target_leader) {
                    let mut union_replicas = current.replicas.clone();
                    for &inc in &plan.incoming {
                        if !union_replicas.contains(&inc) {
                            union_replicas.push(inc);
                        }
                    }
                    let resp = match self
                        .router
                        .submit_control_command(ControlCommand::UpdatePartitionReplicas {
                            partition,
                            replicas: union_replicas.clone(),
                        })
                        .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            abort_move(phase);
                            return Err(RepairError::ControlPlane(e));
                        }
                    };
                    if let ControlResponse::Rejected(err) = resp {
                        abort_move(phase);
                        return Err(RepairError::ControlPlane(err.to_string()));
                    }
                    if let Err(e) = self
                        .wait_for_partition_condition(partition, |p| {
                            p.replicas.contains(&target_leader)
                        })
                        .await
                    {
                        abort_move(phase);
                        return Err(e);
                    }
                }

                if current.leader.is_some() {
                    if let Err(e) = self
                        .handover_partition_lease(
                            partition,
                            target_leader,
                            now_ms,
                            lease_duration_ms,
                        )
                        .await
                    {
                        abort_move(phase);
                        return Err(e);
                    }
                    handed_over = true;
                } else {
                    let resp = match self
                        .router
                        .submit_control_command(ControlCommand::AcquireLease {
                            partition,
                            candidate: target_leader,
                            now_ms,
                            lease_duration_ms,
                        })
                        .await
                    {
                        Ok(r) => r,
                        Err(e) => {
                            abort_move(phase);
                            return Err(RepairError::ControlPlane(e));
                        }
                    };
                    if let ControlResponse::Rejected(err) = resp {
                        abort_move(phase);
                        return Err(RepairError::HandoverFailed {
                            partition,
                            reason: err.to_string(),
                        });
                    }
                    handed_over = true;
                }
            }
        }

        // Phase 2b: Commit final target replica set (removing outgoing replicas).
        let final_assignment = if current.replicas != plan.target_replicas
            || !plan.incoming.is_empty()
            || !plan.outgoing.is_empty()
        {
            let resp = match self
                .router
                .submit_control_command(ControlCommand::UpdatePartitionReplicas {
                    partition,
                    replicas: plan.target_replicas.clone(),
                })
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    abort_move(phase);
                    return Err(RepairError::ControlPlane(e));
                }
            };
            match resp {
                ControlResponse::PartitionUpdated(a) => a,
                ControlResponse::Rejected(err) => {
                    abort_move(phase);
                    return Err(RepairError::ControlPlane(err.to_string()));
                }
                other => {
                    abort_move(phase);
                    return Err(RepairError::ControlPlane(format!(
                        "unexpected control response: {other:?}"
                    )));
                }
            }
        } else {
            match self
                .sm
                .read_snapshot()
                .await
                .partitions
                .get(&partition)
                .cloned()
            {
                Some(a) => a,
                None => {
                    abort_move(phase);
                    return Err(RepairError::NoSuchPartition(partition));
                }
            }
        };

        if let Err(e) = self
            .wait_for_partition_condition(partition, |p| p.replicas == plan.target_replicas)
            .await
        {
            abort_move(phase);
            return Err(e);
        }

        if !skip_catchup {
            phase = rebalance_move_step(phase, RebalanceMoveEvent::CommitCutover)
                .map_err(|r| RepairError::InvalidState(r.why.to_string()))?;
            debug_assert_eq!(phase, RebalanceMovePhase::Committed);
        }

        self.metrics.rebalance_moves.fetch_add(1, Ordering::Relaxed);
        Ok(PartitionMoveOutcome {
            partition,
            final_assignment,
            frames_shipped,
            snapshots_shipped,
            handed_over,
        })
    }

    /// Rebalance all partitions across healthy nodes (excluding `exclude_nodes`).
    pub async fn rebalance_cluster(
        &self,
        exclude_nodes: &[NodeId],
        balance_leaders: bool,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> RebalanceReport {
        let snap = self.sm.read_snapshot().await;
        let plan = compute_rebalance_plan(&snap, exclude_nodes, balance_leaders);
        let mut report = RebalanceReport {
            moves_attempted: plan.moves.len(),
            ..Default::default()
        };

        for mv in &plan.moves {
            match self
                .execute_partition_move(mv, now_ms, lease_duration_ms)
                .await
            {
                Ok(outcome) => {
                    report.moves_completed += 1;
                    if outcome.handed_over {
                        report.handovers_completed += 1;
                    }
                    report.frames_shipped += outcome.frames_shipped;
                    report.snapshots_shipped += outcome.snapshots_shipped;
                }
                Err(e) => {
                    self.metrics.repair_errors.fetch_add(1, Ordering::Relaxed);
                    report.errors.push(format!("p{}: {e}", mv.partition));
                }
            }
        }

        report
    }

    /// Gracefully drain `node_id` from all partition replica sets and leaderships
    /// using safe two-phase moves and `epoch + 1` lease handovers.
    pub async fn drain_node(
        &self,
        node_id: NodeId,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<RebalanceReport, RepairError> {
        let report = self
            .rebalance_cluster(&[node_id], false, now_ms, lease_duration_ms)
            .await;
        if !report.errors.is_empty() {
            return Err(RepairError::HandoverFailed {
                partition: 0,
                reason: report.errors.join("; "),
            });
        }
        Ok(report)
    }

    /// Verify that every replica in `partition`'s current replica set has caught up to
    /// the leader's `applied_seq` and has an identical `state_digest`.
    pub async fn verify_partition_consistency(
        &self,
        partition: PartitionId,
    ) -> Result<PartitionConsistencyReport, RepairError> {
        let snap = self.sm.read_snapshot().await;
        let Some(assignment) = snap.partitions.get(&partition).cloned() else {
            return Err(RepairError::NoSuchPartition(partition));
        };

        let mut entries = Vec::with_capacity(assignment.replicas.len());
        let mut errors = Vec::new();

        for &replica_id in &assignment.replicas {
            if replica_id == self.node_id {
                let st = self.replica_store.partition_state(partition);
                entries.push(ReplicaConsistencyEntry {
                    node_id: replica_id,
                    max_seen_epoch: st.max_seen_epoch,
                    applied_seq: st.applied_seq,
                    state_digest: st.state_digest(),
                });
            } else if let Some(info) = snap.nodes.get(&replica_id) {
                match send_replica_status_with_auth(
                    &info.addr,
                    &ReplicaStatusRequest {
                        partition,
                        since_seq: u64::MAX,
                    },
                    &self.rpc_auth,
                )
                .await
                {
                    Ok(st) => entries.push(ReplicaConsistencyEntry {
                        node_id: replica_id,
                        max_seen_epoch: st.max_seen_epoch,
                        applied_seq: st.applied_seq,
                        state_digest: st.state_digest,
                    }),
                    Err(e) => errors.push(format!("node {replica_id} unreachable: {e}")),
                }
            } else {
                errors.push(format!("node {replica_id} missing from node table"));
            }
        }

        let reference = assignment
            .leader
            .and_then(|lid| entries.iter().find(|e| e.node_id == lid))
            .or_else(|| entries.iter().max_by_key(|e| e.applied_seq))
            .cloned()
            .ok_or_else(|| RepairError::ConsistencyMismatch {
                partition,
                details: vec!["no reachable replicas".to_string()],
            })?;

        for entry in &entries {
            if entry.applied_seq != reference.applied_seq
                || entry.state_digest != reference.state_digest
            {
                errors.push(format!(
                    "node {} diverged: seq={} digest={} vs expected seq={} digest={}",
                    entry.node_id,
                    entry.applied_seq,
                    entry.state_digest,
                    reference.applied_seq,
                    reference.state_digest
                ));
            }
        }

        if !errors.is_empty() {
            return Err(RepairError::ConsistencyMismatch {
                partition,
                details: errors,
            });
        }

        Ok(PartitionConsistencyReport {
            partition,
            expected_epoch: assignment.epoch,
            expected_seq: reference.applied_seq,
            expected_digest: reference.state_digest,
            replicas: entries,
        })
    }
}

/// Spawn a periodic background anti-entropy repair loop driven by [`Clock`].
pub fn spawn_repair_loop(
    coordinator: Arc<RepairCoordinator>,
    interval: Duration,
    clock: Arc<dyn Clock>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    let now_ms = clock.now_ns() / 1_000_000;
                    let _ = coordinator.run_repair_cycle(now_ms).await;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: NodeId, rack: &str) -> NodeInfo {
        NodeInfo {
            id,
            addr: format!("127.0.0.1:{}", 9000 + id),
            rack: rack.to_string(),
            status: NodeStatus::Healthy,
        }
    }

    #[test]
    fn compute_rebalance_plan_balances_across_4_nodes_and_racks() {
        let mut nodes = BTreeMap::new();
        nodes.insert(1, node(1, "rack-a"));
        nodes.insert(2, node(2, "rack-b"));
        nodes.insert(3, node(3, "rack-c"));

        let mut partitions = BTreeMap::new();
        for p in 0..12u32 {
            partitions.insert(
                p,
                PartitionAssignment {
                    partition: p,
                    replicas: vec![1, 2, 3],
                    leader: Some(1),
                    epoch: 1,
                    lease_expires_ms: 10_000,
                },
            );
        }

        // Add node 4 in rack-d.
        nodes.insert(4, node(4, "rack-d"));
        let snap = ClusterSnapshot {
            nodes: nodes.clone(),
            partitions,
            replication_factor: 3,
        };

        let plan = compute_rebalance_plan(&snap, &[], true);
        let mut counts: BTreeMap<NodeId, usize> = BTreeMap::new();
        let mut leader_counts: BTreeMap<NodeId, usize> = BTreeMap::new();
        for p in 0..12u32 {
            let (replicas, leader) = plan
                .moves
                .iter()
                .find(|m| m.partition == p)
                .map(|m| (m.target_replicas.clone(), m.target_leader))
                .unwrap_or_else(|| (snap.partitions[&p].replicas.clone(), snap.partitions[&p].leader));
            assert_eq!(replicas.len(), 3);
            let racks: HashSet<&str> = replicas.iter().map(|id| nodes[id].rack.as_str()).collect();
            assert_eq!(racks.len(), 3, "partition {p} must span 3 distinct racks");
            for id in replicas {
                *counts.entry(id).or_insert(0) += 1;
            }
            if let Some(l) = leader {
                *leader_counts.entry(l).or_insert(0) += 1;
            }
        }
        // 12 partitions * 3 replicas = 36 slots / 4 nodes = 9 replicas per node.
        for id in 1..=4 {
            assert_eq!(counts[&id], 9, "node {id} should hold 9 partitions");
            assert_eq!(leader_counts[&id], 3, "node {id} should lead 3 partitions");
        }
    }
}
