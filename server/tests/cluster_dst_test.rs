//! Multi-node Deterministic Simulation Testing (DST), failure tests, and negative controls
//! (`CLUSTERING.md` Sections 4, 5, 6, 8.2, 9; `verification/tla/ClusterReplication.tla`; #799 Step 7).
//!
//! Drives the real `ReplicaStore`, `ClusterState`, `partition_lease_step`, `replica_log_step`,
//! `rebalance_move_step`, `compute_rebalance_plan`, `partition_for_key`, `scoped_key`, and
//! `ReplicationFrame` logic across 3-node and 4-node virtual clusters with seeded faults:
//! - network partitions & heals (isolating leader or follower),
//! - message drops, duplicates, and reordered/stale-epoch frames,
//! - node crashes & restarts from disk (`<data-dir>/cluster/replication/p<id>.json`),
//! - lease expiry & `epoch + 1` leader failovers with log reconciliation,
//! - anti-entropy catch-up repair (frame streaming & snapshot fallback) and 4-node rebalancing,
//! - interleaved `Put`, `Delete`, `If-None-Match: *`, `If-Match` `PUT`/`DELETE`, and `Get` ops.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use s3_server::cluster::repair::compute_rebalance_plan;
use s3_server::cluster::replication::{
    quorum_required_followers, PartitionReplicaState, ReplicaStore, ReplicateResponse,
    ReplicationError, ReplicationFaults, ReplicationFrame, ReplicationOp,
};
use s3_server::cluster::router::{partition_for_key, scoped_key, RouterFaults};
use s3_server::cluster::state::ClusterState;
use s3_server::cluster::types::{
    ControlCommand, ControlResponse, Epoch, NodeId, NodeInfo, NodeStatus, PartitionAssignment,
    PartitionId,
};
use s3_server::fsm::{rebalance_move_step, RebalanceMoveEvent, RebalanceMovePhase};
use s3_server::Durability;

static TEMP_SEQ: AtomicU64 = AtomicU64::new(1);

fn make_temp_root(label: &str) -> PathBuf {
    let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_cluster_dst_{}_{}_{}",
        label,
        std::process::id(),
        seq
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create dst temp dir");
    dir
}

/// Deterministic zero-dependency SplitMix64 PRNG.
#[derive(Debug, Clone)]
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_add(0x9e37_79b9_7f4a_7c15),
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }

    fn gen_bool(&mut self, numerator: u64, denominator: u64) -> bool {
        (self.next_u64() % denominator) < numerator
    }
}

#[derive(Debug, Clone)]
struct InFlightFrame {
    src: NodeId,
    dst: NodeId,
    frame: ReplicationFrame,
}

struct SimNode {
    id: NodeId,
    cluster_dir: PathBuf,
    store: ReplicaStore,
    crashed: bool,
    /// Highest `max_seen_epoch` ever observed per partition (monotonicity guard across restarts).
    observed_epoch: BTreeMap<PartitionId, Epoch>,
    /// Last assignment cached by this node (may become stale during a partition).
    cached_assignments: BTreeMap<PartitionId, PartitionAssignment>,
}

#[derive(Debug, Clone)]
struct AckedWrite {
    partition: PartitionId,
    seq: u64,
    epoch: Epoch,
    key: String,
}

#[derive(Debug, Default)]
struct ClusterOracle {
    /// Latest acknowledged object `(value, etag)` per `(partition, scoped_key)`.
    objects: BTreeMap<(PartitionId, String), (Vec<u8>, String)>,
    /// All acknowledged `Group`/`Strict` writes that must survive single-node crash + failover.
    acked_durable: Vec<AckedWrite>,
    /// Number of `If-None-Match: *` winners for a key since it was last absent (must stay <= 1).
    inm_winners_while_present: BTreeMap<(PartitionId, String), usize>,
    /// Monotonicity watermark for control-plane partition epochs.
    control_epochs: BTreeMap<PartitionId, Epoch>,
    /// Counter for generating unique ETags and payloads.
    write_counter: u64,
    /// Diagnostic counters.
    total_writes_acked: u64,
    total_failovers: u64,
    total_repairs: u64,
    total_restarts: u64,
    total_rebalances: u64,
}

const LEASE_DURATION_MS: u64 = 3_000;
const BUCKET: &str = "dst-bucket";

struct DstCluster {
    root: PathBuf,
    rng: SplitMix64,
    control: ClusterState,
    nodes: BTreeMap<NodeId, SimNode>,
    partitioned_node: Option<NodeId>,
    now_ms: u64,
    in_flight: Vec<InFlightFrame>,
    oracle: ClusterOracle,
    repl_faults: ReplicationFaults,
    router_faults: RouterFaults,
    /// Whether to fsync every disk write (true for durability-focused runs, false for high-seed speed).
    sync_disk: bool,
    keys: Vec<String>,
}

impl Drop for DstCluster {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl DstCluster {
    fn new(
        label: &str,
        seed: u64,
        num_nodes: u64,
        num_partitions: u32,
        replication_factor: usize,
        sync_disk: bool,
    ) -> Self {
        let root = make_temp_root(&format!("{label}_s{seed}"));
        let mut control = ClusterState::default();
        let mut nodes = BTreeMap::new();

        for id in 1..=num_nodes {
            let resp = control.apply(ControlCommand::RegisterNode(NodeInfo {
                id,
                addr: format!("127.0.0.1:{}", 19000 + id),
                rack: format!("rack-{}", ((id - 1) % 3) + 1),
                status: NodeStatus::Healthy,
            }));
            assert_eq!(resp, ControlResponse::Ok);

            let cluster_dir = root.join(format!("node{id}")).join("cluster");
            let store = ReplicaStore::open(&cluster_dir).expect("open replica store");
            nodes.insert(
                id,
                SimNode {
                    id,
                    cluster_dir,
                    store,
                    crashed: false,
                    observed_epoch: BTreeMap::new(),
                    cached_assignments: BTreeMap::new(),
                },
            );
        }

        let resp = control.apply(ControlCommand::AssignPartitions {
            num_partitions,
            replication_factor,
        });
        assert_eq!(
            resp,
            ControlResponse::PartitionsAssigned {
                count: num_partitions as usize
            }
        );

        let now_ms = 1_000u64;
        let mut oracle = ClusterOracle::default();

        // Acquire initial epoch-1 lease for every partition on its first replica.
        let part_ids: Vec<PartitionId> = control.partitions.keys().copied().collect();
        for p in part_ids {
            let first_replica = control.partitions[&p].replicas[0];
            let lease_resp = control.apply(ControlCommand::AcquireLease {
                partition: p,
                candidate: first_replica,
                now_ms,
                lease_duration_ms: LEASE_DURATION_MS,
            });
            let assignment = match lease_resp {
                ControlResponse::LeaseGranted(a) => a,
                other => panic!("initial lease acquisition failed: {other:?}"),
            };
            oracle.control_epochs.insert(p, assignment.epoch);
            for &rid in &assignment.replicas {
                let node = nodes.get_mut(&rid).unwrap();
                let fenced = node
                    .store
                    .fence_epoch(p, assignment.epoch)
                    .expect("initial epoch fence");
                node.observed_epoch.insert(p, fenced);
                node.cached_assignments.insert(p, assignment.clone());
            }
        }

        let keys = (0..6).map(|i| format!("obj-{i}")).collect();

        Self {
            root,
            rng: SplitMix64::new(seed),
            control,
            nodes,
            partitioned_node: None,
            now_ms,
            in_flight: Vec::new(),
            oracle,
            repl_faults: ReplicationFaults::default(),
            router_faults: RouterFaults::default(),
            sync_disk,
            keys,
        }
    }

    fn set_faults(&mut self, repl_faults: ReplicationFaults, router_faults: RouterFaults) {
        self.repl_faults = repl_faults;
        self.router_faults = router_faults;
        for node in self.nodes.values() {
            node.store.set_faults(repl_faults);
        }
    }

    fn disk_durability(&self, logical: Durability) -> Durability {
        if self.sync_disk {
            logical
        } else {
            Durability::Fast
        }
    }

    fn can_communicate(&self, a: NodeId, b: NodeId) -> bool {
        if self.nodes[&a].crashed || self.nodes[&b].crashed {
            return false;
        }
        let a_part = self.partitioned_node == Some(a);
        let b_part = self.partitioned_node == Some(b);
        a_part == b_part
    }

    fn crashed_count(&self) -> usize {
        self.nodes.values().filter(|n| n.crashed).count()
    }

    fn random_partition(&mut self) -> PartitionId {
        let count = self.control.partitions.len();
        self.rng.gen_range(count) as PartitionId
    }

    fn random_key(&mut self) -> String {
        let idx = self.rng.gen_range(self.keys.len());
        self.keys[idx].clone()
    }

    fn sync_cached_assignments_for_reachable(&mut self, partition: PartitionId) {
        let assignment = self.control.partitions[&partition].clone();
        for (&id, node) in &mut self.nodes {
            if !node.crashed && self.partitioned_node != Some(id) {
                node.cached_assignments.insert(partition, assignment.clone());
            }
        }
    }

    /// Execute a client write (`Put`, `Delete`, `If-None-Match: *`, `If-Match` `PUT`/`DELETE`)
    /// routed deterministically via `partition_for_key`.
    fn step_client_write(&mut self) -> Result<(), String> {
        let raw_key = self.random_key();
        let num_partitions = self.control.partitions.len() as u32;
        let partition = partition_for_key(BUCKET, &raw_key, num_partitions);
        let full_key = scoped_key(BUCKET, &raw_key);

        let assignment = self.control.partitions[&partition].clone();
        let Some(leader_id) = assignment.leader else {
            return Ok(());
        };
        if self.nodes[&leader_id].crashed {
            return Ok(());
        }

        // Enforce leader lease check (matching ClusterReplication.tla CheckLeaseOnCommit).
        if !self.router_faults.disable_lease_check && self.now_ms >= assignment.lease_expires_ms {
            return Ok(());
        }

        let durability = if self.rng.gen_bool(1, 5) {
            Durability::Strict
        } else {
            Durability::Group
        };

        self.oracle.write_counter += 1;
        let wseq = self.oracle.write_counter;
        let etag = format!("etag-{wseq}");
        let value = format!("val-{wseq}-p{partition}").into_bytes();

        let current_oracle_etag = self
            .oracle
            .objects
            .get(&(partition, full_key.clone()))
            .map(|(_, e)| e.clone());

        enum WriteKind {
            Put,
            Delete,
            IfNoneMatch,
            IfMatchPut(String),
            IfMatchDelete(String),
        }

        let op_choice = self.rng.gen_range(5);
        let (kind, op) = match op_choice {
            0 => (
                WriteKind::Put,
                ReplicationOp::Put {
                    key: full_key.clone(),
                    value: value.clone(),
                    etag: etag.clone(),
                },
            ),
            1 => (
                WriteKind::Delete,
                ReplicationOp::Delete {
                    key: full_key.clone(),
                },
            ),
            2 => (
                WriteKind::IfNoneMatch,
                ReplicationOp::ConditionalPut {
                    key: full_key.clone(),
                    value: value.clone(),
                    etag: etag.clone(),
                    if_none_match: true,
                    if_match: None,
                },
            ),
            3 => {
                // 70% chance use current oracle ETag (if present), 30% use stale ETag to test 412 refusal.
                let expected = if self.rng.gen_bool(7, 10) {
                    current_oracle_etag
                        .clone()
                        .unwrap_or_else(|| "stale-etag".to_string())
                } else {
                    "wrong-etag".to_string()
                };
                (
                    WriteKind::IfMatchPut(expected.clone()),
                    ReplicationOp::ConditionalPut {
                        key: full_key.clone(),
                        value: value.clone(),
                        etag: etag.clone(),
                        if_none_match: false,
                        if_match: Some(expected),
                    },
                )
            }
            _ => {
                let expected = if self.rng.gen_bool(7, 10) {
                    current_oracle_etag
                        .clone()
                        .unwrap_or_else(|| "stale-etag".to_string())
                } else {
                    "wrong-etag".to_string()
                };
                (
                    WriteKind::IfMatchDelete(expected.clone()),
                    ReplicationOp::ConditionalDelete {
                        key: full_key.clone(),
                        if_match: Some(expected),
                    },
                )
            }
        };

        let disk_dur = self.disk_durability(durability);
        let frame = match self.nodes[&leader_id]
            .store
            .prepare_and_apply_leader_write_opts(
                partition,
                assignment.epoch,
                op,
                disk_dur,
                self.router_faults.disable_cas_check,
            ) {
            Ok(f) => f,
            Err(ReplicationError::PreconditionFailed { .. }) => {
                // Verify precondition refusal agrees with oracle when CAS check is enabled.
                if !self.router_faults.disable_cas_check {
                    match kind {
                        WriteKind::IfNoneMatch if current_oracle_etag.is_none() => {
                            return Err(format!(
                                "If-None-Match: * refused on absent key ({partition}, {full_key})"
                            ));
                        }
                        WriteKind::IfMatchPut(ref exp) | WriteKind::IfMatchDelete(ref exp)
                            if current_oracle_etag.as_deref() == Some(exp.as_str()) =>
                        {
                            return Err(format!(
                                "If-Match refused despite matching oracle ETag {exp:?}"
                            ));
                        }
                        _ => {}
                    }
                }
                return Ok(());
            }
            Err(ReplicationError::StaleEpoch { .. }) => return Ok(()),
            Err(e) => return Err(format!("unexpected leader write error: {e}")),
        };

        // Replicate frame to followers.
        let required_followers = if self.repl_faults.disable_quorum_wait {
            0
        } else {
            quorum_required_followers(assignment.replicas.len(), durability)
        };

        let mut acked_followers: Vec<NodeId> = Vec::new();
        let mut fenced_by_higher_epoch = false;

        let followers: Vec<NodeId> = assignment
            .replicas
            .iter()
            .copied()
            .filter(|&id| id != leader_id)
            .collect();

        for fid in followers {
            // Queue a copy for delayed/duplicate/reordered delivery testing.
            if self.in_flight.len() < 64 && self.rng.gen_bool(1, 3) {
                self.in_flight.push(InFlightFrame {
                    src: leader_id,
                    dst: fid,
                    frame: frame.clone(),
                });
            }

            if !self.can_communicate(leader_id, fid) {
                continue;
            }
            // Random packet drop (15%) to exercise lagging followers + anti-entropy repair.
            if self.rng.gen_bool(15, 100) {
                self.in_flight.push(InFlightFrame {
                    src: leader_id,
                    dst: fid,
                    frame: frame.clone(),
                });
                continue;
            }

            // If a rejoining follower missed a failover epoch fence and has a sequence gap,
            // fence it at the current epoch first so `apply_frame` rejects the gap and
            // anti-entropy repair fills the missing prefix in order.
            if !self.repl_faults.disable_epoch_fencing {
                let fst = self.nodes[&fid].store.partition_state(partition);
                if fst.max_seen_epoch < frame.epoch && frame.seq > fst.applied_seq.saturating_add(1) {
                    let fenced = self.nodes[&fid]
                        .store
                        .fence_epoch(partition, frame.epoch)
                        .map_err(|e| format!("pre-stream fence on node {fid} failed: {e}"))?;
                    let obs = self
                        .nodes
                        .get_mut(&fid)
                        .unwrap()
                        .observed_epoch
                        .entry(partition)
                        .or_insert(0);
                    *obs = (*obs).max(fenced);
                }
            }

            // If follower is behind by > 0 frames, let apply_frame return OutOfOrderSeq so repair handles it later.
            match self.nodes[&fid].store.apply_frame(frame.clone(), disk_dur) {
                Ok(ReplicateResponse::Ack { .. }) => {
                    acked_followers.push(fid);
                    let obs = self
                        .nodes
                        .get_mut(&fid)
                        .unwrap()
                        .observed_epoch
                        .entry(partition)
                        .or_insert(0);
                    *obs = (*obs).max(frame.epoch);
                }
                Ok(ReplicateResponse::Rejected(ReplicationError::StaleEpoch { .. }))
                | Err(ReplicationError::StaleEpoch { .. }) => {
                    fenced_by_higher_epoch = true;
                }
                Ok(ReplicateResponse::Rejected(ReplicationError::OutOfOrderSeq { .. }))
                | Err(ReplicationError::OutOfOrderSeq { .. }) => {
                    // Follower is lagging; repair will catch it up.
                }
                other => {
                    return Err(format!("unexpected follower apply_frame result: {other:?}"));
                }
            }
        }

        if fenced_by_higher_epoch || acked_followers.len() < required_followers {
            // Roll back uncommitted leader (and any partial Strict follower) frame before returning error.
            self.nodes[&leader_id]
                .store
                .rollback_uncommitted_frame(partition, frame.seq, disk_dur)
                .map_err(|e| format!("rollback failed: {e}"))?;
            for fid in acked_followers {
                self.nodes[&fid]
                    .store
                    .rollback_uncommitted_frame(partition, frame.seq, disk_dur)
                    .map_err(|e| format!("follower rollback failed: {e}"))?;
            }
            // Drop any queued copies of this rolled-back frame so they cannot be replayed
            // under a reused sequence number in the same epoch.
            self.in_flight
                .retain(|m| !(m.frame.partition == partition && m.frame.epoch == frame.epoch && m.frame.seq == frame.seq));
            return Ok(());
        }

        // Write acknowledged (200 OK)! Update oracle and check CAS linearizability immediately.
        self.oracle.total_writes_acked += 1;
        match kind {
            WriteKind::Put => {
                self.oracle
                    .objects
                    .insert((partition, full_key.clone()), (value, etag));
            }
            WriteKind::Delete => {
                self.oracle.objects.remove(&(partition, full_key.clone()));
                self.oracle
                    .inm_winners_while_present
                    .remove(&(partition, full_key.clone()));
            }
            WriteKind::IfNoneMatch => {
                let count = self
                    .oracle
                    .inm_winners_while_present
                    .entry((partition, full_key.clone()))
                    .or_insert(0);
                *count += 1;
                if current_oracle_etag.is_some() {
                    return Err(format!(
                        "IfNoneMatchAtMostOnce / CasLinearizable violated: If-None-Match: * succeeded on existing key ({partition}, {full_key}) (winners={count})"
                    ));
                }
                self.oracle
                    .objects
                    .insert((partition, full_key.clone()), (value, etag));
            }
            WriteKind::IfMatchPut(exp) => {
                if current_oracle_etag.as_deref() != Some(exp.as_str()) {
                    return Err(format!(
                        "CasLinearizable violated: If-Match PUT succeeded with expected={exp:?} but oracle={current_oracle_etag:?}"
                    ));
                }
                self.oracle
                    .objects
                    .insert((partition, full_key.clone()), (value, etag));
            }
            WriteKind::IfMatchDelete(exp) => {
                if current_oracle_etag.as_deref() != Some(exp.as_str()) {
                    return Err(format!(
                        "CasLinearizable violated: If-Match DELETE succeeded with expected={exp:?} but oracle={current_oracle_etag:?}"
                    ));
                }
                self.oracle.objects.remove(&(partition, full_key.clone()));
                self.oracle
                    .inm_winners_while_present
                    .remove(&(partition, full_key.clone()));
            }
        }

        if durability != Durability::Fast {
            self.oracle.acked_durable.push(AckedWrite {
                partition,
                seq: frame.seq,
                epoch: frame.epoch,
                key: full_key,
            });
        }

        Ok(())
    }

    /// Deliver, duplicate, or drop a queued in-flight frame (exercises idempotency,
    /// sequence-gap refusal, and stale-epoch fencing).
    fn step_deliver_in_flight(&mut self) -> Result<(), String> {
        if self.in_flight.is_empty() {
            return Ok(());
        }
        let idx = self.rng.gen_range(self.in_flight.len());
        let msg = if self.rng.gen_bool(1, 3) {
            // Duplicate: keep in queue and deliver a copy.
            self.in_flight[idx].clone()
        } else {
            self.in_flight.swap_remove(idx)
        };

        if !self.can_communicate(msg.src, msg.dst) {
            return Ok(());
        }

        let partition = msg.frame.partition;
        let before = self.nodes[&msg.dst].store.partition_state(partition);
        let disk_dur = self.disk_durability(Durability::Group);
        if !self.repl_faults.disable_epoch_fencing
            && before.max_seen_epoch < msg.frame.epoch
            && msg.frame.seq > before.applied_seq.saturating_add(1)
        {
            let fenced = self.nodes[&msg.dst]
                .store
                .fence_epoch(partition, msg.frame.epoch)
                .map_err(|e| format!("in-flight pre-fence on node {} failed: {e}", msg.dst))?;
            let obs = self
                .nodes
                .get_mut(&msg.dst)
                .unwrap()
                .observed_epoch
                .entry(partition)
                .or_insert(0);
            *obs = (*obs).max(fenced);
        }
        let res = self.nodes[&msg.dst]
            .store
            .apply_frame(msg.frame.clone(), disk_dur);

        match res {
            Ok(ReplicateResponse::Ack { duplicate, .. }) => {
                if !self.repl_faults.disable_epoch_fencing && msg.frame.epoch < before.max_seen_epoch
                {
                    return Err(format!(
                        "stale-epoch frame (epoch {}) accepted by node {} at max_seen_epoch {}",
                        msg.frame.epoch, msg.dst, before.max_seen_epoch
                    ));
                }
                if !duplicate && msg.frame.epoch > before.max_seen_epoch {
                    let obs = self
                        .nodes
                        .get_mut(&msg.dst)
                        .unwrap()
                        .observed_epoch
                        .entry(partition)
                        .or_insert(0);
                    *obs = (*obs).max(msg.frame.epoch);
                }
            }
            Ok(ReplicateResponse::Rejected(_))
            | Err(ReplicationError::StaleEpoch { .. })
            | Err(ReplicationError::OutOfOrderSeq { .. }) => {}
            Err(e) => return Err(format!("unexpected in-flight apply error: {e}")),
        }
        Ok(())
    }

    /// Simulate a crash (up to 1 crashed node at a time) or restart a crashed node from disk.
    fn step_crash_or_restart(&mut self) -> Result<(), String> {
        let crashed_ids: Vec<NodeId> = self
            .nodes
            .values()
            .filter(|n| n.crashed)
            .map(|n| n.id)
            .collect();

        if !crashed_ids.is_empty() {
            // Restart the crashed node from disk (`ReplicaStore::open`).
            let id = crashed_ids[0];
            let cluster_dir = self.nodes[&id].cluster_dir.clone();
            let reopened = ReplicaStore::open(&cluster_dir)
                .map_err(|e| format!("reopen node {id} replica store: {e}"))?;
            reopened.set_faults(self.repl_faults);
            let node = self.nodes.get_mut(&id).unwrap();
            node.store = reopened;
            node.crashed = false;
            self.oracle.total_restarts += 1;
            return Ok(());
        }

        // Crash one random node (respecting MaxCrashes = 1, and don't crash if a different
        // node is already partitioned so majority quorum remains >= 2).
        if self.crashed_count() == 0 && self.partitioned_node.is_none() {
            let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
            let victim = ids[self.rng.gen_range(ids.len())];
            self.nodes.get_mut(&victim).unwrap().crashed = true;
        }
        Ok(())
    }

    /// Partition a single live node from the majority, or heal an active partition.
    fn step_partition_or_heal(&mut self) {
        if self.partitioned_node.is_some() {
            self.partitioned_node = None;
            return;
        }
        // Only partition if no node is currently crashed (so majority >= 2 stays reachable).
        if self.crashed_count() == 0 {
            let ids: Vec<NodeId> = self.nodes.keys().copied().collect();
            let target = ids[self.rng.gen_range(ids.len())];
            self.partitioned_node = Some(target);
        }
    }

    /// Advance virtual clock, renew active leases or expire + trigger `epoch + 1` leader failover
    /// promoting the most up-to-date replica from the surviving majority quorum.
    fn step_clock_and_failover(&mut self) -> Result<(), String> {
        let partition = self.random_partition();
        let assignment = self.control.partitions[&partition].clone();

        // Advance clock either within lease (renew) or past lease_expires_ms (failover).
        let force_expiry = self.rng.gen_bool(45, 100)
            || assignment
                .leader
                .map(|l| self.nodes[&l].crashed || self.partitioned_node == Some(l))
                .unwrap_or(true);

        if force_expiry {
            self.now_ms = self
                .now_ms
                .max(assignment.lease_expires_ms)
                .saturating_add(10);
        } else {
            self.now_ms = self.now_ms.saturating_add(250);
            if let Some(lid) = assignment.leader {
                if self.now_ms < assignment.lease_expires_ms
                    && !self.nodes[&lid].crashed
                    && self.partitioned_node != Some(lid)
                {
                    let resp = self.control.apply(ControlCommand::RenewLease {
                        partition,
                        leader: lid,
                        epoch: assignment.epoch,
                        now_ms: self.now_ms,
                        lease_duration_ms: LEASE_DURATION_MS,
                    });
                    if let ControlResponse::LeaseGranted(_) = resp {
                        self.sync_cached_assignments_for_reachable(partition);
                    }
                    return Ok(());
                }
            }
        }

        // Failover: select the surviving majority quorum for this partition.
        let quorum: Vec<NodeId> = assignment
            .replicas
            .iter()
            .copied()
            .filter(|&id| !self.nodes[&id].crashed && self.partitioned_node != Some(id))
            .collect();

        let needed = (assignment.replicas.len() / 2) + 1;
        if quorum.len() < needed {
            return Ok(());
        }

        // Pick the replica in `quorum` with the most up-to-date log `(last_epoch, applied_seq)`.
        let mut best_node = quorum[0];
        let mut best_key = (0u64, 0u64);
        for &id in &quorum {
            let st = self.nodes[&id].store.partition_state(partition);
            let last_ep = st.log.last().map(|f| f.epoch).unwrap_or(0);
            let key = (last_ep, st.applied_seq);
            if key > best_key || (key == best_key && Some(id) != assignment.leader) {
                best_key = key;
                best_node = id;
            }
        }

        let lease_resp = self.control.apply(ControlCommand::AcquireLease {
            partition,
            candidate: best_node,
            now_ms: self.now_ms,
            lease_duration_ms: LEASE_DURATION_MS,
        });
        let new_assignment = match lease_resp {
            ControlResponse::LeaseGranted(a) => a,
            ControlResponse::Rejected(_) => return Ok(()),
            other => return Err(format!("unexpected AcquireLease response: {other:?}")),
        };

        // Update monotonicity watermark for control-plane epoch.
        let prev_ep = *self.oracle.control_epochs.get(&partition).unwrap_or(&0);
        if new_assignment.epoch <= prev_ep {
            return Err(format!(
                "EpochMonotonicity violated on failover: old={prev_ep}, new={}",
                new_assignment.epoch
            ));
        }
        self.oracle.control_epochs.insert(partition, new_assignment.epoch);

        // Fence all reachable replicas in the quorum at `new_assignment.epoch` and catch up
        // the new leader if any quorum member had extra frames.
        for &rid in &quorum {
            let fenced = self.nodes[&rid]
                .store
                .fence_epoch(partition, new_assignment.epoch)
                .map_err(|e| format!("fence_epoch on node {rid} failed: {e}"))?;
            let obs = self
                .nodes
                .get_mut(&rid)
                .unwrap()
                .observed_epoch
                .entry(partition)
                .or_insert(0);
            *obs = (*obs).max(fenced);
        }

        // Reconcile any missing frames from quorum members into the new leader.
        let leader_seq = self.nodes[&best_node]
            .store
            .partition_state(partition)
            .applied_seq;
        let mut best_source: Option<(u64, Vec<ReplicationFrame>)> = None;
        for &rid in &quorum {
            if rid == best_node {
                continue;
            }
            let status = self.nodes[&rid].store.status_since(partition, leader_seq);
            if status.applied_seq > leader_seq {
                let replace = best_source
                    .as_ref()
                    .map(|(s, _)| status.applied_seq > *s)
                    .unwrap_or(true);
                if replace {
                    best_source = Some((status.applied_seq, status.frames));
                }
            }
        }
        if let Some((_, frames)) = best_source {
            let disk_dur = self.disk_durability(Durability::Group);
            for mut frame in frames {
                frame.epoch = new_assignment.epoch;
                self.nodes[&best_node]
                    .store
                    .apply_frame(frame, disk_dur)
                    .map_err(|e| format!("reconcile new leader failed: {e}"))?;
            }
        }

        self.sync_cached_assignments_for_reachable(partition);
        self.oracle.total_failovers += 1;
        Ok(())
    }

    /// Run leader-driven anti-entropy catch-up repair (frame streaming or snapshot install).
    fn step_anti_entropy_repair(&mut self) -> Result<(), String> {
        let partition = self.random_partition();
        let assignment = self.control.partitions[&partition].clone();
        let Some(leader_id) = assignment.leader else {
            return Ok(());
        };
        if self.nodes[&leader_id].crashed || self.now_ms >= assignment.lease_expires_ms {
            return Ok(());
        }

        let leader_state = self.nodes[&leader_id].store.partition_state(partition);
        let leader_digest = leader_state.state_digest();
        let disk_dur = self.disk_durability(Durability::Group);

        for &fid in &assignment.replicas {
            if fid == leader_id || !self.can_communicate(leader_id, fid) {
                continue;
            }
            let target_status = self.nodes[&fid].store.status_since(partition, u64::MAX);
            if target_status.applied_seq >= leader_state.applied_seq
                && (target_status.applied_seq > leader_state.applied_seq
                    || target_status.state_digest == leader_digest)
            {
                continue;
            }

            let target_epoch = target_status
                .max_seen_epoch
                .max(assignment.epoch)
                .max(leader_state.max_seen_epoch)
                .max(1);

            let missing: Vec<ReplicationFrame> = leader_state
                .log
                .iter()
                .filter(|f| f.seq > target_status.applied_seq)
                .cloned()
                .collect();

            let contiguous = target_status.applied_seq < leader_state.applied_seq
                && !missing.is_empty()
                && missing[0].seq == target_status.applied_seq.saturating_add(1)
                && missing.last().map(|f| f.seq == leader_state.applied_seq).unwrap_or(false);

            if contiguous {
                for mut frame in missing {
                    frame.epoch = frame.epoch.max(target_epoch);
                    self.nodes[&fid]
                        .store
                        .apply_frame(frame, disk_dur)
                        .map_err(|e| format!("repair apply_frame failed: {e}"))?;
                }
            } else {
                let mut snap_state: PartitionReplicaState = leader_state.clone();
                snap_state.max_seen_epoch = target_epoch;
                self.nodes[&fid]
                    .store
                    .install_snapshot(partition, snap_state, disk_dur)
                    .map_err(|e| format!("repair install_snapshot failed: {e}"))?;
            }

            let obs = self
                .nodes
                .get_mut(&fid)
                .unwrap()
                .observed_epoch
                .entry(partition)
                .or_insert(0);
            *obs = (*obs).max(target_epoch);

            let after = self.nodes[&fid].store.status_since(partition, u64::MAX);
            if after.applied_seq != leader_state.applied_seq || after.state_digest != leader_digest {
                return Err(format!(
                    "post-repair digest mismatch on node {fid} p{partition}: seq {} vs {}, digest {} vs {}",
                    after.applied_seq, leader_state.applied_seq, after.state_digest, leader_digest
                ));
            }
            self.oracle.total_repairs += 1;
        }
        Ok(())
    }

    /// Execute a safe two-phase rebalance move driven by `compute_rebalance_plan` and
    /// `rebalance_move_step` (for 4+ node clusters).
    fn step_rebalance(&mut self) -> Result<(), String> {
        if self.nodes.len() < 4 || self.crashed_count() > 0 || self.partitioned_node.is_some() {
            return Ok(());
        }

        let snap = self.control.snapshot();
        let plan = compute_rebalance_plan(&snap, &[], true);
        let Some(mv) = plan.moves.first() else {
            return Ok(());
        };

        let partition = mv.partition;
        let assignment = self.control.partitions[&partition].clone();
        let Some(leader_id) = assignment.leader else {
            return Ok(());
        };
        if self.now_ms >= assignment.lease_expires_ms {
            return Ok(());
        }

        // Drive rebalance_move_step FSM: Planned -> CatchingUp -> CaughtUp -> Committed.
        let phase = rebalance_move_step(RebalanceMovePhase::Planned, RebalanceMoveEvent::StartCatchUp)
            .map_err(|r| format!("rebalance_move_step StartCatchUp failed: {r:?}"))?;

        let leader_state = self.nodes[&leader_id].store.partition_state(partition);
        let leader_digest = leader_state.state_digest();
        let disk_dur = self.disk_durability(Durability::Group);

        for &incoming in &mv.incoming {
            let mut snap_state = leader_state.clone();
            snap_state.max_seen_epoch = snap_state
                .max_seen_epoch
                .max(assignment.epoch)
                .max(self.nodes[&incoming].store.partition_state(partition).max_seen_epoch)
                .max(1);
            self.nodes[&incoming]
                .store
                .install_snapshot(partition, snap_state.clone(), disk_dur)
                .map_err(|e| format!("rebalance install_snapshot failed: {e}"))?;
            let obs = self
                .nodes
                .get_mut(&incoming)
                .unwrap()
                .observed_epoch
                .entry(partition)
                .or_insert(0);
            *obs = (*obs).max(snap_state.max_seen_epoch);

            let after = self.nodes[&incoming].store.status_since(partition, u64::MAX);
            if after.applied_seq != leader_state.applied_seq || after.state_digest != leader_digest {
                return Err(format!(
                    "rebalance incoming node {incoming} failed post-catchup digest check"
                ));
            }
        }

        let phase = rebalance_move_step(phase, RebalanceMoveEvent::CatchUpVerified)
            .map_err(|r| format!("rebalance_move_step CatchUpVerified failed: {r:?}"))?;
        let phase = rebalance_move_step(phase, RebalanceMoveEvent::CommitCutover)
            .map_err(|r| format!("rebalance_move_step CommitCutover failed: {r:?}"))?;
        assert_eq!(phase, RebalanceMovePhase::Committed);

        // If leader is changing, perform graceful TransferLease before shrinking outgoing replica.
        let mut union_replicas = assignment.replicas.clone();
        for &inc in &mv.incoming {
            if !union_replicas.contains(&inc) {
                union_replicas.push(inc);
            }
        }
        let _ = self.control.apply(ControlCommand::UpdatePartitionReplicas {
            partition,
            replicas: union_replicas,
        });

        if let Some(target_leader) = mv.target_leader {
            if target_leader != leader_id {
                let transfer_resp = self.control.apply(ControlCommand::TransferLease {
                    partition,
                    from_leader: leader_id,
                    from_epoch: assignment.epoch,
                    to_leader: target_leader,
                    now_ms: self.now_ms,
                    lease_duration_ms: LEASE_DURATION_MS,
                });
                if let ControlResponse::LeaseGranted(new_assign) = transfer_resp {
                    self.oracle.control_epochs.insert(partition, new_assign.epoch);
                    for &rid in &mv.target_replicas {
                        let fenced = self.nodes[&rid]
                            .store
                            .fence_epoch(partition, new_assign.epoch)
                            .map_err(|e| format!("rebalance fence failed: {e}"))?;
                        let obs = self
                            .nodes
                            .get_mut(&rid)
                            .unwrap()
                            .observed_epoch
                            .entry(partition)
                            .or_insert(0);
                        *obs = (*obs).max(fenced);
                    }
                }
            }
        }

        let _ = self.control.apply(ControlCommand::UpdatePartitionReplicas {
            partition,
            replicas: mv.target_replicas.clone(),
        });
        self.sync_cached_assignments_for_reachable(partition);
        self.oracle.total_rebalances += 1;
        Ok(())
    }

    /// Check all `ClusterReplication.tla` safety invariants + linearizable Get/follower reads.
    fn check_invariants(&self) -> Result<(), String> {
        for (&partition, assignment) in &self.control.partitions {
            // 1. EpochMonotonicity (control plane).
            let prev_ctrl_ep = *self.oracle.control_epochs.get(&partition).unwrap_or(&0);
            if assignment.epoch < prev_ctrl_ep {
                return Err(format!(
                    "EpochMonotonicity violated in control plane p{partition}: {} < {prev_ctrl_ep}",
                    assignment.epoch
                ));
            }

            // 2. AtMostOneActiveLeader: never two non-crashed nodes believing they hold an
            //    unexpired lease at different epochs simultaneously.
            let mut active_leaders: Vec<(NodeId, Epoch)> = Vec::new();
            for node in self.nodes.values() {
                if node.crashed {
                    continue;
                }
                if let Some(cached) = node.cached_assignments.get(&partition) {
                    if cached.leader == Some(node.id) && self.now_ms < cached.lease_expires_ms {
                        active_leaders.push((node.id, cached.epoch));
                    }
                }
            }
            if active_leaders.len() > 1 {
                return Err(format!(
                    "AtMostOneActiveLeader violated for p{partition} at now_ms={}: {:?}",
                    self.now_ms, active_leaders
                ));
            }

            // 3. EpochMonotonicity (every live replica's durable `max_seen_epoch`).
            for node in self.nodes.values() {
                if node.crashed {
                    continue;
                }
                let st = node.store.partition_state(partition);
                let prev_obs = *node.observed_epoch.get(&partition).unwrap_or(&0);
                if st.max_seen_epoch < prev_obs {
                    return Err(format!(
                        "EpochMonotonicity violated on node {} p{partition}: max_seen_epoch={} < observed={prev_obs}",
                        node.id, st.max_seen_epoch
                    ));
                }
            }

            // 4. AckedWriteDurableAcrossFailover & linearizable leader reads.
            let active_leader = assignment.leader.filter(|&lid| {
                !self.nodes[&lid].crashed && self.now_ms < assignment.lease_expires_ms
            });

            for w in self
                .oracle
                .acked_durable
                .iter()
                .filter(|w| w.partition == partition)
            {
                let any_live_has = assignment.replicas.iter().any(|&rid| {
                    !self.nodes[&rid].crashed
                        && self.nodes[&rid]
                            .store
                            .partition_state(partition)
                            .log
                            .iter()
                            .any(|f| f.seq == w.seq)
                });
                if !any_live_has {
                    return Err(format!(
                        "AckedWriteDurableAcrossFailover violated: acked write (p{}, seq={}, epoch={}, key={}) lost on all live replicas",
                        w.partition, w.seq, w.epoch, w.key
                    ));
                }
                if let Some(lid) = active_leader {
                    let leader_st = self.nodes[&lid].store.partition_state(partition);
                    if !leader_st.log.iter().any(|f| f.seq == w.seq) {
                        return Err(format!(
                            "AckedWriteDurableAcrossFailover violated: active leader node {lid} missing acked write (p{}, seq={}, key={})",
                            w.partition, w.seq, w.key
                        ));
                    }
                }
            }

            // 5. Linearizable Get on active leader + read-index follower read check.
            if let Some(lid) = active_leader {
                let leader_st = self.nodes[&lid].store.partition_state(partition);
                for raw_key in &self.keys {
                    let full_key = scoped_key(BUCKET, raw_key);
                    let expected = self.oracle.objects.get(&(partition, full_key.clone()));
                    let actual = leader_st.objects.get(&full_key);
                    match (expected, actual) {
                        (Some((exp_val, exp_etag)), Some(obj)) => {
                            if obj.value != *exp_val || obj.etag != *exp_etag {
                                return Err(format!(
                                    "Linearizable Get mismatch on leader node {lid} p{partition} key {full_key}: expected etag={exp_etag}, got etag={}",
                                    obj.etag
                                ));
                            }
                        }
                        (None, None) => {}
                        (exp, act) => {
                            return Err(format!(
                                "Linearizable Get presence mismatch on leader node {lid} p{partition} key {full_key}: expected={:?}, actual={:?}",
                                exp.map(|(_, e)| e.as_str()),
                                act.map(|o| o.etag.as_str())
                            ));
                        }
                    }

                    // Follower read-index check: any caught-up follower must also agree with oracle.
                    for &fid in &assignment.replicas {
                        if fid == lid || self.nodes[&fid].crashed {
                            continue;
                        }
                        let fst = self.nodes[&fid].store.partition_state(partition);
                        if fst.max_seen_epoch >= assignment.epoch
                            && fst.applied_seq >= leader_st.applied_seq
                        {
                            let f_actual = fst.objects.get(&full_key);
                            let matches = match (expected, f_actual) {
                                (Some((ev, ee)), Some(o)) => o.value == *ev && o.etag == *ee,
                                (None, None) => true,
                                _ => false,
                            };
                            if !matches {
                                return Err(format!(
                                    "Follower read-index mismatch on node {fid} p{partition} key {full_key}"
                                ));
                            }
                        }
                    }
                }
            }
        }

        // 6. IfNoneMatchAtMostOnce check across all keys.
        for ((partition, key), &count) in &self.oracle.inm_winners_while_present {
            if count > 1 {
                return Err(format!(
                    "IfNoneMatchAtMostOnce violated for (p{partition}, {key}): {count} winners"
                ));
            }
        }

        Ok(())
    }

    /// Run `steps` randomized deterministic operations and assert all invariants after every step.
    fn run(&mut self, steps: usize) -> Result<(), String> {
        for step in 0..steps {
            let action = self.rng.gen_range(100);
            let step_res = match action {
                0..=44 => self.step_client_write(),
                45..=59 => self.step_deliver_in_flight(),
                60..=71 => self.step_clock_and_failover(),
                72..=81 => self.step_anti_entropy_repair(),
                82..=88 => {
                    self.step_partition_or_heal();
                    Ok(())
                }
                89..=94 => self.step_crash_or_restart(),
                _ => self.step_rebalance(),
            };
            if let Err(e) = step_res {
                return Err(format!("step {step}: {e}"));
            }
            if let Err(e) = self.check_invariants() {
                return Err(format!("step {step} invariant failure: {e}"));
            }
        }
        Ok(())
    }
}

#[test]
fn dst_three_node_100_seeds_preserves_all_tla_invariants() {
    let mut total_acked = 0u64;
    let mut total_failovers = 0u64;
    let mut total_repairs = 0u64;
    let mut total_restarts = 0u64;

    for seed in 1..=100u64 {
        let mut cluster = DstCluster::new("3node", seed, 3, 2, 3, false);
        cluster
            .run(40)
            .unwrap_or_else(|e| panic!("3-node DST seed {seed} failed: {e}"));
        total_acked += cluster.oracle.total_writes_acked;
        total_failovers += cluster.oracle.total_failovers;
        total_repairs += cluster.oracle.total_repairs;
        total_restarts += cluster.oracle.total_restarts;
    }

    assert!(total_acked >= 200, "expected >= 200 acked writes, got {total_acked}");
    assert!(total_failovers >= 50, "expected >= 50 failovers, got {total_failovers}");
    assert!(total_repairs >= 10, "expected >= 10 repairs, got {total_repairs}");
    assert!(total_restarts >= 20, "expected >= 20 crash-restarts, got {total_restarts}");
}

#[test]
fn dst_four_node_rebalance_20_seeds_preserves_all_invariants() {
    let mut total_acked = 0u64;
    let mut total_rebalances = 0u64;

    for seed in 1001..=1020u64 {
        let mut cluster = DstCluster::new("4node", seed, 4, 4, 3, false);
        cluster
            .run(45)
            .unwrap_or_else(|e| panic!("4-node DST seed {seed} failed: {e}"));
        total_acked += cluster.oracle.total_writes_acked;
        total_rebalances += cluster.oracle.total_rebalances;
    }

    assert!(total_acked >= 50, "expected >= 50 acked writes, got {total_acked}");
    assert!(
        total_rebalances >= 1,
        "expected >= 1 rebalance moves across 20 seeds, got {total_rebalances}"
    );
}

#[test]
fn dst_three_node_synced_disk_durability_crash_restart_seeds() {
    // Runs with real fsync (`sync_disk = true`) across 5 seeds to verify durable on-disk
    // persistence of `p<id>.json` across crashes, restarts, and failovers.
    for seed in 2001..=2005u64 {
        let mut cluster = DstCluster::new("3node_sync", seed, 3, 2, 3, true);
        cluster
            .run(30)
            .unwrap_or_else(|e| panic!("synced 3-node DST seed {seed} failed: {e}"));
    }
}

#[test]
fn negative_control_disable_epoch_fencing_catches_stale_epoch_overwrite() {
    let mut cluster = DstCluster::new("neg_fence", 42, 3, 1, 3, false);
    cluster.set_faults(
        ReplicationFaults {
            disable_epoch_fencing: true,
            disable_quorum_wait: false,
        },
        RouterFaults::default(),
    );

    let partition = 0;
    let old_leader = cluster.control.partitions[&partition].leader.unwrap();
    let old_epoch = cluster.control.partitions[&partition].epoch;
    let full_key = scoped_key(BUCKET, "obj-0");

    // Epoch 1 write succeeds normally.
    let stale_frame = ReplicationFrame {
        partition,
        epoch: old_epoch,
        seq: 1,
        op: ReplicationOp::Put {
            key: full_key.clone(),
            value: b"stale-epoch-payload".to_vec(),
            etag: "stale-etag".to_string(),
        },
    };

    // Expire lease and fail over to epoch 2 on a new leader.
    cluster.now_ms += LEASE_DURATION_MS + 10;
    let new_leader = cluster.control.partitions[&partition]
        .replicas
        .iter()
        .copied()
        .find(|&id| id != old_leader)
        .unwrap();
    let lease_resp = cluster.control.apply(ControlCommand::AcquireLease {
        partition,
        candidate: new_leader,
        now_ms: cluster.now_ms,
        lease_duration_ms: LEASE_DURATION_MS,
    });
    let new_assign = match lease_resp {
        ControlResponse::LeaseGranted(a) => a,
        other => panic!("expected failover lease: {other:?}"),
    };
    assert_eq!(new_assign.epoch, old_epoch + 1);
    cluster.oracle.control_epochs.insert(partition, new_assign.epoch);

    for &rid in &new_assign.replicas {
        let fenced = cluster.nodes[&rid]
            .store
            .fence_epoch(partition, new_assign.epoch)
            .expect("fence new epoch");
        cluster
            .nodes
            .get_mut(&rid)
            .unwrap()
            .observed_epoch
            .insert(partition, fenced);
    }
    cluster.sync_cached_assignments_for_reachable(partition);

    // Epoch 2 write is acknowledged on the new leader and quorum.
    let fresh_frame = cluster.nodes[&new_leader]
        .store
        .prepare_and_apply_leader_write(
            partition,
            new_assign.epoch,
            ReplicationOp::Put {
                key: full_key.clone(),
                value: b"fresh-epoch2-payload".to_vec(),
                etag: "fresh-etag".to_string(),
            },
            Durability::Fast,
        )
        .expect("epoch 2 leader write");
    for &rid in &new_assign.replicas {
        if rid != new_leader {
            cluster.nodes[&rid]
                .store
                .apply_frame(fresh_frame.clone(), Durability::Fast)
                .expect("epoch 2 follower apply");
        }
    }
    cluster.oracle.objects.insert(
        (partition, full_key.clone()),
        (b"fresh-epoch2-payload".to_vec(), "fresh-etag".to_string()),
    );
    cluster.oracle.acked_durable.push(AckedWrite {
        partition,
        seq: fresh_frame.seq,
        epoch: fresh_frame.epoch,
        key: full_key,
    });

    // Now deliver the stale epoch-1 frame to the new leader with epoch fencing DISABLED.
    // Because `disable_epoch_fencing = true`, the store accepts it and regresses `max_seen_epoch`
    // and overwrites the epoch-2 payload.
    cluster.nodes[&new_leader]
        .store
        .apply_frame(stale_frame, Durability::Fast)
        .expect("fencing disabled must accept stale frame");

    let violation = cluster
        .check_invariants()
        .expect_err("DST invariant checker MUST catch stale-epoch overwrite when fencing is disabled");
    assert!(
        violation.contains("EpochMonotonicity") || violation.contains("Linearizable Get mismatch"),
        "expected epoch monotonicity or overwrite violation, got: {violation}"
    );
}

#[test]
fn negative_control_disable_quorum_wait_catches_lost_acked_write_across_failover() {
    let mut cluster = DstCluster::new("neg_quorum", 77, 3, 1, 3, false);
    cluster.set_faults(
        ReplicationFaults {
            disable_epoch_fencing: false,
            disable_quorum_wait: true,
        },
        RouterFaults::default(),
    );

    let partition = 0;
    let leader_id = cluster.control.partitions[&partition].leader.unwrap();
    let epoch = cluster.control.partitions[&partition].epoch;
    let full_key = scoped_key(BUCKET, "obj-0");

    // Partition the leader away from both followers so 0 followers receive the frame.
    cluster.partitioned_node = Some(leader_id);

    // Leader applies locally and acknowledges WITHOUT waiting for follower quorum
    // (`disable_quorum_wait = true`).
    let frame = cluster.nodes[&leader_id]
        .store
        .prepare_and_apply_leader_write(
            partition,
            epoch,
            ReplicationOp::Put {
                key: full_key.clone(),
                value: b"unreplicated-payload".to_vec(),
                etag: "lost-etag".to_string(),
            },
            Durability::Fast,
        )
        .expect("leader local write");
    cluster.oracle.objects.insert(
        (partition, full_key.clone()),
        (b"unreplicated-payload".to_vec(), "lost-etag".to_string()),
    );
    cluster.oracle.acked_durable.push(AckedWrite {
        partition,
        seq: frame.seq,
        epoch: frame.epoch,
        key: full_key,
    });

    // Crash the leader and fail over to a surviving follower.
    cluster.partitioned_node = None;
    cluster.nodes.get_mut(&leader_id).unwrap().crashed = true;
    cluster.now_ms += LEASE_DURATION_MS + 10;
    let new_leader = cluster.control.partitions[&partition]
        .replicas
        .iter()
        .copied()
        .find(|&id| id != leader_id)
        .unwrap();
    let _ = cluster.control.apply(ControlCommand::AcquireLease {
        partition,
        candidate: new_leader,
        now_ms: cluster.now_ms,
        lease_duration_ms: LEASE_DURATION_MS,
    });
    cluster.sync_cached_assignments_for_reachable(partition);

    let violation = cluster
        .check_invariants()
        .expect_err("DST invariant checker MUST catch lost acknowledged write when quorum wait is disabled");
    assert!(
        violation.contains("AckedWriteDurableAcrossFailover"),
        "expected AckedWriteDurableAcrossFailover violation, got: {violation}"
    );
}

#[test]
fn negative_control_disable_cas_check_catches_duplicate_if_none_match_winner() {
    let mut cluster = DstCluster::new("neg_cas", 99, 3, 1, 3, false);
    cluster.set_faults(
        ReplicationFaults::default(),
        RouterFaults {
            disable_lease_check: false,
            disable_cas_check: true,
            disable_write_serialization: false,
        },
    );

    let partition = 0;
    let leader_id = cluster.control.partitions[&partition].leader.unwrap();
    let epoch = cluster.control.partitions[&partition].epoch;
    let full_key = scoped_key(BUCKET, "obj-0");

    // Two If-None-Match: * writes to the same absent key with `disable_cas_check = true`.
    for i in 1..=2 {
        let frame = cluster.nodes[&leader_id]
            .store
            .prepare_and_apply_leader_write_opts(
                partition,
                epoch,
                ReplicationOp::ConditionalPut {
                    key: full_key.clone(),
                    value: format!("winner-{i}").into_bytes(),
                    etag: format!("etag-{i}"),
                    if_none_match: true,
                    if_match: None,
                },
                Durability::Fast,
                cluster.router_faults.disable_cas_check,
            )
            .expect("CAS disabled must accept both If-None-Match writes");
        for &rid in &cluster.control.partitions[&partition].replicas {
            if rid != leader_id {
                cluster.nodes[&rid]
                    .store
                    .apply_frame(frame.clone(), Durability::Fast)
                    .expect("follower apply");
            }
        }
        *cluster
            .oracle
            .inm_winners_while_present
            .entry((partition, full_key.clone()))
            .or_insert(0) += 1;
        cluster.oracle.objects.insert(
            (partition, full_key.clone()),
            (format!("winner-{i}").into_bytes(), format!("etag-{i}")),
        );
    }

    let violation = cluster
        .check_invariants()
        .expect_err("DST invariant checker MUST catch duplicate If-None-Match: * winner when CAS check is disabled");
    assert!(
        violation.contains("IfNoneMatchAtMostOnce"),
        "expected IfNoneMatchAtMostOnce violation, got: {violation}"
    );
}
