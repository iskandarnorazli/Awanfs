//! Automatic cluster bootstrap, partition lease renewal, failover, anti-entropy repair,
//! readiness gating, and graceful lease handover on shutdown (`CLUSTERING.md` Sections 4 & 9, #897).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use openraft::BasicNode;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::clock::{Clock, ClockGuard};
use crate::cluster::raft::ControlPlaneNode;
use crate::cluster::types::{
    ControlCommand, ControlResponse, NodeId, NodeInfo, NodeStatus,
};

/// Configuration for automatic multi-node cluster bootstrap and background lease/repair loops.
#[derive(Debug, Clone)]
pub struct ClusterBootstrapConfig {
    pub node_id: NodeId,
    pub advertise_addr: String,
    pub rack: String,
    pub peers: BTreeMap<NodeId, String>,
    pub num_partitions: u32,
    pub replication_factor: usize,
    pub lease_ms: u64,
}

/// Callback invoked whenever cluster readiness changes (`None` = ready, `Some(reason)` = not ready).
pub type ReadinessCallback = Arc<dyn Fn(Option<String>) + Send + Sync>;

/// Running background cluster lease/repair loops handle.
pub struct ClusterLoopsHandle {
    node_id: NodeId,
    lease_ms: u64,
    clock: Arc<dyn Clock>,
    shutdown_tx: watch::Sender<bool>,
    join: JoinHandle<()>,
}

impl ClusterLoopsHandle {
    /// Stop background loops, gracefully transfer/release held partition leases, and return.
    pub async fn stop_and_handover(self, node: &ControlPlaneNode) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.join.await;

        let snap = node.read_state().await;
        let now_ms = self.clock.now_ns() / 1_000_000;
        for (&partition, assign) in &snap.partitions {
            if assign.leader != Some(self.node_id) {
                continue;
            }
            // Prefer graceful TransferLease to a healthy follower; fall back to ReleaseLease.
            let target = assign
                .replicas
                .iter()
                .copied()
                .find(|&id| {
                    id != self.node_id
                        && snap
                            .nodes
                            .get(&id)
                            .is_some_and(|n| n.status == NodeStatus::Healthy)
                });
            let handed_over = if let Some(to_leader) = target {
                matches!(
                    node.router()
                        .submit_control_command(ControlCommand::TransferLease {
                            partition,
                            from_leader: self.node_id,
                            from_epoch: assign.epoch,
                            to_leader,
                            now_ms,
                            lease_duration_ms: self.lease_ms,
                        })
                        .await,
                    Ok(ControlResponse::LeaseGranted(_))
                )
            } else {
                false
            };
            if !handed_over {
                let _ = node
                    .router()
                    .submit_control_command(ControlCommand::ReleaseLease {
                        partition,
                        leader: self.node_id,
                        epoch: assign.epoch,
                    })
                    .await;
            }
        }
    }
}

/// Spawn automatic cluster bootstrap, lease acquisition/renewal, failover, and anti-entropy repair.
pub fn spawn_cluster_loops(
    node: Arc<ControlPlaneNode>,
    cfg: ClusterBootstrapConfig,
    clock: Arc<dyn Clock>,
    clock_guard: Arc<ClockGuard>,
    on_readiness: ReadinessCallback,
) -> ClusterLoopsHandle {
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let node_id = cfg.node_id;
    let lease_ms = cfg.lease_ms;
    let clock_for_handle = Arc::clone(&clock);

    on_readiness(Some("cluster initializing".to_string()));

    let join = tokio::spawn(async move {
        let lowest_id = cfg.peers.keys().copied().min().unwrap_or(cfg.node_id);
        let members: BTreeMap<NodeId, BasicNode> = cfg
            .peers
            .iter()
            .map(|(&id, addr)| (id, BasicNode { addr: addr.clone() }))
            .collect();

        let tick_ms = (cfg.lease_ms / 6).clamp(100, 400);
        let renew_margin_ms = (cfg.lease_ms / 2).max(500);
        let repair_interval = Duration::from_millis(cfg.lease_ms.max(1_000));
        let mut last_repair = Instant::now() - repair_interval;
        let mut sm_rx = node.state_machine().subscribe();
        let mut initialized_sent = false;
        let mut self_registered = false;

        loop {
            if *shutdown_rx.borrow() {
                break;
            }

            // 1. Lowest node_id initializes openraft membership once peers are reachable.
            if !initialized_sent && cfg.node_id == lowest_id {
                match node.raft().is_initialized().await {
                    Ok(true) => {
                        initialized_sent = true;
                    }
                    Ok(false) => {
                        match node.initialize(members.clone()).await {
                            Ok(()) => {
                                initialized_sent = true;
                            }
                            Err(e) => {
                                if e.contains("NotAllowed") || e.contains("already") {
                                    initialized_sent = true;
                                }
                            }
                        }
                    }
                    Err(_) => {}
                }
            }

            let (now_ns, clock_frozen) = clock_guard.sample(clock.as_ref());
            let now_ms = now_ns / 1_000_000;

            if clock_frozen {
                on_readiness(Some("local clock jump guard frozen".to_string()));
            } else if node.current_leader().is_some() {
                // 2. Ensure this node is registered in Raft membership table.
                let snap = node.read_state().await;
                let need_reg = snap.nodes.get(&cfg.node_id).is_none_or(|n| {
                    n.addr != cfg.advertise_addr
                        || n.rack != cfg.rack
                        || n.status != NodeStatus::Healthy
                });
                if !self_registered || need_reg {
                    if let Ok(ControlResponse::Ok) = node
                        .router()
                        .submit_control_command(ControlCommand::RegisterNode(NodeInfo {
                            id: cfg.node_id,
                            addr: cfg.advertise_addr.clone(),
                            rack: cfg.rack.clone(),
                            status: NodeStatus::Healthy,
                        }))
                        .await
                    {
                        self_registered = true;
                    }
                }

                // 3. Assign partitions once all configured peers (or >= RF healthy nodes) have registered.
                let snap = node.read_state().await;
                let healthy_count = snap
                    .nodes
                    .values()
                    .filter(|n| n.status == NodeStatus::Healthy)
                    .count();
                if snap.partitions.is_empty()
                    && node.is_leader()
                    && (healthy_count >= cfg.peers.len()
                        || healthy_count >= cfg.replication_factor)
                {
                    let _ = node
                        .router()
                        .submit_control_command(ControlCommand::AssignPartitions {
                            num_partitions: cfg.num_partitions,
                            replication_factor: cfg.replication_factor,
                        })
                        .await;
                }

                // 4. Renew active leases & acquire unled/expired partitions for which self is a replica.
                let snap = node.read_state().await;
                let mut failover_parts = Vec::new();
                for (&partition, assign) in &snap.partitions {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                    if !assign.replicas.contains(&cfg.node_id) {
                        continue;
                    }
                    if assign.leader == Some(cfg.node_id) {
                        if now_ms.saturating_add(renew_margin_ms) >= assign.lease_expires_ms
                            && now_ms < assign.lease_expires_ms
                        {
                            let _ = node
                                .router()
                                .submit_control_command(ControlCommand::RenewLease {
                                    partition,
                                    leader: cfg.node_id,
                                    epoch: assign.epoch,
                                    now_ms,
                                    lease_duration_ms: cfg.lease_ms,
                                })
                                .await;
                        } else if now_ms >= assign.lease_expires_ms {
                            failover_parts.push(partition);
                        }
                    } else if assign.leader.is_none() || now_ms >= assign.lease_expires_ms {
                        let rank = assign
                            .replicas
                            .iter()
                            .position(|&id| id == cfg.node_id)
                            .unwrap_or(0);
                        // Primary replica acquires immediately; secondary replicas wait briefly
                        // (unless lease is already well past expiry) to avoid election storms.
                        let expired_by = now_ms.saturating_sub(assign.lease_expires_ms);
                        let should_try = rank == 0
                            || assign.epoch > 0 && expired_by >= (rank as u64) * 150
                            || assign.leader.is_none() && expired_by >= (rank as u64) * 150;
                        if should_try {
                            if assign.epoch == 0 && assign.leader.is_none() {
                                if let Ok(ControlResponse::LeaseGranted(new_a)) = node
                                    .router()
                                    .submit_control_command(ControlCommand::AcquireLease {
                                        partition,
                                        candidate: cfg.node_id,
                                        now_ms,
                                        lease_duration_ms: cfg.lease_ms,
                                    })
                                    .await
                                {
                                    let _ = node
                                        .replica_store()
                                        .fence_epoch(partition, new_a.epoch);
                                }
                            } else {
                                failover_parts.push(partition);
                            }
                        }
                    }
                }
                if !failover_parts.is_empty() {
                    let mut set = tokio::task::JoinSet::new();
                    for p in failover_parts {
                        let n = Arc::clone(&node);
                        let lms = cfg.lease_ms;
                        set.spawn(async move {
                            let _ = n.router().failover_partition(p, now_ms, lms).await;
                        });
                    }
                    while set.join_next().await.is_some() {}
                }

                // 5. Periodic leader-driven anti-entropy catch-up repair.
                if last_repair.elapsed() >= repair_interval {
                    last_repair = Instant::now();
                    let _ = node.run_repair_cycle(now_ms).await;
                }

                // 6. Readiness check: Raft leader + all partitions assigned + active unexpired leaders.
                let snap = node.read_state().await;
                let all_led = snap.partitions.len() == cfg.num_partitions as usize
                    && snap.partitions.values().all(|p| {
                        p.leader.is_some() && now_ms < p.lease_expires_ms
                    });
                if all_led {
                    on_readiness(None);
                } else {
                    on_readiness(Some(format!(
                        "cluster waiting for partition leases ({}/{} partitions assigned)",
                        snap.partitions.len(),
                        cfg.num_partitions
                    )));
                }
            } else {
                on_readiness(Some("cluster waiting for Raft leader".to_string()));
            }

            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
                _ = sm_rx.changed() => {}
                _ = tokio::time::sleep(Duration::from_millis(tick_ms)) => {}
            }
        }
    });

    ClusterLoopsHandle {
        node_id,
        lease_ms,
        clock: clock_for_handle,
        shutdown_tx,
        join,
    }
}
