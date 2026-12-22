//! Deterministic control-plane state machine: membership, rack-aware partition placement,
//! and epoch-fenced leader leases (`CLUSTERING.md` Section 4, `ClusterReplication.tla`, #799 Step 2).

use std::collections::{BTreeMap, HashSet};

use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::types::{
    ClusterSnapshot, ControlCommand, ControlError, ControlResponse, NodeId, NodeInfo, NodeStatus,
    PartitionAssignment, PartitionId,
};
use crate::fsm::{partition_lease_step, PartitionLeaseEvent, PartitionLeaseState};

/// Deterministic rendezvous score for `(partition, node_id)`.
fn placement_score(partition: PartitionId, node_id: NodeId) -> u64 {
    let mut buf = [0u8; 12];
    buf[..4].copy_from_slice(&partition.to_le_bytes());
    buf[4..12].copy_from_slice(&node_id.to_le_bytes());
    xxh3_64(&buf)
}

/// Deterministically assigns `num_partitions` partitions across `nodes` with
/// up to `replication_factor` replicas each.
///
/// Placement is order-independent (rendezvous hashing over `(partition, node.id)`)
/// and prefers distinct racks first (`CLUSTERING.md` Decision 64: "racks in one site first").
/// Only `NodeStatus::Healthy` nodes are eligible. If fewer than `replication_factor`
/// distinct racks are available, remaining replica slots fall back to the next highest-scoring
/// healthy nodes.
pub fn assign_partitions(
    nodes: &[NodeInfo],
    num_partitions: u32,
    replication_factor: usize,
) -> Vec<PartitionAssignment> {
    let healthy: Vec<&NodeInfo> = nodes
        .iter()
        .filter(|n| n.status == NodeStatus::Healthy)
        .collect();

    if healthy.is_empty() || replication_factor == 0 || num_partitions == 0 {
        return Vec::new();
    }

    let target_rf = replication_factor.min(healthy.len());
    let mut out = Vec::with_capacity(num_partitions as usize);

    for partition in 0..num_partitions {
        let mut ranked: Vec<(u64, NodeId, &str)> = healthy
            .iter()
            .map(|n| (placement_score(partition, n.id), n.id, n.rack.as_str()))
            .collect();
        // Highest score first; tie-break by NodeId ascending for total determinism.
        ranked.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

        let mut replicas = Vec::with_capacity(target_rf);
        let mut used_racks: HashSet<&str> = HashSet::with_capacity(target_rf);
        let mut used_nodes: HashSet<NodeId> = HashSet::with_capacity(target_rf);

        // Pass 1: maximize failure-domain (rack) diversity.
        for &(_, id, rack) in &ranked {
            if replicas.len() == target_rf {
                break;
            }
            if used_racks.insert(rack) {
                replicas.push(id);
                used_nodes.insert(id);
            }
        }

        // Pass 2: if fewer distinct racks than target_rf exist, fill remaining slots.
        if replicas.len() < target_rf {
            for &(_, id, _) in &ranked {
                if replicas.len() == target_rf {
                    break;
                }
                if used_nodes.insert(id) {
                    replicas.push(id);
                }
            }
        }

        out.push(PartitionAssignment {
            partition,
            replicas,
            leader: None,
            epoch: 0,
            lease_expires_ms: 0,
        });
    }

    out
}

/// Deterministic control-plane state machine applied identically on every Raft member.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterState {
    pub nodes: BTreeMap<NodeId, NodeInfo>,
    pub partitions: BTreeMap<PartitionId, PartitionAssignment>,
    pub replication_factor: usize,
}

fn is_valid_node_addr(addr: &str) -> bool {
    if addr.is_empty() || addr.len() > 255 || addr.contains("://") || addr.contains('/') || addr.bytes().any(|b| b.is_ascii_whitespace() || b.is_ascii_control()) {
        return false;
    }
    if addr.parse::<std::net::SocketAddr>().is_ok() {
        return true;
    }
    let Some((host, port_str)) = addr.rsplit_once(':') else {
        return false;
    };
    if host.is_empty() || port_str.parse::<u16>().is_err() {
        return false;
    }
    host.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
}

impl ClusterState {
    pub fn snapshot(&self) -> ClusterSnapshot {
        ClusterSnapshot {
            nodes: self.nodes.clone(),
            partitions: self.partitions.clone(),
            replication_factor: self.replication_factor,
        }
    }

    pub fn from_snapshot(snap: ClusterSnapshot) -> Self {
        Self {
            nodes: snap.nodes,
            partitions: snap.partitions,
            replication_factor: snap.replication_factor,
        }
    }

    /// Apply one committed [`ControlCommand`] deterministically.
    pub fn apply(&mut self, cmd: ControlCommand) -> ControlResponse {
        const MAX_CLUSTER_PARTITIONS: u32 = 16_384;
        const MAX_REPLICATION_FACTOR: usize = 16;
        match cmd {
            ControlCommand::RegisterNode(info) => {
                if !is_valid_node_addr(&info.addr) {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidArgument".to_string(),
                        message: "node addr must be a valid host:port address".to_string(),
                    });
                }
                self.nodes.insert(info.id, info);
                ControlResponse::Ok
            }
            ControlCommand::RemoveNode { id } => {
                self.nodes.remove(&id);
                ControlResponse::Ok
            }
            ControlCommand::AssignPartitions {
                num_partitions,
                replication_factor,
            } => {
                if num_partitions == 0 || replication_factor == 0 {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidArgument".to_string(),
                        message: "num_partitions and replication_factor must be > 0".to_string(),
                    });
                }
                if num_partitions > MAX_CLUSTER_PARTITIONS || replication_factor > MAX_REPLICATION_FACTOR {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidArgument".to_string(),
                        message: "num_partitions or replication_factor exceeds maximum allowed bound".to_string(),
                    });
                }
                let node_list: Vec<NodeInfo> = self.nodes.values().cloned().collect();
                let assignments = assign_partitions(&node_list, num_partitions, replication_factor);
                if assignments.is_empty() {
                    return ControlResponse::Rejected(ControlError {
                        code: "InsufficientNodes".to_string(),
                        message: "no healthy nodes registered for partition placement".to_string(),
                    });
                }
                self.replication_factor = replication_factor;
                let mut next_map = BTreeMap::new();
                for mut a in assignments {
                    // Preserve monotonic epoch and active leader lease if partition already existed
                    // and its current leader remains in the replica set.
                    if let Some(prev) = self.partitions.get(&a.partition) {
                        let cur = PartitionLeaseState {
                            leader: prev.leader,
                            epoch: prev.epoch,
                            lease_expires_ms: prev.lease_expires_ms,
                        };
                        let next_lease = if prev.leader.is_some_and(|l| !a.replicas.contains(&l)) {
                            match partition_lease_step(cur, PartitionLeaseEvent::DropLeader) {
                                Ok(next) => next,
                                Err(refusal) => {
                                    return ControlResponse::Rejected(ControlError {
                                        code: refusal.code.to_string(),
                                        message: refusal.why.to_string(),
                                    });
                                }
                            }
                        } else {
                            cur
                        };
                        a.epoch = next_lease.epoch;
                        a.leader = next_lease.leader;
                        a.lease_expires_ms = next_lease.lease_expires_ms;
                    }
                    next_map.insert(a.partition, a);
                }
                let count = next_map.len();
                self.partitions = next_map;
                ControlResponse::PartitionsAssigned { count }
            }
            ControlCommand::AcquireLease {
                partition,
                candidate,
                now_ms,
                lease_duration_ms,
            } => {
                let Some(entry) = self.partitions.get_mut(&partition) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchPartition".to_string(),
                        message: format!("partition {partition} does not exist"),
                    });
                };
                let is_replica = entry.replicas.contains(&candidate);
                let cur = PartitionLeaseState {
                    leader: entry.leader,
                    epoch: entry.epoch,
                    lease_expires_ms: entry.lease_expires_ms,
                };
                match partition_lease_step(
                    cur,
                    PartitionLeaseEvent::Acquire {
                        candidate,
                        is_replica,
                        now_ms,
                        lease_duration_ms,
                    },
                ) {
                    Ok(next) => {
                        entry.leader = next.leader;
                        entry.epoch = next.epoch;
                        entry.lease_expires_ms = next.lease_expires_ms;
                        ControlResponse::LeaseGranted(entry.clone())
                    }
                    Err(refusal) => ControlResponse::Rejected(ControlError {
                        code: refusal.code.to_string(),
                        message: refusal.why.to_string(),
                    }),
                }
            }
            ControlCommand::RenewLease {
                partition,
                leader,
                epoch,
                now_ms,
                lease_duration_ms,
            } => {
                let Some(entry) = self.partitions.get_mut(&partition) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchPartition".to_string(),
                        message: format!("partition {partition} does not exist"),
                    });
                };
                let cur = PartitionLeaseState {
                    leader: entry.leader,
                    epoch: entry.epoch,
                    lease_expires_ms: entry.lease_expires_ms,
                };
                match partition_lease_step(
                    cur,
                    PartitionLeaseEvent::Renew {
                        leader,
                        epoch,
                        now_ms,
                        lease_duration_ms,
                    },
                ) {
                    Ok(next) => {
                        entry.leader = next.leader;
                        entry.epoch = next.epoch;
                        entry.lease_expires_ms = next.lease_expires_ms;
                        ControlResponse::LeaseGranted(entry.clone())
                    }
                    Err(refusal) => ControlResponse::Rejected(ControlError {
                        code: refusal.code.to_string(),
                        message: refusal.why.to_string(),
                    }),
                }
            }
            ControlCommand::ReleaseLease {
                partition,
                leader,
                epoch,
            } => {
                let Some(entry) = self.partitions.get_mut(&partition) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchPartition".to_string(),
                        message: format!("partition {partition} does not exist"),
                    });
                };
                let cur = PartitionLeaseState {
                    leader: entry.leader,
                    epoch: entry.epoch,
                    lease_expires_ms: entry.lease_expires_ms,
                };
                match partition_lease_step(cur, PartitionLeaseEvent::Release { leader, epoch }) {
                    Ok(next) => {
                        entry.leader = next.leader;
                        entry.epoch = next.epoch;
                        entry.lease_expires_ms = next.lease_expires_ms;
                        ControlResponse::LeaseGranted(entry.clone())
                    }
                    Err(refusal) => ControlResponse::Rejected(ControlError {
                        code: refusal.code.to_string(),
                        message: refusal.why.to_string(),
                    }),
                }
            }
            ControlCommand::UpdatePartitionReplicas {
                partition,
                replicas,
            } => {
                if replicas.is_empty() {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidArgument".to_string(),
                        message: "replica set must not be empty".to_string(),
                    });
                }
                let mut seen = HashSet::with_capacity(replicas.len());
                for &id in &replicas {
                    if !seen.insert(id) {
                        return ControlResponse::Rejected(ControlError {
                            code: "InvalidArgument".to_string(),
                            message: format!("duplicate node {id} in replica set"),
                        });
                    }
                    if !self.nodes.contains_key(&id) {
                        return ControlResponse::Rejected(ControlError {
                            code: "UnknownNode".to_string(),
                            message: format!("node {id} is not registered in cluster"),
                        });
                    }
                }
                let Some(entry) = self.partitions.get_mut(&partition) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchPartition".to_string(),
                        message: format!("partition {partition} does not exist"),
                    });
                };
                entry.replicas = replicas;
                if entry.leader.is_some_and(|l| !entry.replicas.contains(&l)) {
                    let cur = PartitionLeaseState {
                        leader: entry.leader,
                        epoch: entry.epoch,
                        lease_expires_ms: entry.lease_expires_ms,
                    };
                    match partition_lease_step(cur, PartitionLeaseEvent::DropLeader) {
                        Ok(next) => {
                            entry.leader = next.leader;
                            entry.epoch = next.epoch;
                            entry.lease_expires_ms = next.lease_expires_ms;
                        }
                        Err(refusal) => {
                            return ControlResponse::Rejected(ControlError {
                                code: refusal.code.to_string(),
                                message: refusal.why.to_string(),
                            });
                        }
                    }
                }
                ControlResponse::PartitionUpdated(entry.clone())
            }
            ControlCommand::TransferLease {
                partition,
                from_leader,
                from_epoch,
                to_leader,
                now_ms,
                lease_duration_ms,
            } => {
                let Some(entry) = self.partitions.get_mut(&partition) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchPartition".to_string(),
                        message: format!("partition {partition} does not exist"),
                    });
                };
                let to_is_replica = entry.replicas.contains(&to_leader);
                let cur = PartitionLeaseState {
                    leader: entry.leader,
                    epoch: entry.epoch,
                    lease_expires_ms: entry.lease_expires_ms,
                };
                match partition_lease_step(
                    cur,
                    PartitionLeaseEvent::Transfer {
                        from_leader,
                        from_epoch,
                        to_leader,
                        to_is_replica,
                        now_ms,
                        lease_duration_ms,
                    },
                ) {
                    Ok(next) => {
                        entry.leader = next.leader;
                        entry.epoch = next.epoch;
                        entry.lease_expires_ms = next.lease_expires_ms;
                        ControlResponse::LeaseGranted(entry.clone())
                    }
                    Err(refusal) => ControlResponse::Rejected(ControlError {
                        code: refusal.code.to_string(),
                        message: refusal.why.to_string(),
                    }),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_nodes_3_racks() -> Vec<NodeInfo> {
        vec![
            NodeInfo { id: 1, addr: "127.0.0.1:9001".into(), rack: "rack-a".into(), status: NodeStatus::Healthy },
            NodeInfo { id: 2, addr: "127.0.0.1:9002".into(), rack: "rack-b".into(), status: NodeStatus::Healthy },
            NodeInfo { id: 3, addr: "127.0.0.1:9003".into(), rack: "rack-c".into(), status: NodeStatus::Healthy },
            NodeInfo { id: 4, addr: "127.0.0.1:9004".into(), rack: "rack-a".into(), status: NodeStatus::Healthy },
            NodeInfo { id: 5, addr: "127.0.0.1:9005".into(), rack: "rack-b".into(), status: NodeStatus::Healthy },
            NodeInfo { id: 6, addr: "127.0.0.1:9006".into(), rack: "rack-c".into(), status: NodeStatus::Healthy },
        ]
    }

    #[test]
    fn assign_partitions_is_deterministic_and_rack_diverse() {
        let nodes = sample_nodes_3_racks();
        let mut reversed = nodes.clone();
        reversed.reverse();

        let p1 = assign_partitions(&nodes, 128, 3);
        let p2 = assign_partitions(&reversed, 128, 3);
        assert_eq!(p1, p2, "placement must be independent of input node order");
        assert_eq!(p1.len(), 128);

        let rack_by_id: BTreeMap<NodeId, &str> =
            nodes.iter().map(|n| (n.id, n.rack.as_str())).collect();

        for a in &p1 {
            assert_eq!(a.replicas.len(), 3);
            let racks: HashSet<&str> = a.replicas.iter().map(|id| rack_by_id[id]).collect();
            assert_eq!(racks.len(), 3, "partition {} must span 3 distinct racks", a.partition);
        }
    }

    #[test]
    fn assign_partitions_skips_unhealthy_nodes() {
        let mut nodes = sample_nodes_3_racks();
        nodes[0].status = NodeStatus::Dead;
        nodes[1].status = NodeStatus::Degraded;
        let placed = assign_partitions(&nodes, 32, 3);
        for a in &placed {
            assert!(!a.replicas.contains(&1));
            assert!(!a.replicas.contains(&2));
            assert_eq!(a.replicas.len(), 3);
        }
    }
}
