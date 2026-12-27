//! Deterministic control-plane state machine: membership, rack-aware partition placement,
//! and epoch-fenced leader leases (`CLUSTERING.md` Section 4, `ClusterReplication.tla`, #799 Step 2).

use std::collections::{BTreeMap, HashSet};

use xxhash_rust::xxh3::xxh3_64;

use crate::bucket_config::ConfigKind;
use crate::cluster::types::{
    ClusterSnapshot, ControlCommand, ControlError, ControlResponse, NodeId, NodeInfo, NodeStatus,
    PartitionAssignment, PartitionId, ReplicatedBucketRecord, CLUSTER_SNAPSHOT_VERSION,
};
use crate::fsm::{partition_lease_step, versioning_step, PartitionLeaseEvent, PartitionLeaseState};
use crate::versions::Versioning;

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterState {
    pub nodes: BTreeMap<NodeId, NodeInfo>,
    pub partitions: BTreeMap<PartitionId, PartitionAssignment>,
    pub replication_factor: usize,
    pub next_bucket_id: u32,
    pub buckets: BTreeMap<u16, ReplicatedBucketRecord>,
}

impl Default for ClusterState {
    fn default() -> Self {
        Self {
            nodes: BTreeMap::new(),
            partitions: BTreeMap::new(),
            replication_factor: 0,
            next_bucket_id: 1,
            buckets: BTreeMap::new(),
        }
    }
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
            snapshot_version: CLUSTER_SNAPSHOT_VERSION,
            nodes: self.nodes.clone(),
            partitions: self.partitions.clone(),
            replication_factor: self.replication_factor,
            next_bucket_id: self.next_bucket_id.max(1),
            buckets: self.buckets.clone(),
        }
    }

    pub fn from_snapshot(snap: ClusterSnapshot) -> Self {
        let max_existing = snap.buckets.keys().copied().max().map_or(0, u32::from);
        Self {
            nodes: snap.nodes,
            partitions: snap.partitions,
            replication_factor: snap.replication_factor,
            next_bucket_id: snap.next_bucket_id.max(max_existing.saturating_add(1)).max(1),
            buckets: snap.buckets,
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
            ControlCommand::CreateBucket {
                name,
                owner,
                namespace,
                created_ns,
                object_lock_enabled,
            } => {
                if let Err(r) = crate::names::validate_bucket_name(&name) {
                    return ControlResponse::Rejected(ControlError {
                        code: r.code.to_string(),
                        message: r.why.to_string(),
                    });
                }
                if let Some(existing) = self
                    .buckets
                    .values()
                    .find(|b| b.namespace == namespace && b.name == name)
                {
                    let code = if existing.owner == owner {
                        "BucketAlreadyOwnedByYou"
                    } else {
                        "BucketAlreadyExists"
                    };
                    return ControlResponse::Rejected(ControlError {
                        code: code.to_string(),
                        message: format!("bucket {name:?} already exists"),
                    });
                }
                if self.next_bucket_id == 0 || self.next_bucket_id > u32::from(u16::MAX) {
                    return ControlResponse::Rejected(ControlError {
                        code: "TooManyBuckets".to_string(),
                        message: "cluster bucket ID space exhausted (max 65535)".to_string(),
                    });
                }
                let bucket_id = self.next_bucket_id as u16;
                self.next_bucket_id = self.next_bucket_id.saturating_add(1);
                let mut configs = BTreeMap::new();
                let versioning = if object_lock_enabled {
                    let lock_xml = crate::object_lock::lock_configuration_xml(
                        &crate::object_lock::LockConfiguration {
                            enabled: true,
                            default_retention: None,
                        },
                    );
                    configs.insert("object-lock".to_string(), lock_xml.into_bytes());
                    "Enabled".to_string()
                } else {
                    String::new()
                };
                let rec = ReplicatedBucketRecord {
                    bucket_id,
                    name,
                    owner,
                    namespace,
                    created_ns,
                    deleting: false,
                    versioning,
                    configs,
                };
                self.buckets.insert(bucket_id, rec.clone());
                ControlResponse::BucketCreated(rec)
            }
            ControlCommand::BeginDeleteBucket { bucket_id } => {
                let Some(rec) = self.buckets.get_mut(&bucket_id) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchBucket".to_string(),
                        message: format!("bucket_id {bucket_id} does not exist"),
                    });
                };
                rec.deleting = true;
                ControlResponse::BucketUpdated(rec.clone())
            }
            ControlCommand::AbortDeleteBucket { bucket_id } => {
                let Some(rec) = self.buckets.get_mut(&bucket_id) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchBucket".to_string(),
                        message: format!("bucket_id {bucket_id} does not exist"),
                    });
                };
                rec.deleting = false;
                ControlResponse::BucketUpdated(rec.clone())
            }
            ControlCommand::FinalizeDeleteBucket { bucket_id } => {
                let Some(rec) = self.buckets.get(&bucket_id) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchBucket".to_string(),
                        message: format!("bucket_id {bucket_id} does not exist"),
                    });
                };
                if !rec.deleting {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidBucketState".to_string(),
                        message: "FinalizeDeleteBucket requires BeginDeleteBucket first".to_string(),
                    });
                }
                self.buckets.remove(&bucket_id);
                ControlResponse::Ok
            }
            ControlCommand::SetBucketVersioning { bucket_id, status } => {
                let Some(rec) = self.buckets.get_mut(&bucket_id) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchBucket".to_string(),
                        message: format!("bucket_id {bucket_id} does not exist"),
                    });
                };
                let cur = Versioning::parse(&rec.versioning).unwrap_or(Versioning::Unset);
                let Some(req) = Versioning::parse(&status) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "MalformedXML".to_string(),
                        message: format!("invalid versioning status {status:?}"),
                    });
                };
                let object_lock = rec.configs.contains_key("object-lock");
                match versioning_step(cur, req, object_lock) {
                    Ok(next) => {
                        rec.versioning = next.as_str().to_string();
                        ControlResponse::BucketUpdated(rec.clone())
                    }
                    Err(refusal) => ControlResponse::Rejected(ControlError {
                        code: refusal.code.to_string(),
                        message: refusal.why.to_string(),
                    }),
                }
            }
            ControlCommand::SetBucketConfig {
                bucket_id,
                kind,
                bytes,
            } => {
                let Some(parsed_kind) = ConfigKind::parse(&kind) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidArgument".to_string(),
                        message: format!("unknown bucket config kind {kind:?}"),
                    });
                };
                let max_bytes = match parsed_kind {
                    ConfigKind::Policy => 20 * 1024,
                    _ => 64 * 1024,
                };
                if bytes.len() > max_bytes {
                    return ControlResponse::Rejected(ControlError {
                        code: "MalformedPolicy".to_string(),
                        message: format!("config {kind} exceeds max size {max_bytes}"),
                    });
                }
                let Some(rec) = self.buckets.get_mut(&bucket_id) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchBucket".to_string(),
                        message: format!("bucket_id {bucket_id} does not exist"),
                    });
                };
                if parsed_kind == ConfigKind::ObjectLock && rec.versioning != "Enabled" {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidBucketState".to_string(),
                        message: "Object Lock requires bucket versioning to be Enabled".to_string(),
                    });
                }
                rec.configs.insert(kind, bytes);
                ControlResponse::BucketUpdated(rec.clone())
            }
            ControlCommand::DeleteBucketConfig { bucket_id, kind } => {
                if ConfigKind::parse(&kind).is_none() {
                    return ControlResponse::Rejected(ControlError {
                        code: "InvalidArgument".to_string(),
                        message: format!("unknown bucket config kind {kind:?}"),
                    });
                }
                let Some(rec) = self.buckets.get_mut(&bucket_id) else {
                    return ControlResponse::Rejected(ControlError {
                        code: "NoSuchBucket".to_string(),
                        message: format!("bucket_id {bucket_id} does not exist"),
                    });
                };
                rec.configs.remove(&kind);
                ControlResponse::BucketUpdated(rec.clone())
            }
            ControlCommand::SyncCatalog => ControlResponse::Snapshot(Box::new(self.snapshot())),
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

    #[test]
    fn raft_bucket_ddl_monotonic_ids_two_phase_delete_and_exhaustion() {
        let mut cs = ClusterState::default();
        let b1 = match cs.apply(ControlCommand::CreateBucket {
            name: "alpha-bucket".into(),
            owner: "root".into(),
            namespace: String::new(),
            created_ns: 100,
            object_lock_enabled: false,
        }) {
            ControlResponse::BucketCreated(r) => r,
            other => panic!("expected BucketCreated, got {other:?}"),
        };
        assert_eq!(b1.bucket_id, 1);

        // FinalizeDeleteBucket without BeginDeleteBucket must be refused.
        let bad_fin = cs.apply(ControlCommand::FinalizeDeleteBucket { bucket_id: 1 });
        assert!(matches!(bad_fin, ControlResponse::Rejected(ref e) if e.code == "InvalidBucketState"));

        // Two-phase delete + recreate never reuses bucket_id 1.
        assert!(matches!(
            cs.apply(ControlCommand::BeginDeleteBucket { bucket_id: 1 }),
            ControlResponse::BucketUpdated(ref r) if r.deleting
        ));
        assert_eq!(
            cs.apply(ControlCommand::FinalizeDeleteBucket { bucket_id: 1 }),
            ControlResponse::Ok
        );
        let b2 = match cs.apply(ControlCommand::CreateBucket {
            name: "alpha-bucket".into(),
            owner: "root".into(),
            namespace: String::new(),
            created_ns: 200,
            object_lock_enabled: true,
        }) {
            ControlResponse::BucketCreated(r) => r,
            other => panic!("expected BucketCreated, got {other:?}"),
        };
        assert_eq!(b2.bucket_id, 2, "deleted bucket ID must never be reused");
        assert_eq!(b2.versioning, "Enabled", "atomic object_lock_enabled must enable versioning");
        assert!(b2.configs.contains_key("object-lock"), "atomic object_lock_enabled must install object-lock");

        // Object lock blocks suspending versioning via fsm::versioning_step.
        let suspend = cs.apply(ControlCommand::SetBucketVersioning {
            bucket_id: 2,
            status: "Suspended".into(),
        });
        assert!(matches!(suspend, ControlResponse::Rejected(ref e) if e.code == "InvalidBucketState"));

        // Exhaustion past u16::MAX returns TooManyBuckets.
        cs.next_bucket_id = u32::from(u16::MAX) + 1;
        let exhausted = cs.apply(ControlCommand::CreateBucket {
            name: "too-many".into(),
            owner: "root".into(),
            namespace: String::new(),
            created_ns: 300,
            object_lock_enabled: false,
        });
        assert!(matches!(exhausted, ControlResponse::Rejected(ref e) if e.code == "TooManyBuckets"));
    }
}
