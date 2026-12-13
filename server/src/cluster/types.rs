//! Control-plane data types for multi-node cluster membership, partition maps,
//! and partition leader leases (`CLUSTERING.md` Sections 4 & 9, #799 Step 2).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Unique cluster node identifier (matches `openraft` NodeId).
pub type NodeId = u64;

/// Fixed partition identifier in `[0, num_partitions)`.
pub type PartitionId = u32;

/// Monotonically increasing fencing epoch for a partition leader.
pub type Epoch = u64;

/// Health status of a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Healthy,
    Degraded,
    Dead,
}

/// Control-plane descriptor for a cluster member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: NodeId,
    /// Peer address (`host:port`) for internal cluster RPCs.
    pub addr: String,
    /// Failure domain (rack identifier in one site; `CLUSTERING.md` Decision 64).
    pub rack: String,
    pub status: NodeStatus,
}

/// Replicated ownership and leader lease state for one partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionAssignment {
    pub partition: PartitionId,
    /// Ordered replica set (target length = replication factor, e.g. 3 across distinct racks).
    pub replicas: Vec<NodeId>,
    /// Current partition leader, if any.
    pub leader: Option<NodeId>,
    /// Strictly monotonic fencing epoch for this partition.
    pub epoch: Epoch,
    /// Wall-clock timestamp (ms since Unix epoch) at which the current leader lease expires.
    pub lease_expires_ms: u64,
}

/// Commands replicated through the control-plane Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlCommand {
    /// Register or update a cluster node's metadata.
    RegisterNode(NodeInfo),
    /// Mark a node removed from the cluster membership table.
    RemoveNode { id: NodeId },
    /// Compute and install a deterministic rack-aware partition map over current healthy nodes.
    AssignPartitions {
        num_partitions: u32,
        replication_factor: usize,
    },
    /// Attempt to acquire leadership for `partition` with a new strictly higher epoch.
    AcquireLease {
        partition: PartitionId,
        candidate: NodeId,
        now_ms: u64,
        lease_duration_ms: u64,
    },
    /// Renew an active leader lease for `partition` at its current `epoch`.
    RenewLease {
        partition: PartitionId,
        leader: NodeId,
        epoch: Epoch,
        now_ms: u64,
        lease_duration_ms: u64,
    },
    /// Voluntarily release leadership for `partition` (preserving `epoch`).
    ReleaseLease {
        partition: PartitionId,
        leader: NodeId,
        epoch: Epoch,
    },
    /// Update the replica set for a single partition during safe two-phase rebalancing (#799 Step 5).
    UpdatePartitionReplicas {
        partition: PartitionId,
        replicas: Vec<NodeId>,
    },
    /// Gracefully hand over partition leadership from `from_leader` to `to_leader` at `epoch + 1` (#799 Step 5).
    TransferLease {
        partition: PartitionId,
        from_leader: NodeId,
        from_epoch: Epoch,
        to_leader: NodeId,
        now_ms: u64,
        lease_duration_ms: u64,
    },
}

/// Application-level refusal returned by the control-plane state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlError {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for ControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ControlError {}

/// Result of applying a [`ControlCommand`] to [`crate::cluster::state::ClusterState`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ControlResponse {
    Ok,
    PartitionsAssigned { count: usize },
    LeaseGranted(PartitionAssignment),
    PartitionUpdated(PartitionAssignment),
    Rejected(ControlError),
}

/// Serializable snapshot of the full control-plane state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub nodes: BTreeMap<NodeId, NodeInfo>,
    pub partitions: BTreeMap<PartitionId, PartitionAssignment>,
    pub replication_factor: usize,
}
