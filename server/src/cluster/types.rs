//! Control-plane data types for multi-node cluster membership, partition maps,
//! partition leader leases, and replicated bucket DDL (`CLUSTERING.md` Sections 4 & 9, #799 Step 2, #897).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Unique cluster node identifier (matches `openraft` NodeId).
pub type NodeId = u64;

/// Fixed partition identifier in `[0, num_partitions)`.
pub type PartitionId = u32;

/// Monotonically increasing fencing epoch for a partition leader.
pub type Epoch = u64;

pub const CLUSTER_SNAPSHOT_VERSION: u16 = 2;

fn default_snapshot_version() -> u16 {
    CLUSTER_SNAPSHOT_VERSION
}

fn default_next_bucket_id() -> u32 {
    1
}

/// Health status of a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Healthy,
    Degraded,
    Dead,
}

/// Control-plane descriptor for a cluster member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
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

/// Replicated cluster-wide bucket definition and subresource configs stored in Raft (#897).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicatedBucketRecord {
    pub bucket_id: u16,
    pub name: String,
    pub owner: String,
    pub namespace: String,
    pub created_ns: u64,
    /// Two-phase `DeleteBucket` barrier: while true, all new PUTs to this bucket fail with `409 InvalidBucketState`.
    #[serde(default)]
    pub deleting: bool,
    /// Versioning state (`""` = Unset, `"Enabled"`, `"Suspended"`).
    #[serde(default)]
    pub versioning: String,
    /// Bucket configuration documents keyed by `ConfigKind::as_str()` (`policy`, `acl`, `object-lock`, `durability`, ...).
    #[serde(default)]
    pub configs: BTreeMap<String, Vec<u8>>,
}

/// Commands replicated through the control-plane Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    /// Create a new bucket with a cluster-unique monotonic `u16` bucket ID (#897).
    /// When `object_lock_enabled` is true, atomically enables versioning and installs Object Lock.
    CreateBucket {
        name: String,
        owner: String,
        namespace: String,
        created_ns: u64,
        #[serde(default)]
        object_lock_enabled: bool,
    },
    /// Phase 1 of two-phase `DeleteBucket`: blocks new PUTs while verifying emptiness across all partitions (#897).
    BeginDeleteBucket { bucket_id: u16 },
    /// Abort Phase 1 `DeleteBucket` if any partition is found non-empty (#897).
    AbortDeleteBucket { bucket_id: u16 },
    /// Phase 2 of two-phase `DeleteBucket`: permanently removes the bucket after emptiness proof (#897).
    FinalizeDeleteBucket { bucket_id: u16 },
    /// Update bucket versioning (`Enabled` / `Suspended`) validated via `fsm::versioning_step` (#897).
    SetBucketVersioning { bucket_id: u16, status: String },
    /// Set a bucket configuration document (`policy`, `acl`, `object-lock`, `durability`, ...) (#897).
    SetBucketConfig {
        bucket_id: u16,
        kind: String,
        bytes: Vec<u8>,
    },
    /// Delete a bucket configuration document (#897).
    DeleteBucketConfig { bucket_id: u16, kind: String },
    /// Linearizable Raft catalog read-sync returning the committed cluster snapshot (#897).
    SyncCatalog,
}

/// Application-level refusal returned by the control-plane state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
pub enum ControlResponse {
    Ok,
    PartitionsAssigned { count: usize },
    LeaseGranted(PartitionAssignment),
    PartitionUpdated(PartitionAssignment),
    BucketCreated(ReplicatedBucketRecord),
    BucketUpdated(ReplicatedBucketRecord),
    Snapshot(Box<ClusterSnapshot>),
    Rejected(ControlError),
}

/// Serializable snapshot of the full control-plane state (v2 adds monotonic bucket catalog, #897).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSnapshot {
    #[serde(default = "default_snapshot_version")]
    pub snapshot_version: u16,
    pub nodes: BTreeMap<NodeId, NodeInfo>,
    pub partitions: BTreeMap<PartitionId, PartitionAssignment>,
    pub replication_factor: usize,
    #[serde(default = "default_next_bucket_id")]
    pub next_bucket_id: u32,
    #[serde(default)]
    pub buckets: BTreeMap<u16, ReplicatedBucketRecord>,
}

impl Default for ClusterSnapshot {
    fn default() -> Self {
        Self {
            snapshot_version: CLUSTER_SNAPSHOT_VERSION,
            nodes: BTreeMap::new(),
            partitions: BTreeMap::new(),
            replication_factor: 0,
            next_bucket_id: 1,
            buckets: BTreeMap::new(),
        }
    }
}
