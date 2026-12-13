//! Multi-node cluster control plane (`CLUSTERING.md` Sections 4 & 9, #799 Step 2).
//!
//! Single-node mode (`--cluster` unset) never instantiates [`ControlPlaneNode`] and
//! creates no `<data-dir>/cluster/` directory.

pub mod gossip;
pub mod raft;
pub mod repair;
pub mod replication;
pub mod router;
pub mod rpc;
pub mod state;
pub mod types;

// Re-export legacy gossip types so existing callers (`server/tests/erasure_coding_test.rs`)
// continue to compile unchanged.
pub use gossip::{ClusterMembership, GossipNodeInfo, HeartbeatMessage};
pub use raft::{ControlPlaneConfig, ControlPlaneNode, ControlRaft, ControlTypeConfig};
pub use repair::{
    compute_rebalance_plan, spawn_repair_loop, PartitionConsistencyReport, PartitionMoveOutcome,
    PartitionMovePlan, PartitionRepairResult, RebalancePlan, RebalanceReport,
    ReplicaConsistencyEntry, RepairCoordinator, RepairCycleReport, RepairError, RepairFaults,
    RepairMetrics, RepairMetricsSnapshot,
};
pub use replication::{
    quorum_required_followers, FenceEpochRequest, FenceEpochResponse,
    InstallReplicaSnapshotRequest, InstallReplicaSnapshotResponse, PartitionReplicaState,
    ReplicaStatusRequest, ReplicaStatusResponse, ReplicaStore, ReplicateRequest, ReplicateResponse,
    ReplicationError, ReplicationFaults, ReplicationFrame, ReplicationOp, ReplicationReceipt,
    StoredObject,
};
pub use router::{
    partition_for_key, scoped_key, ClusterRequest, ClusterResponse, ClusterRouter, ForwardRequest,
    ReadConsistency, ReadIndexRequest, ReadIndexResponse, RouterError, RouterFaults,
};
pub use state::{assign_partitions, ClusterState};
pub use types::{
    ClusterSnapshot, ControlCommand, ControlError, ControlResponse, Epoch, NodeId, NodeInfo,
    NodeStatus, PartitionAssignment, PartitionId,
};
