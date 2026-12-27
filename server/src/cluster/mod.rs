//! Multi-node cluster control plane (`CLUSTERING.md` Sections 4 & 9, #799 Step 2, #897).
//!
//! Single-node mode (`--cluster` unset) never instantiates [`ControlPlaneNode`] and
//! creates no `<data-dir>/cluster/` directory.

pub mod gossip;
pub mod lease_loop;
pub mod partition_store;
pub mod raft;
pub mod repair;
pub mod replication;
pub mod rlog;
pub mod router;
pub mod rpc;
pub mod state;
pub mod types;

// Re-export legacy gossip types so existing callers (`server/tests/erasure_coding_test.rs`)
// continue to compile unchanged.
pub use gossip::{ClusterMembership, GossipNodeInfo, HeartbeatMessage};
pub use lease_loop::{
    spawn_cluster_loops, ClusterBootstrapConfig, ClusterLoopsHandle, ReadinessCallback,
};
pub use partition_store::{
    compute_entry_hash, compute_frame_digest, PartitionObjectInfo, PartitionStore,
    PartitionStoreConfig, ReplTailHeader, ReplicatedNeedleSpec, SealedFileKind,
    SealedVolumeDescriptor, StateDigestTracker,
};
pub use raft::{
    BucketProjectionSink, ControlPlaneConfig, ControlPlaneNode, ControlRaft, ControlTypeConfig,
};
pub use repair::{
    compute_rebalance_plan, spawn_repair_loop, PartitionConsistencyReport, PartitionMoveOutcome,
    PartitionMovePlan, PartitionRepairResult, RebalancePlan, RebalanceReport,
    ReplicaConsistencyEntry, RepairCoordinator, RepairCycleReport, RepairError, RepairFaults,
    RepairMetrics, RepairMetricsSnapshot,
};
pub use replication::{
    quorum_required_followers, AppendNeedleHeader, AppendNeedleWireResponse,
    DiagnosticStoredObject, FenceEpochRequest, FenceEpochResponse, InstallSealedCommitRequest,
    InstallSealedCommitResponse, NeedleReplicationReceipt, PartitionDiagnosticView,
    ReplicaStatusRequest, ReplicaStatusResponse, ReplicaStatusWireRequest, ReplicaStore,
    ReplicateRequest, ReplicateResponse, ReplicationError, ReplicationFaults, ReplicationFrame,
    ReplicationOp, ReplicationReceipt, VolumeChunkHeader, VolumeChunkRequest,
    CLUSTER_PROTOCOL_VERSION,
};
pub use rlog::{ReplMeta, ReplRecordKind, RlogConfig, RlogRecord, RlogStore, RolledBackSet};
pub use router::{
    partition_for_key, scoped_key, ClusterRequest, ClusterResponse, ClusterRouter, ForwardMeta,
    ForwardRequest, ForwardResponseMeta, ForwardedS3Handler, ReadConsistency, ReadIndexRequest,
    ReadIndexResponse, RouterError, RouterFaults,
};
pub use state::{assign_partitions, ClusterState};
pub use types::{
    ClusterSnapshot, ControlCommand, ControlError, ControlResponse, Epoch, NodeId, NodeInfo,
    NodeStatus, PartitionAssignment, PartitionId, ReplicatedBucketRecord, CLUSTER_SNAPSHOT_VERSION,
};
