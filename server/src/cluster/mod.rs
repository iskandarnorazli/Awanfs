//! Multi-node cluster control plane (`CLUSTERING.md` Sections 4 & 9, #799 Step 2).
//!
//! Single-node mode (`--cluster` unset) never instantiates [`ControlPlaneNode`] and
//! creates no `<data-dir>/cluster/` directory.

pub mod gossip;
pub mod raft;
pub mod replication;
pub mod rpc;
pub mod state;
pub mod types;

// Re-export legacy gossip types so existing callers (`server/tests/erasure_coding_test.rs`)
// continue to compile unchanged.
pub use gossip::{ClusterMembership, GossipNodeInfo, HeartbeatMessage};
pub use raft::{ControlPlaneConfig, ControlPlaneNode, ControlRaft, ControlTypeConfig};
pub use replication::{
    quorum_required_followers, FenceEpochRequest, FenceEpochResponse, PartitionReplicaState,
    ReplicaStore, ReplicateRequest, ReplicateResponse, ReplicationError, ReplicationFaults,
    ReplicationFrame, ReplicationOp, ReplicationReceipt, StoredObject,
};
pub use state::{assign_partitions, ClusterState};
pub use types::{
    ClusterSnapshot, ControlCommand, ControlError, ControlResponse, Epoch, NodeId, NodeInfo,
    NodeStatus, PartitionAssignment, PartitionId,
};
