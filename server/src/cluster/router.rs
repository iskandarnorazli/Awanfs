//! Cluster-wide S3 request routing, transparent leader forwarding, follower reads,
//! automatic leader failover with epoch fencing, and linearizable conditional
//! PUT/DELETE CAS (`CLUSTERING.md` Sections 4, 5, 6, 9; `ClusterReplication.tla`; #799 Step 4).
//!
//! Never modifies stored volume or needle bytes (`FORMAT_VERSION` remains untouched).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::raft::{ControlRaft, FileStateMachine};
use crate::cluster::replication::{
    replicate_with_assignment_opts_with_auth, FenceEpochRequest, FenceEpochResponse,
    ReplicaStatusRequest, ReplicaStore, ReplicateRequest, ReplicateResponse, ReplicationError,
    ReplicationFrame, ReplicationOp,
};
use crate::cluster::rpc::{
    send_client_write_with_auth, send_fence_epoch_with_auth, send_forward_request_with_auth,
    send_read_index_with_auth, send_replica_status_with_auth, send_replicate_frame_with_auth,
    ClusterRpcAuth,
};
use crate::cluster::types::{
    ControlCommand, ControlResponse, Epoch, NodeId, PartitionAssignment, PartitionId,
};
use crate::volume::Durability;

const MAX_FORWARD_HOPS: u8 = 2;
const MAX_ROUTE_ATTEMPTS: usize = 6;
const ROUTE_RETRY_BACKOFF: Duration = Duration::from_millis(25);
const CONTROL_WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const STATE_CONVERGE_TIMEOUT: Duration = Duration::from_secs(3);

/// Deterministically map `(bucket, key)` to a partition in `[0, num_partitions)`.
pub fn partition_for_key(bucket: &str, key: &str, num_partitions: u32) -> PartitionId {
    if num_partitions == 0 {
        return 0;
    }
    let mut buf = Vec::with_capacity(bucket.len() + 1 + key.len());
    buf.extend_from_slice(bucket.as_bytes());
    buf.push(0u8);
    buf.extend_from_slice(key.as_bytes());
    (xxh3_64(&buf) % u64::from(num_partitions)) as PartitionId
}

/// Canonical per-partition object key namespace combining bucket and key.
pub fn scoped_key(bucket: &str, key: &str) -> String {
    format!("{bucket}/{key}")
}

/// Consistency level for cluster read operations (`CLUSTERING.md` Section 4.3).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReadConsistency {
    /// Always served by the current partition leader with a valid lease.
    #[default]
    Linearizable,
    /// Served locally by a follower replica if caught up to the leader's read-index;
    /// otherwise transparently forwarded to the partition leader.
    Follower,
}

/// Cluster-routed S3 object operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterRequest {
    Put {
        bucket: String,
        key: String,
        value: Vec<u8>,
        etag: String,
        durability: Durability,
    },
    ConditionalPut {
        bucket: String,
        key: String,
        value: Vec<u8>,
        etag: String,
        if_none_match: bool,
        if_match: Option<String>,
        durability: Durability,
    },
    Get {
        bucket: String,
        key: String,
        consistency: ReadConsistency,
    },
    Head {
        bucket: String,
        key: String,
        consistency: ReadConsistency,
    },
    Delete {
        bucket: String,
        key: String,
        durability: Durability,
    },
    ConditionalDelete {
        bucket: String,
        key: String,
        if_match: Option<String>,
        durability: Durability,
    },
}

impl ClusterRequest {
    pub fn bucket_and_key(&self) -> (&str, &str) {
        match self {
            Self::Put { bucket, key, .. }
            | Self::ConditionalPut { bucket, key, .. }
            | Self::Get { bucket, key, .. }
            | Self::Head { bucket, key, .. }
            | Self::Delete { bucket, key, .. }
            | Self::ConditionalDelete { bucket, key, .. } => (bucket.as_str(), key.as_str()),
        }
    }

    pub fn is_write(&self) -> bool {
        matches!(
            self,
            Self::Put { .. }
                | Self::ConditionalPut { .. }
                | Self::Delete { .. }
                | Self::ConditionalDelete { .. }
        )
    }

    fn read_consistency(&self) -> Option<ReadConsistency> {
        match self {
            Self::Get { consistency, .. } | Self::Head { consistency, .. } => Some(*consistency),
            _ => None,
        }
    }
}

/// Result of executing a [`ClusterRequest`] on the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterResponse {
    PutOk {
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        etag: String,
        served_by: NodeId,
        acked_replicas: Vec<NodeId>,
    },
    GetOk {
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        value: Vec<u8>,
        etag: String,
        served_by: NodeId,
        follower_read: bool,
    },
    HeadOk {
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        content_length: usize,
        etag: String,
        served_by: NodeId,
        follower_read: bool,
    },
    DeleteOk {
        partition: PartitionId,
        epoch: Epoch,
        seq: u64,
        served_by: NodeId,
        acked_replicas: Vec<NodeId>,
    },
    NotFound {
        partition: PartitionId,
        served_by: NodeId,
        follower_read: bool,
    },
}

/// Explicit routing, forwarding, failover, and CAS errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouterError {
    /// HTTP 412 Precondition Failed (`If-None-Match: *` or `If-Match` mismatch).
    PreconditionFailed { key: String, reason: String },
    /// Partition has no active leader.
    NoLeader {
        partition: PartitionId,
        reason: String,
    },
    /// Receiving node is not the current partition leader.
    NotLeader {
        partition: PartitionId,
        actual_leader: Option<NodeId>,
    },
    /// Leader lease expired before the operation could execute or commit.
    LeaseExpired {
        partition: PartitionId,
        epoch: Epoch,
    },
    /// Stale leader was fenced by followers at a higher epoch.
    StaleEpoch {
        partition: PartitionId,
        expected: Epoch,
        got: Epoch,
    },
    /// Durability quorum could not be satisfied.
    QuorumNotMet {
        partition: PartitionId,
        required_acks: usize,
        received_acks: usize,
        details: Vec<String>,
    },
    /// Forwarding or peer transport failed.
    ForwardFailed {
        partition: PartitionId,
        target: Option<NodeId>,
        reason: String,
    },
    /// Control plane has no partition map yet.
    ClusterNotReady(String),
    /// Partition failover could not acquire lease or fence quorum.
    FailoverFailed {
        partition: PartitionId,
        reason: String,
    },
    /// Internal storage or protocol error.
    Internal(String),
}

impl RouterError {
    /// Corresponding HTTP status code for S3 clients.
    pub fn status_code(&self) -> u16 {
        match self {
            Self::PreconditionFailed { .. } => 412,
            Self::NoLeader { .. }
            | Self::NotLeader { .. }
            | Self::LeaseExpired { .. }
            | Self::StaleEpoch { .. }
            | Self::QuorumNotMet { .. }
            | Self::ForwardFailed { .. }
            | Self::ClusterNotReady(_)
            | Self::FailoverFailed { .. } => 503,
            Self::Internal(_) => 500,
        }
    }
}

impl std::fmt::Display for RouterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PreconditionFailed { key, reason } => {
                write!(f, "precondition failed for {key}: {reason}")
            }
            Self::NoLeader { partition, reason } => {
                write!(f, "no leader for partition {partition}: {reason}")
            }
            Self::NotLeader {
                partition,
                actual_leader,
            } => write!(
                f,
                "not leader for partition {partition} (actual leader: {actual_leader:?})"
            ),
            Self::LeaseExpired { partition, epoch } => {
                write!(f, "lease expired for partition {partition} at epoch {epoch}")
            }
            Self::StaleEpoch {
                partition,
                expected,
                got,
            } => write!(
                f,
                "stale epoch for partition {partition}: expected >= {expected}, got {got}"
            ),
            Self::QuorumNotMet {
                partition,
                required_acks,
                received_acks,
                details,
            } => write!(
                f,
                "quorum not met for partition {partition}: required {required_acks}, received {received_acks} ({})",
                details.join("; ")
            ),
            Self::ForwardFailed {
                partition,
                target,
                reason,
            } => write!(
                f,
                "forward failed for partition {partition} (target {target:?}): {reason}"
            ),
            Self::ClusterNotReady(msg) => write!(f, "cluster not ready: {msg}"),
            Self::FailoverFailed { partition, reason } => {
                write!(f, "failover failed for partition {partition}: {reason}")
            }
            Self::Internal(msg) => write!(f, "internal router error: {msg}"),
        }
    }
}

impl std::error::Error for RouterError {}

/// Wire request for `POST /cluster/router/forward`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardRequest {
    pub request: ClusterRequest,
    pub now_ms: u64,
    pub hop: u8,
}

/// Wire request for `POST /cluster/router/read-index`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexRequest {
    pub partition: PartitionId,
    pub now_ms: u64,
}

/// Wire response for `POST /cluster/router/read-index`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadIndexResponse {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub applied_seq: u64,
    pub leader: NodeId,
}

/// Fault-injection switches used exclusively by negative-control tests to prove
/// that disabling lease checks, CAS preconditions, or write serialization breaks safety.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouterFaults {
    pub disable_lease_check: bool,
    pub disable_cas_check: bool,
    pub disable_write_serialization: bool,
}

/// Cluster request router, leader forwarder, failover coordinator, and linearizable CAS executor.
pub struct ClusterRouter {
    node_id: NodeId,
    raft: ControlRaft,
    sm: FileStateMachine,
    replica_store: Arc<ReplicaStore>,
    partition_locks: StdMutex<BTreeMap<PartitionId, Arc<AsyncMutex<()>>>>,
    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    faults: StdMutex<RouterFaults>,
    clock_guard: Option<(Arc<dyn crate::clock::Clock>, Arc<crate::clock::ClockGuard>)>,
    rpc_auth: ClusterRpcAuth,
}

impl ClusterRouter {
    pub fn new(
        node_id: NodeId,
        raft: ControlRaft,
        sm: FileStateMachine,
        replica_store: Arc<ReplicaStore>,
    ) -> Self {
        Self {
            node_id,
            raft,
            sm,
            replica_store,
            partition_locks: StdMutex::new(BTreeMap::new()),
            #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
            faults: StdMutex::new(RouterFaults::default()),
            clock_guard: None,
            rpc_auth: ClusterRpcAuth::Disabled,
        }
    }

    /// Attach explicit peer RPC authentication used for forwarding, read-index,
    /// replication, and failover RPCs.
    pub fn with_rpc_auth(mut self, rpc_auth: ClusterRpcAuth) -> Self {
        self.rpc_auth = rpc_auth;
        self
    }

    /// Configured peer RPC authentication policy for outbound cluster RPCs.
    pub fn rpc_auth(&self) -> &ClusterRpcAuth {
        &self.rpc_auth
    }

    /// Attach a local [`Clock`] and [`ClockGuard`] so lease checks never trust
    /// spoofed caller-supplied timestamps and fail closed on >15m forward clock jumps (#873).
    pub fn with_clock_guard(
        mut self,
        clock: Arc<dyn crate::clock::Clock>,
        guard: Arc<crate::clock::ClockGuard>,
    ) -> Self {
        self.clock_guard = Some((clock, guard));
        self
    }

    fn effective_now_ms(
        &self,
        caller_now_ms: u64,
        partition: PartitionId,
        epoch: Epoch,
    ) -> Result<u64, RouterError> {
        let Some((clock, guard)) = self.clock_guard.as_ref() else {
            return Ok(caller_now_ms);
        };
        let (local_ns, frozen) = guard.sample(clock.as_ref());
        if frozen {
            return Err(RouterError::LeaseExpired { partition, epoch });
        }
        let local_ms = local_ns / 1_000_000;
        // Take the max so a caller can never rewind time to spoof an expired lease.
        Ok(local_ms.max(caller_now_ms))
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
    pub fn set_faults(&self, faults: RouterFaults) {
        let mut guard = self.faults.lock().unwrap_or_else(|e| e.into_inner());
        *guard = faults;
    }

    pub fn faults(&self) -> RouterFaults {
        #[cfg(any(test, debug_assertions, feature = "fault-injection"))]
        {
            *self.faults.lock().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(any(test, debug_assertions, feature = "fault-injection")))]
        {
            RouterFaults::default()
        }
    }

    fn partition_write_lock(&self, partition: PartitionId) -> Arc<AsyncMutex<()>> {
        let mut guard = self
            .partition_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .entry(partition)
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }

    /// Execute a client [`ClusterRequest`] received on any node in the cluster.
    ///
    /// Routes deterministically to the key's partition leader (forwarding over internal
    /// HTTP/JSON RPC when this node is not the leader, with bounded re-lookup/retry on
    /// transient leadership changes). When `ReadConsistency::Follower` is requested on a
    /// caught-up follower replica, serves locally after verifying the leader's read-index.
    pub async fn handle_request(
        &self,
        req: ClusterRequest,
        now_ms: u64,
    ) -> Result<ClusterResponse, RouterError> {
        let (bucket, key) = req.bucket_and_key();
        let mut last_err = None;

        for attempt in 0..MAX_ROUTE_ATTEMPTS {
            let snap = self.sm.read_snapshot().await;
            let num_partitions = snap.partitions.len() as u32;
            if num_partitions == 0 {
                return Err(RouterError::ClusterNotReady(
                    "partition map is empty".to_string(),
                ));
            }
            let partition = partition_for_key(bucket, key, num_partitions);
            let Some(assignment) = snap.partitions.get(&partition) else {
                return Err(RouterError::ClusterNotReady(format!(
                    "partition {partition} missing from partition map"
                )));
            };

            let Some(leader_id) = assignment.leader else {
                last_err = Some(RouterError::NoLeader {
                    partition,
                    reason: "partition has no elected leader".to_string(),
                });
                if attempt + 1 < MAX_ROUTE_ATTEMPTS {
                    tokio::time::sleep(ROUTE_RETRY_BACKOFF).await;
                    continue;
                }
                break;
            };

            if leader_id == self.node_id {
                return if req.is_write() {
                    let peer_addrs: BTreeMap<NodeId, String> = snap
                        .nodes
                        .iter()
                        .map(|(&id, info)| (id, info.addr.clone()))
                        .collect();
                    self.execute_local_write_with_assignment(assignment, &peer_addrs, req, now_ms)
                        .await
                } else {
                    self.execute_local_read(assignment, &req, now_ms, false)
                };
            }

            let Some(leader_addr) = snap.nodes.get(&leader_id).map(|n| n.addr.clone()) else {
                return Err(RouterError::ForwardFailed {
                    partition,
                    target: Some(leader_id),
                    reason: format!("missing address for leader node {leader_id}"),
                });
            };

            // Optional follower read: check leader read-index and serve locally if caught up.
            if req.read_consistency() == Some(ReadConsistency::Follower)
                && assignment.replicas.contains(&self.node_id)
            {
                if let Ok(Ok(read_idx)) = send_read_index_with_auth(
                    &leader_addr,
                    &ReadIndexRequest { partition, now_ms },
                    &self.rpc_auth,
                )
                .await
                {
                    let local_state = self.replica_store.partition_state(partition);
                    if local_state.max_seen_epoch >= read_idx.epoch
                        && local_state.applied_seq >= read_idx.applied_seq
                    {
                        return self.serve_read_from_local_state(
                            partition,
                            &local_state,
                            &req,
                            true,
                        );
                    }
                }
            }

            // Forward to current partition leader.
            let fwd = ForwardRequest {
                request: req.clone(),
                now_ms,
                hop: 1,
            };
            match send_forward_request_with_auth(&leader_addr, &fwd, &self.rpc_auth).await {
                Ok(Ok(resp)) => return Ok(resp),
                Ok(Err(err @ RouterError::PreconditionFailed { .. })) => return Err(err),
                Ok(Err(err @ RouterError::LeaseExpired { .. })) => return Err(err),
                Ok(Err(err @ RouterError::QuorumNotMet { .. })) => return Err(err),
                Ok(Err(err @ RouterError::StaleEpoch { .. })) => return Err(err),
                Ok(Err(err @ RouterError::NotLeader { .. })) => {
                    last_err = Some(err);
                    if attempt + 1 < MAX_ROUTE_ATTEMPTS {
                        tokio::time::sleep(ROUTE_RETRY_BACKOFF).await;
                        continue;
                    }
                }
                Ok(Err(err)) => return Err(err),
                Err(transport_err) => {
                    last_err = Some(RouterError::ForwardFailed {
                        partition,
                        target: Some(leader_id),
                        reason: transport_err,
                    });
                    if attempt + 1 < MAX_ROUTE_ATTEMPTS {
                        tokio::time::sleep(ROUTE_RETRY_BACKOFF).await;
                        continue;
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| RouterError::Internal("routing exhausted".to_string())))
    }

    /// Handle an incoming forwarded request from a peer node (`POST /cluster/router/forward`).
    pub async fn handle_forwarded(
        &self,
        fwd: ForwardRequest,
    ) -> Result<ClusterResponse, RouterError> {
        let (bucket, key) = fwd.request.bucket_and_key();
        let snap = self.sm.read_snapshot().await;
        let num_partitions = snap.partitions.len() as u32;
        if num_partitions == 0 {
            return Err(RouterError::ClusterNotReady(
                "partition map is empty".to_string(),
            ));
        }
        let partition = partition_for_key(bucket, key, num_partitions);
        if fwd.hop > MAX_FORWARD_HOPS {
            return Err(RouterError::ForwardFailed {
                partition,
                target: Some(self.node_id),
                reason: format!("exceeded max forward hops ({MAX_FORWARD_HOPS})"),
            });
        }

        let Some(assignment) = snap.partitions.get(&partition) else {
            return Err(RouterError::ClusterNotReady(format!(
                "partition {partition} missing from partition map"
            )));
        };

        if assignment.leader != Some(self.node_id) {
            return Err(RouterError::NotLeader {
                partition,
                actual_leader: assignment.leader,
            });
        }

        let effective_now_ms = self.effective_now_ms(fwd.now_ms, partition, assignment.epoch)?;
        if fwd.request.is_write() {
            let peer_addrs: BTreeMap<NodeId, String> = snap
                .nodes
                .iter()
                .map(|(&id, info)| (id, info.addr.clone()))
                .collect();
            self.execute_local_write_with_assignment(
                assignment,
                &peer_addrs,
                fwd.request,
                effective_now_ms,
            )
            .await
        } else {
            self.execute_local_read(assignment, &fwd.request, effective_now_ms, false)
        }
    }

    /// Handle a follower read-index check (`POST /cluster/router/read-index`).
    pub async fn handle_read_index(
        &self,
        req: ReadIndexRequest,
    ) -> Result<ReadIndexResponse, RouterError> {
        let snap = self.sm.read_snapshot().await;
        let Some(assignment) = snap.partitions.get(&req.partition) else {
            return Err(RouterError::ClusterNotReady(format!(
                "partition {} missing from partition map",
                req.partition
            )));
        };
        if assignment.leader != Some(self.node_id) {
            return Err(RouterError::NotLeader {
                partition: req.partition,
                actual_leader: assignment.leader,
            });
        }
        let faults = self.faults();
        if !faults.disable_lease_check {
            let effective_now_ms =
                self.effective_now_ms(req.now_ms, req.partition, assignment.epoch)?;
            if effective_now_ms >= assignment.lease_expires_ms {
                return Err(RouterError::LeaseExpired {
                    partition: req.partition,
                    epoch: assignment.epoch,
                });
            }
        }
        let state = self.replica_store.partition_state(req.partition);
        Ok(ReadIndexResponse {
            partition: req.partition,
            epoch: assignment.epoch,
            applied_seq: state.applied_seq,
            leader: self.node_id,
        })
    }

    fn execute_local_read(
        &self,
        assignment: &PartitionAssignment,
        req: &ClusterRequest,
        now_ms: u64,
        follower_read: bool,
    ) -> Result<ClusterResponse, RouterError> {
        let faults = self.faults();
        if !follower_read
            && !faults.disable_lease_check
            && now_ms >= assignment.lease_expires_ms
        {
            return Err(RouterError::LeaseExpired {
                partition: assignment.partition,
                epoch: assignment.epoch,
            });
        }
        let state = self.replica_store.partition_state(assignment.partition);
        self.serve_read_from_local_state(assignment.partition, &state, req, follower_read)
    }

    fn serve_read_from_local_state(
        &self,
        partition: PartitionId,
        state: &crate::cluster::replication::PartitionReplicaState,
        req: &ClusterRequest,
        follower_read: bool,
    ) -> Result<ClusterResponse, RouterError> {
        let (bucket, key) = req.bucket_and_key();
        let full_key = scoped_key(bucket, key);
        match state.objects.get(&full_key) {
            Some(obj) => match req {
                ClusterRequest::Get { .. } => Ok(ClusterResponse::GetOk {
                    partition,
                    epoch: obj.epoch,
                    seq: obj.seq,
                    value: obj.value.clone(),
                    etag: obj.etag.clone(),
                    served_by: self.node_id,
                    follower_read,
                }),
                ClusterRequest::Head { .. } => Ok(ClusterResponse::HeadOk {
                    partition,
                    epoch: obj.epoch,
                    seq: obj.seq,
                    content_length: obj.value.len(),
                    etag: obj.etag.clone(),
                    served_by: self.node_id,
                    follower_read,
                }),
                _ => Err(RouterError::Internal(
                    "serve_read_from_local_state called for non-read".to_string(),
                )),
            },
            None => Ok(ClusterResponse::NotFound {
                partition,
                served_by: self.node_id,
                follower_read,
            }),
        }
    }

    /// Execute a leader write or conditional CAS under the per-partition serialization lock
    /// using an explicit [`PartitionAssignment`].
    ///
    /// Public so tests can also simulate a partitioned stale leader holding an older epoch's
    /// assignment and verify follower epoch fencing rejects the write.
    pub async fn execute_local_write_with_assignment(
        &self,
        assignment: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        req: ClusterRequest,
        now_ms: u64,
    ) -> Result<ClusterResponse, RouterError> {
        let faults = self.faults();
        let part_lock = self.partition_write_lock(assignment.partition);
        let _write_guard = if faults.disable_write_serialization {
            None
        } else {
            Some(part_lock.lock().await)
        };

        let (op, durability, is_delete, expected_etag) = match req {
            ClusterRequest::Put {
                bucket,
                key,
                value,
                etag,
                durability,
            } => (
                ReplicationOp::Put {
                    key: scoped_key(&bucket, &key),
                    value,
                    etag: etag.clone(),
                },
                durability,
                false,
                Some(etag),
            ),
            ClusterRequest::ConditionalPut {
                bucket,
                key,
                value,
                etag,
                if_none_match,
                if_match,
                durability,
            } => (
                ReplicationOp::ConditionalPut {
                    key: scoped_key(&bucket, &key),
                    value,
                    etag: etag.clone(),
                    if_none_match,
                    if_match,
                },
                durability,
                false,
                Some(etag),
            ),
            ClusterRequest::Delete {
                bucket,
                key,
                durability,
            } => (
                ReplicationOp::Delete {
                    key: scoped_key(&bucket, &key),
                },
                durability,
                true,
                None,
            ),
            ClusterRequest::ConditionalDelete {
                bucket,
                key,
                if_match,
                durability,
            } => (
                ReplicationOp::ConditionalDelete {
                    key: scoped_key(&bucket, &key),
                    if_match,
                },
                durability,
                true,
                None,
            ),
            ClusterRequest::Get { .. } | ClusterRequest::Head { .. } => {
                return Err(RouterError::Internal(
                    "execute_local_write_with_assignment called for read".to_string(),
                ));
            }
        };

        let receipt = replicate_with_assignment_opts_with_auth(
            self.node_id,
            &self.replica_store,
            assignment,
            peer_addrs,
            op,
            durability,
            now_ms,
            faults.disable_lease_check,
            faults.disable_cas_check,
            &self.rpc_auth,
        )
        .await
        .map_err(map_replication_error)?;

        if is_delete {
            Ok(ClusterResponse::DeleteOk {
                partition: receipt.frame.partition,
                epoch: receipt.frame.epoch,
                seq: receipt.frame.seq,
                served_by: self.node_id,
                acked_replicas: receipt.acked_replicas,
            })
        } else {
            Ok(ClusterResponse::PutOk {
                partition: receipt.frame.partition,
                epoch: receipt.frame.epoch,
                seq: receipt.frame.seq,
                etag: expected_etag.unwrap_or_default(),
                served_by: self.node_id,
                acked_replicas: receipt.acked_replicas,
            })
        }
    }

    /// Submit a [`ControlCommand`] to the Raft control plane, forwarding to the current Raft
    /// leader if this node is a follower and retrying briefly while an election completes.
    pub async fn submit_control_command(&self, cmd: ControlCommand) -> Result<ControlResponse, String> {
        let deadline = Instant::now() + CONTROL_WRITE_TIMEOUT;
        let mut last_err = String::from("no Raft leader elected");

        loop {
            let leader_id = self.raft.metrics().borrow().current_leader;
            if leader_id == Some(self.node_id) {
                match self.raft.client_write(cmd.clone()).await {
                    Ok(resp) => return Ok(resp.data),
                    Err(e) => last_err = e.to_string(),
                }
            } else if let Some(lid) = leader_id {
                let leader_addr = {
                    let metrics = self.raft.metrics().borrow().clone();
                    metrics
                        .membership_config
                        .membership()
                        .get_node(&lid)
                        .map(|n| n.addr.clone())
                };
                let addr = match leader_addr {
                    Some(a) => Some(a),
                    None => self
                        .sm
                        .read_snapshot()
                        .await
                        .nodes
                        .get(&lid)
                        .map(|n| n.addr.clone()),
                };
                if let Some(a) = addr {
                    match send_client_write_with_auth(&a, &cmd, &self.rpc_auth).await {
                        Ok(resp) => return Ok(resp),
                        Err(e) => last_err = e,
                    }
                } else {
                    last_err = format!("unknown address for Raft leader {lid}");
                }
            }

            if Instant::now() >= deadline {
                return Err(format!("control command failed after timeout: {last_err}"));
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    /// Perform automatic partition leader failover on this replica:
    /// 1. Verify surviving replica quorum and pull any committed tail from the most up-to-date peer.
    /// 2. Acquire a new leader lease at `epoch + 1` via the `openraft` control plane.
    /// 3. Fence local store and reachable followers at `epoch + 1` (requiring a majority fence).
    /// 4. Reconcile any lagging followers up to the new leader's `applied_seq` at `epoch + 1`.
    pub async fn failover_partition(
        &self,
        partition: PartitionId,
        now_ms: u64,
        lease_duration_ms: u64,
    ) -> Result<PartitionAssignment, RouterError> {
        let part_lock = self.partition_write_lock(partition);
        let _write_guard = part_lock.lock().await;

        let snap = self.sm.read_snapshot().await;
        let Some(assignment) = snap.partitions.get(&partition).cloned() else {
            return Err(RouterError::FailoverFailed {
                partition,
                reason: "partition does not exist".to_string(),
            });
        };
        if !assignment.replicas.contains(&self.node_id) {
            return Err(RouterError::FailoverFailed {
                partition,
                reason: format!("node {} is not a replica for partition {partition}", self.node_id),
            });
        }

        let quorum = assignment.replicas.len() / 2 + 1;
        let local_before = self.replica_store.partition_state(partition);

        // 1. Query surviving peers for their replica status and missing frames.
        let mut reachable_peers: Vec<(NodeId, String, u64, Epoch, Vec<ReplicationFrame>)> =
            Vec::new();
        for &peer_id in &assignment.replicas {
            if peer_id == self.node_id {
                continue;
            }
            let Some(peer_addr) = snap.nodes.get(&peer_id).map(|n| n.addr.clone()) else {
                continue;
            };
            if let Ok(status) = send_replica_status_with_auth(
                &peer_addr,
                &ReplicaStatusRequest {
                    partition,
                    since_seq: local_before.applied_seq,
                },
                &self.rpc_auth,
            )
            .await
            {
                reachable_peers.push((
                    peer_id,
                    peer_addr,
                    status.applied_seq,
                    status.max_seen_epoch,
                    status.frames,
                ));
            }
        }

        if 1 + reachable_peers.len() < quorum {
            return Err(RouterError::FailoverFailed {
                partition,
                reason: format!(
                    "insufficient reachable replicas for failover: {} < quorum {quorum}",
                    1 + reachable_peers.len()
                ),
            });
        }

        // Catch up local replica from the most up-to-date reachable peer before taking leadership.
        if let Some((_, _, best_seq, best_epoch, best_frames)) = reachable_peers
            .iter()
            .max_by_key(|(_, _, seq, ep, _)| (*ep, *seq))
        {
            let peer_is_ahead = *best_epoch > local_before.max_seen_epoch
                || (*best_epoch == local_before.max_seen_epoch
                    && *best_seq > local_before.applied_seq);
            if peer_is_ahead {
                for frame in best_frames {
                    let _ = self.replica_store.apply_frame(frame.clone(), Durability::Group);
                }
            }
        }

        // 2. Acquire new lease at epoch + 1 via Raft control plane.
        let resp = self
            .submit_control_command(ControlCommand::AcquireLease {
                partition,
                candidate: self.node_id,
                now_ms,
                lease_duration_ms,
            })
            .await
            .map_err(|reason| RouterError::FailoverFailed { partition, reason })?;

        let new_assignment = match resp {
            ControlResponse::LeaseGranted(a) => a,
            ControlResponse::Rejected(err) => {
                return Err(RouterError::FailoverFailed {
                    partition,
                    reason: err.to_string(),
                });
            }
            other => {
                return Err(RouterError::FailoverFailed {
                    partition,
                    reason: format!("unexpected control response: {other:?}"),
                });
            }
        };

        // Wait for local Raft state machine to apply the new epoch.
        let deadline = Instant::now() + STATE_CONVERGE_TIMEOUT;
        loop {
            let cur = self.sm.read_snapshot().await;
            if cur
                .partitions
                .get(&partition)
                .map(|p| p.epoch >= new_assignment.epoch && p.leader == Some(self.node_id))
                .unwrap_or(false)
            {
                break;
            }
            if Instant::now() >= deadline {
                return Err(RouterError::FailoverFailed {
                    partition,
                    reason: "timed out waiting for local state machine to apply new lease"
                        .to_string(),
                });
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 3. Fence local store and reachable followers at `new_assignment.epoch`.
        self.replica_store
            .fence_epoch(partition, new_assignment.epoch)
            .map_err(map_replication_error)?;

        let mut fenced_count = 1usize;
        let fence_req = FenceEpochRequest {
            partition,
            epoch: new_assignment.epoch,
        };
        let mut fenced_followers: Vec<(NodeId, String, u64)> = Vec::new();
        for (peer_id, peer_addr, peer_seq, _, _) in &reachable_peers {
            if let Ok(FenceEpochResponse::Fenced { .. }) =
                send_fence_epoch_with_auth(peer_addr, &fence_req, &self.rpc_auth).await
            {
                fenced_count += 1;
                fenced_followers.push((*peer_id, peer_addr.clone(), *peer_seq));
            }
        }

        if fenced_count < quorum {
            return Err(RouterError::FailoverFailed {
                partition,
                reason: format!(
                    "failed to fence replica quorum at epoch {}: fenced {fenced_count}/{quorum}",
                    new_assignment.epoch
                ),
            });
        }

        // 4. Reconcile any lagging fenced follower up to the leader's committed log.
        let leader_state = self.replica_store.partition_state(partition);
        for (_peer_id, peer_addr, peer_seq) in fenced_followers {
            if peer_seq < leader_state.applied_seq {
                for frame in leader_state.log.iter().filter(|f| f.seq > peer_seq) {
                    let mut restamped = frame.clone();
                    restamped.epoch = new_assignment.epoch;
                    let req = ReplicateRequest {
                        frame: restamped,
                        durability: Durability::Group,
                    };
                    let _ = send_replicate_frame_with_auth(&peer_addr, &req, &self.rpc_auth).await.map(|r| match r {
                        ReplicateResponse::Ack { .. } => Ok(()),
                        ReplicateResponse::Rejected(e) => Err(e),
                    });
                }
            }
        }

        Ok(new_assignment)
    }
}

fn map_replication_error(err: ReplicationError) -> RouterError {
    match err {
        ReplicationError::PreconditionFailed { key, reason } => {
            RouterError::PreconditionFailed { key, reason }
        }
        ReplicationError::NotLeader {
            partition,
            actual_leader,
            ..
        } => RouterError::NotLeader {
            partition,
            actual_leader,
        },
        ReplicationError::LeaseExpired {
            partition, epoch, ..
        } => RouterError::LeaseExpired { partition, epoch },
        ReplicationError::StaleEpoch {
            partition,
            expected,
            got,
        } => RouterError::StaleEpoch {
            partition,
            expected,
            got,
        },
        ReplicationError::QuorumNotMet {
            partition,
            required_acks,
            received_acks,
            details,
            ..
        } => RouterError::QuorumNotMet {
            partition,
            required_acks,
            received_acks,
            details,
        },
        other => RouterError::Internal(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn partition_for_key_is_deterministic_and_bounded() {
        let p1 = partition_for_key("my-bucket", "a/b/c", 64);
        let p2 = partition_for_key("my-bucket", "a/b/c", 64);
        assert_eq!(p1, p2);
        assert!(p1 < 64);
        assert_eq!(partition_for_key("my-bucket", "a/b/c", 0), 0);
    }
}
