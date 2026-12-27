//! Cluster-wide S3 request routing, transparent binary-streaming leader forwarding, follower reads,
//! automatic leader failover with epoch fencing, and linearizable conditional
//! PUT/DELETE CAS (`CLUSTERING.md` Sections 4, 5, 6, 9; `ClusterReplication.tla`; #799 Step 4, #897).
//!
//! Never modifies stored volume or needle bytes (`FORMAT_VERSION` remains untouched).

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex as AsyncMutex;
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::partition_store::{
    empty_sha256_hex, SealedFileKind, MAX_SEALED_CHUNK_BYTES,
};
use crate::cluster::raft::{ControlRaft, FileStateMachine};
use crate::cluster::replication::{
    replicate_with_assignment_checked, AppendNeedleHeader, AppendNeedleWireResponse,
    FenceEpochRequest, FenceEpochResponse, InstallSealedCommitRequest, InstallSealedCommitResponse,
    ReplicaStatusRequest, ReplicaStatusWireRequest, ReplicaStore, ReplicationError, ReplicationOp,
    VolumeChunkRequest, CLUSTER_PROTOCOL_VERSION,
};
use crate::cluster::rpc::{
    send_append_needle_with_auth, send_client_write_with_auth, send_fence_epoch_with_auth,
    send_forward_request_with_auth, send_install_sealed_with_auth, send_read_index_with_auth,
    send_replica_status_v2_with_auth, send_replica_status_with_auth, send_volume_chunk_with_auth,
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

const INTERNAL_CLUSTER_OP_HEADER: &str = "x-awanfs-internal-cluster-op";
const INTERNAL_CLUSTER_META_HEADER: &str = "x-awanfs-internal-cluster-meta";

static FAILOVER_TRANSFER_SEQ: AtomicU64 = AtomicU64::new(100_000);

fn next_failover_transfer_id() -> u64 {
    FAILOVER_TRANSFER_SEQ.fetch_add(1, Ordering::Relaxed)
}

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

/// Cluster-routed S3 object operation (high-level cluster router API).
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

/// Typed internal peer-to-peer dispatch kind carried exclusively inside authenticated
/// `POST /cluster/router/forward` `ForwardMeta` (never parsed from external HTTP headers/URI, #897 Finding #1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum InternalForwardKind {
    /// Internal `CopyObject` source fetch after ingress has already authorized `s3:GetObject` on source.
    CopySourceFetch,
    /// Internal K-way `ListObjects` / `ListObjectsV2` scatter shard query for one partition.
    ListPartitionObjects { partition: PartitionId },
    /// Internal K-way `ListObjectVersions` scatter shard query for one partition.
    ListPartitionVersions { partition: PartitionId },
}

/// Binary-framed request metadata for `POST /cluster/router/forward` (§4.3 item 5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForwardMeta {
    pub protocol_version: u16,
    pub hop: u8,
    pub method: String,
    pub uri: String,
    pub headers: Vec<(String, String)>,
    pub content_length: Option<u64>,
    pub remote_addr: String,
    pub now_ms: u64,
    pub durability: Option<Durability>,
    /// Typed internal cluster-op marker (replaces spoofable header checks).
    #[serde(default)]
    pub is_internal_cluster_op: bool,
    /// Typed internal S3 scatter/copy-fetch dispatch kind (never derived from client headers/URI).
    #[serde(default)]
    pub internal_dispatch: Option<InternalForwardKind>,
    /// Whether the original client ingress connection used TLS (for SSE-C transport policy).
    #[serde(default)]
    pub ingress_tls: bool,
    /// Whether the original ingress node allowed SSE-C over plain HTTP (`--allow-ssec-over-http`).
    #[serde(default)]
    pub ingress_allow_ssec_over_http: bool,
}

/// Binary-framed response metadata for `POST /cluster/router/forward` (§4.3 item 5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForwardResponseMeta {
    pub protocol_version: u16,
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub content_length: Option<u64>,
}

/// Dependency-inverted S3 request handler invoked on a partition leader for forwarded S3 traffic
/// (implemented by `ClusterBridge` in `ops_handlers` so `cluster_control` never imports `ops/`).
pub trait ForwardedS3Handler: Send + Sync + 'static {
    fn handle(
        &self,
        meta: ForwardMeta,
        body: Bytes,
    ) -> Pin<Box<dyn Future<Output = (ForwardResponseMeta, Bytes)> + Send + '_>>;
}

/// High-level forward envelope for [`ClusterRequest`] (serialized over binary streaming
/// `/cluster/router/forward` with raw payload bytes outside JSON!).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardRequest {
    pub request: ClusterRequest,
    pub now_ms: u64,
    pub hop: u8,
}

#[derive(Debug, Serialize, Deserialize)]
enum InternalClusterMeta {
    Put {
        bucket: String,
        key: String,
        etag: String,
        durability: Durability,
    },
    ConditionalPut {
        bucket: String,
        key: String,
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

#[derive(Debug, Serialize, Deserialize)]
enum InternalClusterRespMeta {
    Ok(ClusterResponseMeta),
    Err(RouterError),
}

#[derive(Debug, Serialize, Deserialize)]
enum ClusterResponseMeta {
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

impl ForwardRequest {
    /// Split into JSON metadata (`ForwardMeta`) + raw payload `Bytes` (zero JSON payload encoding).
    pub fn to_stream_frame(&self) -> (ForwardMeta, Bytes) {
        let (method, bucket, key, durability, internal_meta, body) = match &self.request {
            ClusterRequest::Put {
                bucket,
                key,
                value,
                etag,
                durability,
            } => (
                "PUT",
                bucket.as_str(),
                key.as_str(),
                Some(*durability),
                InternalClusterMeta::Put {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    etag: etag.clone(),
                    durability: *durability,
                },
                Bytes::copy_from_slice(value),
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
                "PUT",
                bucket.as_str(),
                key.as_str(),
                Some(*durability),
                InternalClusterMeta::ConditionalPut {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    etag: etag.clone(),
                    if_none_match: *if_none_match,
                    if_match: if_match.clone(),
                    durability: *durability,
                },
                Bytes::copy_from_slice(value),
            ),
            ClusterRequest::Get {
                bucket,
                key,
                consistency,
            } => (
                "GET",
                bucket.as_str(),
                key.as_str(),
                None,
                InternalClusterMeta::Get {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    consistency: *consistency,
                },
                Bytes::new(),
            ),
            ClusterRequest::Head {
                bucket,
                key,
                consistency,
            } => (
                "HEAD",
                bucket.as_str(),
                key.as_str(),
                None,
                InternalClusterMeta::Head {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    consistency: *consistency,
                },
                Bytes::new(),
            ),
            ClusterRequest::Delete {
                bucket,
                key,
                durability,
            } => (
                "DELETE",
                bucket.as_str(),
                key.as_str(),
                Some(*durability),
                InternalClusterMeta::Delete {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    durability: *durability,
                },
                Bytes::new(),
            ),
            ClusterRequest::ConditionalDelete {
                bucket,
                key,
                if_match,
                durability,
            } => (
                "DELETE",
                bucket.as_str(),
                key.as_str(),
                Some(*durability),
                InternalClusterMeta::ConditionalDelete {
                    bucket: bucket.clone(),
                    key: key.clone(),
                    if_match: if_match.clone(),
                    durability: *durability,
                },
                Bytes::new(),
            ),
        };
        let encoded_meta = serde_json::to_string(&internal_meta).unwrap_or_default();
        let meta = ForwardMeta {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            hop: self.hop,
            method: method.to_string(),
            uri: format!("/{bucket}/{key}"),
            headers: vec![
                (INTERNAL_CLUSTER_OP_HEADER.to_string(), "1".to_string()),
                (INTERNAL_CLUSTER_META_HEADER.to_string(), encoded_meta),
            ],
            content_length: Some(body.len() as u64),
            remote_addr: "127.0.0.1:0".to_string(),
            now_ms: self.now_ms,
            durability,
            is_internal_cluster_op: true,
            internal_dispatch: None,
            ingress_tls: false,
            ingress_allow_ssec_over_http: false,
        };
        (meta, body)
    }

    pub fn from_stream_frame(meta: &ForwardMeta, body: Bytes) -> Result<Self, String> {
        let raw = meta
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(INTERNAL_CLUSTER_META_HEADER))
            .map(|(_, v)| v.as_str())
            .ok_or_else(|| "missing internal cluster meta header".to_string())?;
        let parsed: InternalClusterMeta =
            serde_json::from_str(raw).map_err(|e| format!("decode internal meta: {e}"))?;
        let request = match parsed {
            InternalClusterMeta::Put {
                bucket,
                key,
                etag,
                durability,
            } => ClusterRequest::Put {
                bucket,
                key,
                value: body.to_vec(),
                etag,
                durability,
            },
            InternalClusterMeta::ConditionalPut {
                bucket,
                key,
                etag,
                if_none_match,
                if_match,
                durability,
            } => ClusterRequest::ConditionalPut {
                bucket,
                key,
                value: body.to_vec(),
                etag,
                if_none_match,
                if_match,
                durability,
            },
            InternalClusterMeta::Get {
                bucket,
                key,
                consistency,
            } => ClusterRequest::Get {
                bucket,
                key,
                consistency,
            },
            InternalClusterMeta::Head {
                bucket,
                key,
                consistency,
            } => ClusterRequest::Head {
                bucket,
                key,
                consistency,
            },
            InternalClusterMeta::Delete {
                bucket,
                key,
                durability,
            } => ClusterRequest::Delete {
                bucket,
                key,
                durability,
            },
            InternalClusterMeta::ConditionalDelete {
                bucket,
                key,
                if_match,
                durability,
            } => ClusterRequest::ConditionalDelete {
                bucket,
                key,
                if_match,
                durability,
            },
        };
        Ok(Self {
            request,
            now_ms: meta.now_ms,
            hop: meta.hop,
        })
    }
}

impl ClusterResponse {
    pub fn to_forward_response(res: Result<Self, RouterError>) -> (ForwardResponseMeta, Bytes) {
        let (status, payload, resp_meta) = match res {
            Ok(Self::PutOk {
                partition,
                epoch,
                seq,
                etag,
                served_by,
                acked_replicas,
            }) => (
                200,
                Bytes::new(),
                InternalClusterRespMeta::Ok(ClusterResponseMeta::PutOk {
                    partition,
                    epoch,
                    seq,
                    etag,
                    served_by,
                    acked_replicas,
                }),
            ),
            Ok(Self::GetOk {
                partition,
                epoch,
                seq,
                value,
                etag,
                served_by,
                follower_read,
            }) => (
                200,
                Bytes::from(value),
                InternalClusterRespMeta::Ok(ClusterResponseMeta::GetOk {
                    partition,
                    epoch,
                    seq,
                    etag,
                    served_by,
                    follower_read,
                }),
            ),
            Ok(Self::HeadOk {
                partition,
                epoch,
                seq,
                content_length,
                etag,
                served_by,
                follower_read,
            }) => (
                200,
                Bytes::new(),
                InternalClusterRespMeta::Ok(ClusterResponseMeta::HeadOk {
                    partition,
                    epoch,
                    seq,
                    content_length,
                    etag,
                    served_by,
                    follower_read,
                }),
            ),
            Ok(Self::DeleteOk {
                partition,
                epoch,
                seq,
                served_by,
                acked_replicas,
            }) => (
                200,
                Bytes::new(),
                InternalClusterRespMeta::Ok(ClusterResponseMeta::DeleteOk {
                    partition,
                    epoch,
                    seq,
                    served_by,
                    acked_replicas,
                }),
            ),
            Ok(Self::NotFound {
                partition,
                served_by,
                follower_read,
            }) => (
                404,
                Bytes::new(),
                InternalClusterRespMeta::Ok(ClusterResponseMeta::NotFound {
                    partition,
                    served_by,
                    follower_read,
                }),
            ),
            Err(err) => (err.status_code(), Bytes::new(), InternalClusterRespMeta::Err(err)),
        };
        let encoded = serde_json::to_string(&resp_meta).unwrap_or_default();
        let meta = ForwardResponseMeta {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            status,
            headers: vec![(INTERNAL_CLUSTER_META_HEADER.to_string(), encoded)],
            content_length: Some(payload.len() as u64),
        };
        (meta, payload)
    }

    pub fn from_forward_response(
        meta: &ForwardResponseMeta,
        body: Bytes,
    ) -> Result<Result<Self, RouterError>, String> {
        let raw = meta
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(INTERNAL_CLUSTER_META_HEADER))
            .map(|(_, v)| v.as_str())
            .ok_or_else(|| "missing internal cluster response meta header".to_string())?;
        let parsed: InternalClusterRespMeta =
            serde_json::from_str(raw).map_err(|e| format!("decode internal resp meta: {e}"))?;
        match parsed {
            InternalClusterRespMeta::Err(err) => Ok(Err(err)),
            InternalClusterRespMeta::Ok(ClusterResponseMeta::PutOk {
                partition,
                epoch,
                seq,
                etag,
                served_by,
                acked_replicas,
            }) => Ok(Ok(Self::PutOk {
                partition,
                epoch,
                seq,
                etag,
                served_by,
                acked_replicas,
            })),
            InternalClusterRespMeta::Ok(ClusterResponseMeta::GetOk {
                partition,
                epoch,
                seq,
                etag,
                served_by,
                follower_read,
            }) => Ok(Ok(Self::GetOk {
                partition,
                epoch,
                seq,
                value: body.to_vec(),
                etag,
                served_by,
                follower_read,
            })),
            InternalClusterRespMeta::Ok(ClusterResponseMeta::HeadOk {
                partition,
                epoch,
                seq,
                content_length,
                etag,
                served_by,
                follower_read,
            }) => Ok(Ok(Self::HeadOk {
                partition,
                epoch,
                seq,
                content_length,
                etag,
                served_by,
                follower_read,
            })),
            InternalClusterRespMeta::Ok(ClusterResponseMeta::DeleteOk {
                partition,
                epoch,
                seq,
                served_by,
                acked_replicas,
            }) => Ok(Ok(Self::DeleteOk {
                partition,
                epoch,
                seq,
                served_by,
                acked_replicas,
            })),
            InternalClusterRespMeta::Ok(ClusterResponseMeta::NotFound {
                partition,
                served_by,
                follower_read,
            }) => Ok(Ok(Self::NotFound {
                partition,
                served_by,
                follower_read,
            })),
        }
    }
}

/// Wire request for `POST /cluster/router/read-index`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadIndexRequest {
    pub partition: PartitionId,
    pub now_ms: u64,
}

/// Wire response for `POST /cluster/router/read-index`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadIndexResponse {
    pub partition: PartitionId,
    pub epoch: Epoch,
    pub applied_seq: u64,
    pub leader: NodeId,
    #[serde(default)]
    pub state_digest: u64,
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
    s3_forward_handler: StdMutex<Option<Arc<dyn ForwardedS3Handler>>>,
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
            s3_forward_handler: StdMutex::new(None),
        }
    }

    pub fn with_rpc_auth(mut self, rpc_auth: ClusterRpcAuth) -> Self {
        self.rpc_auth = rpc_auth;
        self
    }

    pub fn rpc_auth(&self) -> &ClusterRpcAuth {
        &self.rpc_auth
    }

    pub fn state_machine(&self) -> &FileStateMachine {
        &self.sm
    }

    pub fn replica_store(&self) -> &Arc<ReplicaStore> {
        &self.replica_store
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

    /// Register the S3-layer callback invoked when a peer forwards an S3 HTTP request to this leader.
    pub fn set_s3_forward_handler(&self, handler: Arc<dyn ForwardedS3Handler>) {
        *self
            .s3_forward_handler
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(handler);
    }

    pub fn effective_now_ms(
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

    pub fn partition_write_lock(&self, partition: PartitionId) -> Arc<AsyncMutex<()>> {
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
                    let (local_epoch, local_seq, _, _, local_digest) =
                        self.replica_store.partition_watermark(partition);
                    let digest_ok = local_seq > read_idx.applied_seq
                        || read_idx.state_digest == 0
                        || local_digest == read_idx.state_digest;
                    if local_epoch >= read_idx.epoch
                        && local_seq >= read_idx.applied_seq
                        && digest_ok
                    {
                        return self.serve_read_from_local_store(partition, &req, true);
                    }
                }
            }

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

    /// Unified handler for `POST /cluster/router/forward` binary frames (§4.3 item 5).
    pub async fn handle_forwarded_stream(
        &self,
        meta: ForwardMeta,
        body: Bytes,
    ) -> (ForwardResponseMeta, Bytes) {
        if meta.is_internal_cluster_op {
            let res = match ForwardRequest::from_stream_frame(&meta, body) {
                Ok(fwd) => self.handle_forwarded(fwd).await,
                Err(e) => Err(RouterError::Internal(e)),
            };
            return ClusterResponse::to_forward_response(res);
        }

        if meta.hop > MAX_FORWARD_HOPS {
            return (
                ForwardResponseMeta {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    status: 503,
                    headers: vec![("content-type".to_string(), "text/plain".to_string())],
                    content_length: Some(25),
                },
                Bytes::from_static(b"exceeded max forward hops"),
            );
        }

        let handler = self
            .s3_forward_handler
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match handler {
            Some(h) => h.handle(meta, body).await,
            None => (
                ForwardResponseMeta {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    status: 503,
                    headers: vec![("content-type".to_string(), "text/plain".to_string())],
                    content_length: Some(28),
                },
                Bytes::from_static(b"s3 forward handler not ready"),
            ),
        }
    }

    /// Handle an incoming forwarded [`ForwardRequest`] from a peer node.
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
        let (_, applied_seq, _, _, state_digest) =
            self.replica_store.partition_watermark(req.partition);
        Ok(ReadIndexResponse {
            partition: req.partition,
            epoch: assignment.epoch,
            applied_seq,
            leader: self.node_id,
            state_digest,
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
        self.serve_read_from_local_store(assignment.partition, req, follower_read)
    }

    fn serve_read_from_local_store(
        &self,
        partition: PartitionId,
        req: &ClusterRequest,
        follower_read: bool,
    ) -> Result<ClusterResponse, RouterError> {
        let (bucket, key) = req.bucket_and_key();
        let full_key = scoped_key(bucket, key);
        let is_get = matches!(req, ClusterRequest::Get { .. });
        let found = self
            .replica_store
            .read_legacy_object(partition, &full_key, is_get)
            .map_err(|e| RouterError::Internal(e.to_string()))?;
        match found {
            Some((value, etag, content_length, epoch, seq)) => match req {
                ClusterRequest::Get { .. } => Ok(ClusterResponse::GetOk {
                    partition,
                    epoch,
                    seq,
                    value,
                    etag,
                    served_by: self.node_id,
                    follower_read,
                }),
                ClusterRequest::Head { .. } => Ok(ClusterResponse::HeadOk {
                    partition,
                    epoch,
                    seq,
                    content_length,
                    etag,
                    served_by: self.node_id,
                    follower_read,
                }),
                _ => Err(RouterError::Internal(
                    "serve_read_from_local_store called for non-read".to_string(),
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
    /// using an explicit [`PartitionAssignment`] with post-quorum `CheckLeaseOnCommit` (§6).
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

        let check_lease_on_commit = || -> Result<(), ReplicationError> {
            let eff = self
                .effective_now_ms(now_ms, assignment.partition, assignment.epoch)
                .map_err(|_| ReplicationError::LeaseExpired {
                    partition: assignment.partition,
                    epoch: assignment.epoch,
                    now_ms,
                    lease_expires_ms: assignment.lease_expires_ms,
                })?;
            let live_snap = self.sm.latest_snapshot();
            let mut active_expires = assignment.lease_expires_ms;
            if let Some(live) = live_snap.partitions.get(&assignment.partition) {
                if live.epoch > assignment.epoch
                    || (live.epoch == assignment.epoch && live.leader != Some(self.node_id))
                {
                    return Err(ReplicationError::LeaseExpired {
                        partition: assignment.partition,
                        epoch: assignment.epoch,
                        now_ms: eff,
                        lease_expires_ms: live.lease_expires_ms,
                    });
                }
                if live.epoch == assignment.epoch {
                    active_expires = live.lease_expires_ms;
                }
            }
            if eff >= active_expires {
                return Err(ReplicationError::LeaseExpired {
                    partition: assignment.partition,
                    epoch: assignment.epoch,
                    now_ms: eff,
                    lease_expires_ms: active_expires,
                });
            }
            Ok(())
        };

        let receipt = replicate_with_assignment_checked(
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
            check_lease_on_commit,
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

    /// Pull sealed `AWN3` volumes from `source_addr` into this node's local [`ReplicaStore`]
    /// and atomically cut over to `gen_<next>` via `commit_install_sealed`.
    async fn pull_sealed_into_local(
        &self,
        partition: PartitionId,
        source_addr: &str,
        target_epoch: Epoch,
    ) -> Result<(), RouterError> {
        let tid = next_failover_transfer_id();
        let status = send_replica_status_v2_with_auth(
            source_addr,
            &ReplicaStatusWireRequest {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                partition,
                since_seq: None,
                max_entries: 1,
                check_bucket_empty: None,
                seal_for_transfer: Some(tid),
            },
            &self.rpc_auth,
        )
        .await
        .map_err(|reason| RouterError::FailoverFailed { partition, reason })?;

        let rb_sha = status
            .rolled_back_sha256
            .unwrap_or_else(empty_sha256_hex);

        for desc in &status.sealed_volumes {
            for fk in [SealedFileKind::Dat, SealedFileKind::Idx] {
                let mut offset = 0u64;
                loop {
                    let (chdr, data) = send_volume_chunk_with_auth(
                        source_addr,
                        &VolumeChunkRequest {
                            protocol_version: CLUSTER_PROTOCOL_VERSION,
                            partition,
                            epoch: target_epoch,
                            transfer_id: tid,
                            volume_id: desc.volume_id,
                            file_kind: fk,
                            offset,
                            max_len: MAX_SEALED_CHUNK_BYTES as u32,
                        },
                        &self.rpc_auth,
                    )
                    .await
                    .map_err(|reason| RouterError::FailoverFailed { partition, reason })?;

                    self.replica_store
                        .stage_sealed_chunk(partition, tid, desc.volume_id, fk, offset, &data)
                        .map_err(|e| RouterError::FailoverFailed {
                            partition,
                            reason: e.to_string(),
                        })?;
                    offset = offset.saturating_add(data.len() as u64);
                    if chdr.eof || data.is_empty() {
                        break;
                    }
                }
            }
        }

        if rb_sha != empty_sha256_hex() {
            let mut offset = 0u64;
            loop {
                let (chdr, data) = send_volume_chunk_with_auth(
                    source_addr,
                    &VolumeChunkRequest {
                        protocol_version: CLUSTER_PROTOCOL_VERSION,
                        partition,
                        epoch: target_epoch,
                        transfer_id: tid,
                        volume_id: 0,
                        file_kind: SealedFileKind::RolledBack,
                        offset,
                        max_len: MAX_SEALED_CHUNK_BYTES as u32,
                    },
                    &self.rpc_auth,
                )
                .await
                .map_err(|reason| RouterError::FailoverFailed { partition, reason })?;

                self.replica_store
                    .stage_sealed_chunk(partition, tid, 0, SealedFileKind::RolledBack, offset, &data)
                    .map_err(|e| RouterError::FailoverFailed {
                        partition,
                        reason: e.to_string(),
                    })?;
                offset = offset.saturating_add(data.len() as u64);
                if chdr.eof || data.is_empty() {
                    break;
                }
            }
        }

        let commit = self.replica_store.commit_install_sealed(&InstallSealedCommitRequest {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            partition,
            epoch: target_epoch,
            transfer_id: tid,
            snapshot_seq: status.applied_seq,
            expected_state_digest: status.state_digest,
            volumes: status.sealed_volumes,
            rolled_back_sha256: rb_sha,
        });
        match commit {
            InstallSealedCommitResponse::Installed { .. } => Ok(()),
            InstallSealedCommitResponse::Rejected { code, reason, .. } => {
                Err(RouterError::FailoverFailed {
                    partition,
                    reason: format!("install-sealed rejected ({code}): {reason}"),
                })
            }
        }
    }

    /// Perform automatic partition leader failover on this replica:
    /// 1. Verify surviving replica quorum and pull sealed state from the most up-to-date peer if behind.
    /// 2. Acquire a new leader lease at `epoch + 1` via the `openraft` control plane.
    /// 3. Fence local store and reachable followers at `epoch + 1` (requiring a majority fence).
    /// 4. Reconcile any lagging followers via streaming `append-needle` tail or `install-sealed`.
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
        let (local_epoch, local_seq, _, _, _) = self.replica_store.partition_watermark(partition);

        // 1. Query surviving peers in parallel (bounded per-peer timeout prevents Windows
        // dead-port SYN retry stalls from delaying failover across partitions).
        let peer_probe_timeout = Duration::from_millis(1_500);
        let mut status_set = tokio::task::JoinSet::new();
        for &peer_id in &assignment.replicas {
            if peer_id == self.node_id {
                continue;
            }
            let Some(peer_addr) = snap.nodes.get(&peer_id).map(|n| n.addr.clone()) else {
                continue;
            };
            let rpc_auth = self.rpc_auth.clone();
            status_set.spawn(async move {
                let res = tokio::time::timeout(
                    peer_probe_timeout,
                    send_replica_status_with_auth(
                        &peer_addr,
                        &ReplicaStatusRequest {
                            partition,
                            since_seq: u64::MAX,
                        },
                        &rpc_auth,
                    ),
                )
                .await;
                match res {
                    Ok(Ok(status)) => Some((peer_id, peer_addr, status.applied_seq, status.max_seen_epoch)),
                    _ => None,
                }
            });
        }
        let mut reachable_peers: Vec<(NodeId, String, u64, Epoch)> = Vec::new();
        while let Some(res) = status_set.join_next().await {
            if let Ok(Some(item)) = res {
                reachable_peers.push(item);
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
        if let Some((_, best_addr, best_seq, best_epoch)) = reachable_peers
            .iter()
            .max_by_key(|(_, _, seq, ep)| (*ep, *seq))
        {
            let peer_is_ahead = *best_epoch > local_epoch
                || (*best_epoch == local_epoch && *best_seq > local_seq);
            if peer_is_ahead && *best_seq > local_seq {
                let pull_epoch = (*best_epoch).max(local_epoch).max(1);
                self.pull_sealed_into_local(partition, best_addr, pull_epoch)
                    .await?;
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

        // 3. Fence local store and reachable followers in parallel at `new_assignment.epoch`.
        self.replica_store
            .fence_epoch(partition, new_assignment.epoch)
            .map_err(map_replication_error)?;

        let fence_req = FenceEpochRequest {
            protocol_version: CLUSTER_PROTOCOL_VERSION,
            partition,
            epoch: new_assignment.epoch,
        };
        let mut fence_set = tokio::task::JoinSet::new();
        for (peer_id, peer_addr, pre_seq, _) in &reachable_peers {
            let pid = *peer_id;
            let paddr = peer_addr.clone();
            let pseq = *pre_seq;
            let req = fence_req.clone();
            let rpc_auth = self.rpc_auth.clone();
            fence_set.spawn(async move {
                let fenced = tokio::time::timeout(
                    peer_probe_timeout,
                    send_fence_epoch_with_auth(&paddr, &req, &rpc_auth),
                )
                .await;
                if let Ok(Ok(FenceEpochResponse::Fenced { .. })) = fenced {
                    let post_seq = tokio::time::timeout(
                        peer_probe_timeout,
                        send_replica_status_with_auth(
                            &paddr,
                            &ReplicaStatusRequest {
                                partition,
                                since_seq: u64::MAX,
                            },
                            &rpc_auth,
                        ),
                    )
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .map(|s| s.applied_seq)
                    .unwrap_or(pseq);
                    Some((pid, paddr, post_seq))
                } else {
                    None
                }
            });
        }
        let mut fenced_followers: Vec<(NodeId, String, u64)> = Vec::new();
        while let Some(res) = fence_set.join_next().await {
            if let Ok(Some(item)) = res {
                fenced_followers.push(item);
            }
        }
        let fenced_count = 1usize + fenced_followers.len();

        if fenced_count < quorum {
            return Err(RouterError::FailoverFailed {
                partition,
                reason: format!(
                    "failed to fence replica quorum at epoch {}: fenced {fenced_count}/{quorum}",
                    new_assignment.epoch
                ),
            });
        }

        // 3b. Post-fence quorum reconciliation: now that a majority is fenced at
        // `new_assignment.epoch`, no older leader can ever commit another write. If any
        // fenced peer committed writes between step 1 and fencing (applied_seq > local_seq),
        // pull its sealed AWN3 volumes before accepting writes at the new epoch.
        let (_, cur_local_seq, _, _, _) = self.replica_store.partition_watermark(partition);
        if let Some((_, best_addr, best_seq)) = fenced_followers.iter().max_by_key(|(_, _, s)| *s) {
            if *best_seq > cur_local_seq {
                self.pull_sealed_into_local(partition, best_addr, new_assignment.epoch)
                    .await?;
            }
        }

        // 4. Reconcile any lagging fenced follower via append-needle tail or install-sealed.
        let (_, leader_seq, _, _, _) = self.replica_store.partition_watermark(partition);
        for (_peer_id, peer_addr, peer_seq) in fenced_followers {
            if peer_seq < leader_seq {
                let tail_shipped = match self
                    .replica_store
                    .collect_tail_ops_for_shipping(partition, peer_seq)
                {
                    Ok(Some(ops)) => {
                        let mut ok = true;
                        for (seq, _orig_epoch, spec, payload) in ops {
                            if let Ok(hdr) = AppendNeedleHeader::from_spec(
                                partition,
                                new_assignment.epoch,
                                seq,
                                Durability::Group,
                                &spec,
                                payload.len() as u64,
                            ) {
                                match send_append_needle_with_auth(
                                    &peer_addr,
                                    &hdr,
                                    Bytes::from(spec.key.into_bytes()),
                                    Bytes::from(spec.attrs_raw),
                                    payload,
                                    &self.rpc_auth,
                                )
                                .await
                                {
                                    Ok(AppendNeedleWireResponse::Ack { .. }) => {}
                                    _ => {
                                        ok = false;
                                        break;
                                    }
                                }
                            } else {
                                ok = false;
                                break;
                            }
                        }
                        ok
                    }
                    _ => false,
                };

                if !tail_shipped {
                    let tid = next_failover_transfer_id();
                    if let Ok((snap_seq, snap_digest, volumes, rb_sha)) =
                        self.replica_store.prepare_sealed_manifest(partition, tid)
                    {
                        let _ = send_install_sealed_with_auth(
                            &peer_addr,
                            &InstallSealedCommitRequest {
                                protocol_version: CLUSTER_PROTOCOL_VERSION,
                                partition,
                                epoch: new_assignment.epoch,
                                transfer_id: tid,
                                snapshot_seq: snap_seq,
                                expected_state_digest: snap_digest,
                                volumes,
                                rolled_back_sha256: rb_sha,
                            },
                            &self.rpc_auth,
                        )
                        .await;
                        self.replica_store.release_transfer_pin(partition, tid);
                    }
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
