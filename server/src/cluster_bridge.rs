//! Live S3-to-Cluster wiring bridge (`#897`, `Owner Decision Option A`).
//!
//! Lives in `binary_entrypoints` (`layers.json`) so `http_s3_router` (`s3_api.rs`) and
//! `ops_handlers` (`ops/**`) never import `cluster_control` or `openraft`.
//!
//! Responsibilities:
//! 1. Implements [`BucketProjectionSink`] to keep `S3ServiceState` (`BucketConfigStore` +
//!    `AwanStorageEngine` bucket catalog) projected lock-step from Raft `ClusterSnapshot`.
//! 2. Implements [`ClusterS3Dispatcher`] to intercept validated S3 HTTP/HTTPS requests on any node,
//!    routing bucket DDL through Raft, bucket listings via K-way scatter-gather, and object ops
//!    to the partition leader over `AWN3` volumes + binary `AWNA` `append-needle` quorum replication.
//! 3. Implements [`ForwardedS3Handler`] to receive binary-framed `/cluster/router/forward` S3
//!    requests on the partition leader, re-verifying SigV4 + IAM + Policy + ACL + PAB via the
//!    exact same `ops` pipeline before executing locally.

#![allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::io::{Read as _, Write as _};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use http_body_util::BodyExt;
use hyper::header::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_ENCODING, CONTENT_LANGUAGE, CONTENT_LENGTH,
    CONTENT_RANGE, CONTENT_TYPE, ETAG, EXPIRES, HOST, LAST_MODIFIED, LOCATION, RANGE,
};
use hyper::{HeaderMap, Method, Request, Response, StatusCode, Uri};
use md5::{Digest as _, Md5};
use serde::{Deserialize, Serialize};

use crate::attrs::{
    encode_tags, Attrs, TAG_ACL, TAG_CACHE_CONTROL, TAG_CONTENT_DISPOSITION, TAG_CONTENT_ENCODING,
    TAG_CONTENT_LANGUAGE, TAG_CONTENT_TYPE, TAG_EXPIRES, TAG_PART_SIZES, TAG_SSE,
    TAG_STORAGE_CLASS, TAG_TAGGING,
};
use crate::bucket_config::{ClusterBucketProjection, ConfigKind};
use crate::clock::{Clock, ClockGuard};
use crate::cluster::partition_store::{
    format_etag, PartitionObjectInfo, ReplicatedNeedleSpec,
};
use crate::cluster::raft::{BucketProjectionSink, ControlPlaneNode};
use crate::cluster::replication::{
    replicate_needle_with_quorum, AppendNeedleHeader, AppendNeedleWireResponse,
    ReplicaStatusWireRequest, ReplicationError, CLUSTER_PROTOCOL_VERSION,
};
use crate::cluster::rlog::ReplRecordKind;
use crate::cluster::router::{
    partition_for_key, ForwardMeta, ForwardResponseMeta, ForwardedS3Handler, InternalForwardKind,
};
use crate::cluster::rpc::{
    send_append_needle_channel_with_auth, send_forward_stream_with_auth,
    send_read_index_with_auth, send_replica_status_v2_with_auth,
};
use crate::cluster::types::{
    ClusterSnapshot, ControlCommand, ControlResponse, NodeId, PartitionAssignment, PartitionId,
};
use crate::fsm::{lock_step_with_clock, LockEvent};
use crate::meta_index::{
    FLAG_ACTIVE, FLAG_ATTRS, FLAG_ATTR_UPDATE, FLAG_MULTIPART, FLAG_NULL_ID, FLAG_TOMBSTONE,
    FLAG_VERSIONED, FLAG_VERSION_DELETE,
};
use crate::ops::{Operation, Validated};
use crate::s3_api::{
    empty_body, full_body, parse_range_header, percent_decode, ClusterS3Dispatcher, RemoteAddr,
    ResponseBody, S3ServiceState,
};
use crate::sse::{
    authorize_read_sse_with_context, decrypt_full, decrypt_full_awe2, encrypt_full_awe2,
    parse_copy_source_sse_c, parse_read_sse_headers, parse_write_sse_request,
    resolve_write_sse_v3, Awe2EncryptWriter, BucketEncryptionConfig, SseAttr, SseFormat,
    SseHeaderError, SseObjectContext, WriteSseRequest,
};
use crate::versions::{id_string, iso8601, parse_id, Versioning};
use crate::volume::Durability;
use crate::xml::{s3_error_xml, xml_escape};

const MAX_FORWARD_ATTEMPTS: usize = 5;
const FORWARD_RETRY_DELAY: Duration = Duration::from_millis(60);
const PRECOMMIT_NOT_LEADER_HEADER: &str = "x-awanfs-precommit-not-leader";

static CLUSTER_UPLOAD_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone)]
struct ClusterUploadMeta {
    upload_id: String,
    #[allow(dead_code)]
    bucket_id: u16,
    bucket: String,
    key: String,
    #[allow(dead_code)]
    partition: PartitionId,
    staging_dir: PathBuf,
    content_type: Option<String>,
    user_meta: Vec<(String, String)>,
    tagging_header: Option<String>,
    write_sse: WriteSseRequest,
    retention: Option<crate::object_lock::Retention>,
    legal_hold: Option<bool>,
    created_ns: u64,
    /// `part_number -> (etag_hex, size_bytes, md5_raw)`
    parts: BTreeMap<u32, (String, u64, [u8; 16])>,
}

#[derive(Debug, Serialize, Deserialize)]
struct PartitionListEntry {
    key: String,
    size: u64,
    etag: String,
    last_modified_ns: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct PartitionVersionListEntry {
    key: String,
    version_id: String,
    is_latest: bool,
    is_delete_marker: bool,
    size: u64,
    etag: String,
    last_modified_ns: u64,
}

/// Live S3-to-Cluster bridge connecting `S3ServiceState` with `ControlPlaneNode` + `ReplicaStore`.
pub struct ClusterS3Bridge {
    state: Arc<S3ServiceState>,
    node: Arc<ControlPlaneNode>,
    clock: Arc<dyn Clock>,
    clock_guard: Arc<ClockGuard>,
    readiness_err: Arc<parking_lot::RwLock<Option<String>>>,
    uploads: Arc<parking_lot::RwLock<BTreeMap<String, ClusterUploadMeta>>>,
}

impl ClusterS3Bridge {
    pub fn new(
        state: Arc<S3ServiceState>,
        node: Arc<ControlPlaneNode>,
        clock: Arc<dyn Clock>,
        clock_guard: Arc<ClockGuard>,
    ) -> Arc<Self> {
        Arc::new(Self {
            state,
            node,
            clock,
            clock_guard,
            readiness_err: Arc::new(parking_lot::RwLock::new(Some(
                "cluster initializing".to_string(),
            ))),
            uploads: Arc::new(parking_lot::RwLock::new(BTreeMap::new())),
        })
    }

    pub fn set_readiness_error(&self, err: Option<String>) {
        *self.readiness_err.write() = err;
    }

    fn now_ns_and_ms(&self) -> Result<(u64, u64), Response<ResponseBody>> {
        let (ns, frozen) = self.clock_guard.sample(self.clock.as_ref());
        if frozen {
            return Err(s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "Local clock jump guard is frozen; partition writes are paused.",
                "/",
            ));
        }
        Ok((ns, ns / 1_000_000))
    }

    fn durability_for_bucket(&self, bucket_id: u32) -> Durability {
        self.state.bucket_durability(bucket_id)
    }

    /// Read an incoming HTTP body enforcing `limit`, `body_idle_timeout_ms`, and `BodyBudget`
    /// admission control (Finding #4: prevents unbounded RAM buffering and stalled-body DoS).
    async fn read_body_incoming(
        &self,
        mut body: hyper::body::Incoming,
        limit: usize,
        declared_len: Option<usize>,
        resource: &str,
    ) -> Result<Bytes, Response<ResponseBody>> {
        if let Some(cl) = declared_len {
            if cl > limit {
                return Err(s3_err(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "EntityTooLarge",
                    "Request body exceeds maximum allowed size.",
                    resource,
                ));
            }
        }
        let idle_ms = self.state.body_idle_timeout_ms.load(Ordering::Relaxed);
        let idle_timeout = Duration::from_millis(idle_ms.max(1_000));
        let mut guards = Vec::new();
        let mut out = BytesMut::new();
        loop {
            let next_frame = match tokio::time::timeout(idle_timeout, body.frame()).await {
                Ok(f) => f,
                Err(_) => {
                    return Err(s3_err(
                        StatusCode::REQUEST_TIMEOUT,
                        "RequestTimeout",
                        "Your socket connection to the server was not read from or written to within the timeout period.",
                        resource,
                    ));
                }
            };
            match next_frame {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        if data.is_empty() {
                            continue;
                        }
                        if out.len().saturating_add(data.len()) > limit {
                            return Err(s3_err(
                                StatusCode::PAYLOAD_TOO_LARGE,
                                "EntityTooLarge",
                                "Request body exceeds maximum allowed size.",
                                resource,
                            ));
                        }
                        let Some(g) = self.state.body_budget.try_acquire(data.len() as u64) else {
                            return Err(s3_err(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "SlowDown",
                                "Server memory budget for in-flight request bodies is temporarily exhausted.",
                                resource,
                            ));
                        };
                        guards.push(g);
                        out.extend_from_slice(&data);
                    }
                }
                Some(Err(_)) => {
                    return Err(s3_err(
                        StatusCode::BAD_REQUEST,
                        "IncompleteBody",
                        "Request body stream aborted before completion.",
                        resource,
                    ));
                }
                None => break,
            }
        }
        drop(guards);
        Ok(out.freeze())
    }

    /// Central signed-body verification + aws-chunked decoding (Finding #2: signed-vs-consumed parity).
    ///
    /// Enforces `x-amz-content-sha256` against the received body bytes on EVERY signed request
    /// (including `PutObject`, `UploadPart`, `PutBucketPolicy`, `DeleteObjects`, `PutObjectRetention`,
    /// `PutObjectLegalHold`, `PutObjectAcl`, `PutObjectTagging`, etc.) and wires `ChunkVerifier`
    /// into streaming aws-chunked payloads on both `PutObject` and `UploadPart`.
    fn verify_signed_body_and_decode(
        &self,
        headers: &HeaderMap,
        raw_body: &Bytes,
        path: &str,
    ) -> Result<Bytes, Response<ResponseBody>> {
        if crate::auth::is_aws_chunked(headers) {
            let iam = self.state.iam.read().as_ref().map(|r| r.current());
            let mut verifier =
                crate::auth::ChunkVerifier::for_request_with(&self.state.auth, iam.as_deref(), headers);
            if crate::auth::requires_chunk_verifier(headers) && verifier.is_none() {
                return Err(s3_err(
                    StatusCode::BAD_REQUEST,
                    "AuthorizationHeaderMalformed",
                    "Signed streaming payload requires SigV4 Authorization header.",
                    path,
                ));
            }
            let decoded = match verifier.as_mut() {
                Some(v) => crate::aws_chunked::decode_aws_chunked_with_check(raw_body, |ev| {
                    v.check_event(&self.state.sigv4_cache, ev)
                }),
                None => crate::aws_chunked::decode_aws_chunked(raw_body),
            };
            return decoded.map_err(|e| {
                if e.contains("signature") || e.contains("Signature") {
                    s3_err(StatusCode::FORBIDDEN, "SignatureDoesNotMatch", e, path)
                } else {
                    s3_err(StatusCode::BAD_REQUEST, "XAmzContentSHA256Mismatch", e, path)
                }
            });
        }

        if let Some(sha_hdr) = headers
            .get("x-amz-content-sha256")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
        {
            if !sha_hdr.eq_ignore_ascii_case("UNSIGNED-PAYLOAD")
                && !sha_hdr.starts_with("STREAMING-")
            {
                let actual = ring::digest::digest(&ring::digest::SHA256, raw_body);
                let actual_hex: String = actual.as_ref().iter().map(|b| format!("{b:02x}")).collect();
                if !actual_hex.eq_ignore_ascii_case(sha_hdr) {
                    return Err(s3_err(
                        StatusCode::BAD_REQUEST,
                        "XAmzContentSHA256Mismatch",
                        "The provided 'x-amz-content-sha256' header does not match what was computed.",
                        path,
                    ));
                }
            }
        }
        Ok(raw_body.clone())
    }

    async fn wait_for_bucket_projected(&self, bucket_id: u16, should_exist: bool) {
        for _ in 0..50 {
            let exists = self
                .state
                .bucket_config_reader
                .load_bucket(u32::from(bucket_id))
                .is_some();
            if exists == should_exist {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn sync_bucket_projection_now(&self) {
        let snap = match self
            .node
            .router()
            .submit_control_command(ControlCommand::SyncCatalog)
            .await
        {
            Ok(ControlResponse::Snapshot(s)) => *s,
            _ => self.node.read_state().await,
        };
        self.sync_from_cluster_snapshot(&snap);
    }

    /// Execute any validated S3 request with buffered `Bytes` body (shared between direct HTTP
    /// requests and leader-forwarded `/cluster/router/forward` requests).
    async fn execute_validated_bytes(
        &self,
        validated: Validated<Bytes>,
        hop: u8,
    ) -> Response<ResponseBody> {
        let bypass_governance = validated.authorized.bypass_governance;
        let resolved = validated.authorized.resolved;
        let b_id = resolved.b_id;
        let auth = resolved.auth;
        let principal = auth.principal;
        let iam = auth.iam;
        let mut c = auth.classified;
        let op = c.op;
        let bucket = c.bucket.clone().unwrap_or_default();
        let key = c.key.clone().unwrap_or_default();
        let path = c.parts.uri.path().to_string();
        let writer_account = principal.account().unwrap_or("").to_string();
        let namespace = writer_account_namespace(iam.as_deref(), &writer_account);

        // Finding #1: Reject external client attempts to smuggle internal peer headers or
        // internal scatter query parameters at S3 ingress (`hop == 0`).
        if hop == 0 {
            let has_smuggled_header = c.parts.headers.keys().any(|k| {
                let name = k.as_str();
                name.starts_with("x-awanfs-internal-")
                    || name.eq_ignore_ascii_case(PRECOMMIT_NOT_LEADER_HEADER)
            });
            let has_smuggled_query = c.query_map.keys().any(|k| {
                k == "__awanfs_part" || k == "__awanfs_part_versions"
            });
            if has_smuggled_header || has_smuggled_query {
                return s3_err(
                    StatusCode::FORBIDDEN,
                    "AccessDenied",
                    "Internal cluster headers and query parameters are forbidden on external S3 requests.",
                    &path,
                );
            }
        }

        let conn_info = c
            .parts
            .extensions
            .get::<crate::reactor::ConnectionInfo>()
            .copied()
            .unwrap_or(crate::reactor::ConnectionInfo {
                tls: self.state.is_https,
                allow_ssec_over_http: false,
                role: crate::reactor::ListenerRole::All,
                sendfile_capable: false,
            });

        // Finding #2: Verify `x-amz-content-sha256` / streaming `ChunkVerifier` against the
        // received body bytes centrally before ANY control-plane or data-plane dispatch!
        // Keep `raw_body` verbatim when forwarding to a partition leader so the leader re-verifies
        // the exact signed bytes; use `verified_body` for local execution.
        let verified_body = match self.verify_signed_body_and_decode(&c.parts.headers, &c.body, &path) {
            Ok(b) => b,
            Err(resp) => return resp,
        };
        let raw_body_for_forward = std::mem::replace(&mut c.body, verified_body);

        match op {
            // 1. Service-level listing (projected from Raft on every node)
            Operation::ListBuckets => {
                self.sync_bucket_projection_now().await;
                let list_all = self.state.auth.allow_anonymous
                    && matches!(principal, crate::iam::Principal::Anonymous)
                    && iam.as_deref().is_none_or(|i| i.is_empty());
                match crate::ops::service::list_buckets(
                    Arc::clone(&self.state),
                    &c.query_map,
                    principal.account(),
                    list_all,
                    iam.as_deref(),
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => s3_err(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalError",
                        "ListBuckets failed",
                        "/",
                    ),
                }
            }

            // 2. Raft Bucket DDL
            Operation::CreateBucket => {
                self.handle_create_bucket(
                    &bucket,
                    &path,
                    &c.parts.headers,
                    &writer_account,
                    &namespace,
                )
                .await
            }
            Operation::DeleteBucket => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return s3_err(StatusCode::NOT_FOUND, "NoSuchBucket", "Bucket not found", &path);
                };
                self.handle_delete_bucket(bid, &bucket, &path).await
            }
            Operation::HeadBucket => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else {
                    return s3_err(StatusCode::NOT_FOUND, "NoSuchBucket", "Bucket not found", &path);
                };
                match crate::ops::bucket::head_bucket(Arc::clone(&self.state), bid).await {
                    Ok(r) => r,
                    Err(_) => s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "HeadBucket failed", &path),
                }
            }
            Operation::GetBucketLocation => {
                match crate::ops::bucket::get_bucket_location(Arc::clone(&self.state)).await {
                    Ok(r) => r,
                    Err(_) => s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "GetBucketLocation failed", &path),
                }
            }
            Operation::GetBucketVersioning => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else {
                    return s3_err(StatusCode::NOT_FOUND, "NoSuchBucket", "Bucket not found", &path);
                };
                match crate::ops::bucket::get_bucket_versioning(Arc::clone(&self.state), bid).await {
                    Ok(r) => r,
                    Err(_) => s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", "GetBucketVersioning failed", &path),
                }
            }
            Operation::PutBucketVersioning => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return s3_err(StatusCode::NOT_FOUND, "NoSuchBucket", "Bucket not found", &path);
                };
                self.handle_put_bucket_versioning(bid, &path, &c.body).await
            }

            // Read-only bucket config GETs -> served from Raft-projected BucketConfigStore
            Operation::GetBucketPolicy => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::policy::get_bucket_policy(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketPolicyStatus => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::policy::get_bucket_policy_status(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketAcl => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::acl::get_bucket_acl(Arc::clone(&self.state), bid, iam.as_deref())
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketCors => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::cors::get_bucket_cors(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketTagging => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::tagging::get_bucket_tagging(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketLifecycle => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::lifecycle::get_bucket_lifecycle(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketEncryption => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::encryption::get_bucket_encryption(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetObjectLockConfiguration => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::lock::get_object_lock_configuration(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketOwnershipControls => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::policy::get_bucket_ownership_controls(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetPublicAccessBlock => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::policy::get_public_access_block(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketDurability => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::bucket::get_bucket_durability(Arc::clone(&self.state), bid)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketWebsite => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::bucket::get_bucket_website(Arc::clone(&self.state), bid, &bucket)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::GetBucketLogging => {
                self.sync_bucket_projection_now().await;
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::logging::get_bucket_logging(Arc::clone(&self.state), bid)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }
            Operation::CorsPreflight => {
                let Some(bid) = b_id else { return no_such_bucket(&path); };
                crate::ops::cors::preflight(Arc::clone(&self.state), bid, &path, &c.parts.headers)
                    .await
                    .unwrap_or_else(|_| internal_err(&path))
            }

            // Bucket config PUT / DELETE -> committed via Raft SetBucketConfig / DeleteBucketConfig
            Operation::PutBucketPolicy => self.handle_put_bucket_config(b_id, ConfigKind::Policy, &path, &c.body, StatusCode::NO_CONTENT).await,
            Operation::DeleteBucketPolicy => self.handle_delete_bucket_config(b_id, ConfigKind::Policy, &path).await,
            Operation::PutBucketCors => self.handle_put_bucket_config(b_id, ConfigKind::Cors, &path, &c.body, StatusCode::OK).await,
            Operation::DeleteBucketCors => self.handle_delete_bucket_config(b_id, ConfigKind::Cors, &path).await,
            Operation::PutBucketTagging => self.handle_put_bucket_config(b_id, ConfigKind::Tagging, &path, &c.body, StatusCode::NO_CONTENT).await,
            Operation::DeleteBucketTagging => self.handle_delete_bucket_config(b_id, ConfigKind::Tagging, &path).await,
            Operation::PutBucketLifecycle => self.handle_put_bucket_config(b_id, ConfigKind::Lifecycle, &path, &c.body, StatusCode::OK).await,
            Operation::DeleteBucketLifecycle => self.handle_delete_bucket_config(b_id, ConfigKind::Lifecycle, &path).await,
            Operation::PutBucketEncryption => self.handle_put_bucket_config(b_id, ConfigKind::Encryption, &path, &c.body, StatusCode::OK).await,
            Operation::DeleteBucketEncryption => self.handle_delete_bucket_config(b_id, ConfigKind::Encryption, &path).await,
            Operation::PutObjectLockConfiguration => self.handle_put_bucket_config(b_id, ConfigKind::ObjectLock, &path, &c.body, StatusCode::OK).await,
            Operation::PutBucketOwnershipControls => self.handle_put_bucket_config(b_id, ConfigKind::Ownership, &path, &c.body, StatusCode::OK).await,
            Operation::DeleteBucketOwnershipControls => self.handle_delete_bucket_config(b_id, ConfigKind::Ownership, &path).await,
            Operation::PutPublicAccessBlock => self.handle_put_bucket_config(b_id, ConfigKind::PublicAccessBlock, &path, &c.body, StatusCode::OK).await,
            Operation::DeletePublicAccessBlock => self.handle_delete_bucket_config(b_id, ConfigKind::PublicAccessBlock, &path).await,
            Operation::PutBucketDurability => self.handle_put_bucket_config(b_id, ConfigKind::Durability, &path, &c.body, StatusCode::OK).await,
            Operation::DeleteBucketDurability => self.handle_delete_bucket_config(b_id, ConfigKind::Durability, &path).await,
            Operation::PutBucketWebsite => self.handle_put_bucket_config(b_id, ConfigKind::Website, &path, &c.body, StatusCode::OK).await,
            Operation::DeleteBucketWebsite => self.handle_delete_bucket_config(b_id, ConfigKind::Website, &path).await,
            Operation::PutBucketAcl => self.handle_put_bucket_config(b_id, ConfigKind::Acl, &path, &c.body, StatusCode::OK).await,
            Operation::PutBucketLogging => self.handle_put_bucket_config(b_id, ConfigKind::Logging, &path, &c.body, StatusCode::OK).await,

            // 3. Bucket-wide K-way scatter-gather listings & multi-delete
            Operation::ListObjects => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return no_such_bucket(&path);
                };
                self.handle_list_objects(bid, &bucket, &c.query_map, &c.parts.headers, false, hop)
                    .await
            }
            Operation::ListObjectsV2 => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return no_such_bucket(&path);
                };
                self.handle_list_objects(bid, &bucket, &c.query_map, &c.parts.headers, true, hop)
                    .await
            }
            Operation::ListObjectVersions => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return no_such_bucket(&path);
                };
                self.handle_list_object_versions(bid, &bucket, &c.query_map, &c.parts.headers, hop)
                    .await
            }
            Operation::DeleteObjects => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return no_such_bucket(&path);
                };
                self.handle_delete_objects(
                    bid,
                    &bucket,
                    &path,
                    &c.parts.headers,
                    bypass_governance,
                    &c.body,
                    conn_info,
                    hop,
                )
                .await
            }
            Operation::ListMultipartUploads => {
                let xml = self.render_list_multipart_uploads(&bucket);
                xml_resp(StatusCode::OK, xml)
            }

            // 4. Object-level operations (partition-routed to leader!)
            Operation::PutObject
            | Operation::GetObject
            | Operation::HeadObject
            | Operation::DeleteObject
            | Operation::CopyObject
            | Operation::GetObjectAttributes
            | Operation::GetObjectTagging
            | Operation::PutObjectTagging
            | Operation::DeleteObjectTagging
            | Operation::GetObjectRetention
            | Operation::PutObjectRetention
            | Operation::GetObjectLegalHold
            | Operation::PutObjectLegalHold
            | Operation::GetObjectAcl
            | Operation::PutObjectAcl
            | Operation::CreateMultipartUpload
            | Operation::UploadPart
            | Operation::UploadPartCopy
            | Operation::CompleteMultipartUpload
            | Operation::AbortMultipartUpload
            | Operation::ListParts => {
                let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
                    return no_such_bucket(&path);
                };
                self.route_object_op(
                    op,
                    bid,
                    &bucket,
                    &key,
                    &path,
                    &c.parts.method,
                    &c.parts.uri,
                    &c.parts.headers,
                    &c.query_map,
                    bypass_governance,
                    c.body,
                    raw_body_for_forward,
                    conn_info,
                    hop,
                )
                .await
            }
            Operation::PostObject => s3_err(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "Browser POST form uploads are not yet supported in --cluster mode.",
                &path,
            ),
        }
    }

    async fn handle_create_bucket(
        &self,
        bucket: &str,
        path: &str,
        headers: &HeaderMap,
        owner: &str,
        namespace: &str,
    ) -> Response<ResponseBody> {
        let want_lock = match crate::object_lock::parse_bucket_object_lock_header(headers) {
            Ok(b) => b,
            Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
        };
        let (now_ns, _) = match self.now_ns_and_ms() {
            Ok(t) => t,
            Err(resp) => return resp,
        };
        // Finding #8: commit bucket creation + versioning + Object Lock atomically in one Raft command.
        let resp = match self
            .node
            .router()
            .submit_control_command(ControlCommand::CreateBucket {
                name: bucket.to_string(),
                owner: owner.to_string(),
                namespace: namespace.to_string(),
                created_ns: now_ns,
                object_lock_enabled: want_lock,
            })
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path);
            }
        };
        let rec = match resp {
            ControlResponse::BucketCreated(rec) => rec,
            ControlResponse::Rejected(err) => {
                let status = match err.code.as_str() {
                    "BucketAlreadyOwnedByYou" | "BucketAlreadyExists" => StatusCode::CONFLICT,
                    "TooManyBuckets" | "InvalidBucketName" => StatusCode::BAD_REQUEST,
                    _ => StatusCode::BAD_REQUEST,
                };
                return s3_err(status, &err.code, &err.message, path);
            }
            other => {
                return s3_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    &format!("unexpected CreateBucket response: {other:?}"),
                    path,
                );
            }
        };

        self.sync_bucket_projection_now().await;
        self.wait_for_bucket_projected(rec.bucket_id, true).await;
        Response::builder()
            .status(StatusCode::OK)
            .header(LOCATION, format!("/{bucket}"))
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    async fn handle_delete_bucket(
        &self,
        bucket_id: u16,
        _bucket: &str,
        path: &str,
    ) -> Response<ResponseBody> {
        // Phase 1: mark deleting = true via Raft to block concurrent new PUTs.
        match self
            .node
            .router()
            .submit_control_command(ControlCommand::BeginDeleteBucket { bucket_id })
            .await
        {
            Ok(ControlResponse::BucketUpdated(_)) => {}
            Ok(ControlResponse::Rejected(err)) => {
                let st = if err.code == "NoSuchBucket" {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::CONFLICT
                };
                return s3_err(st, &err.code, &err.message, path);
            }
            Ok(other) => {
                return s3_err(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalError",
                    &format!("unexpected BeginDeleteBucket response: {other:?}"),
                    path,
                );
            }
            Err(e) => {
                return s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path);
            }
        }

        // Verify emptiness across every partition leader.
        let snap = self.node.read_state().await;
        let mut any_non_empty = false;
        let mut any_unreachable = false;
        for (&partition, assign) in &snap.partitions {
            let Some(leader_id) = assign.leader else {
                any_unreachable = true;
                break;
            };
            if leader_id == self.node.node_id() {
                let empty = self
                    .node
                    .replica_store()
                    .with_partition_ro(partition, |st| st.is_bucket_empty(bucket_id))
                    .unwrap_or(true);
                if !empty {
                    any_non_empty = true;
                    break;
                }
            } else if let Some(addr) = snap.nodes.get(&leader_id).map(|n| n.addr.as_str()) {
                match send_replica_status_v2_with_auth(
                    addr,
                    &ReplicaStatusWireRequest {
                        protocol_version: CLUSTER_PROTOCOL_VERSION,
                        partition,
                        since_seq: None,
                        max_entries: 1,
                        check_bucket_empty: Some(bucket_id),
                        seal_for_transfer: None,
                    },
                    self.node.router().rpc_auth(),
                )
                .await
                {
                    Ok(st) => {
                        if st.bucket_empty != Some(true) {
                            any_non_empty = true;
                            break;
                        }
                    }
                    Err(_) => {
                        any_unreachable = true;
                        break;
                    }
                }
            } else {
                any_unreachable = true;
                break;
            }
        }

        if any_non_empty || any_unreachable {
            let _ = self
                .node
                .router()
                .submit_control_command(ControlCommand::AbortDeleteBucket { bucket_id })
                .await;
            if any_non_empty {
                return s3_err(
                    StatusCode::CONFLICT,
                    "BucketNotEmpty",
                    "The bucket you tried to delete is not empty.",
                    path,
                );
            }
            return s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "Could not verify bucket emptiness across all partition leaders.",
                path,
            );
        }

        // Phase 2: finalize delete in Raft.
        match self
            .node
            .router()
            .submit_control_command(ControlCommand::FinalizeDeleteBucket { bucket_id })
            .await
        {
            Ok(ControlResponse::Ok) => {
                self.sync_bucket_projection_now().await;
                self.wait_for_bucket_projected(bucket_id, false).await;
                Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(empty_body())
                    .unwrap_or_else(|_| internal_err(path))
            }
            Ok(ControlResponse::Rejected(err)) => {
                s3_err(StatusCode::CONFLICT, &err.code, &err.message, path)
            }
            Ok(_) => internal_err(path),
            Err(e) => s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path),
        }
    }

    async fn handle_put_bucket_versioning(
        &self,
        bucket_id: u16,
        path: &str,
        body: &Bytes,
    ) -> Response<ResponseBody> {
        let Ok(xml) = std::str::from_utf8(body) else {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8 XML", path);
        };
        let status = match extract_xml_tag(xml, "Status") {
            Some(s) if s == "Enabled" || s == "Suspended" => s,
            _ => {
                return s3_err(
                    StatusCode::BAD_REQUEST,
                    "MalformedXML",
                    "VersioningConfiguration requires <Status>Enabled</Status> or <Status>Suspended</Status>.",
                    path,
                );
            }
        };
        match self
            .node
            .router()
            .submit_control_command(ControlCommand::SetBucketVersioning { bucket_id, status })
            .await
        {
            Ok(ControlResponse::BucketUpdated(_)) => {
                self.sync_bucket_projection_now().await;
                Response::builder()
                    .status(StatusCode::OK)
                    .body(empty_body())
                    .unwrap_or_else(|_| internal_err(path))
            }
            Ok(ControlResponse::Rejected(err)) => {
                let st = if err.code == "InvalidBucketState" {
                    StatusCode::CONFLICT
                } else if err.code == "NoSuchBucket" {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::BAD_REQUEST
                };
                s3_err(st, &err.code, &err.message, path)
            }
            Ok(_) => internal_err(path),
            Err(e) => s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path),
        }
    }

    async fn handle_put_bucket_config(
        &self,
        b_id: Option<u32>,
        kind: ConfigKind,
        path: &str,
        body: &Bytes,
        ok_status: StatusCode,
    ) -> Response<ResponseBody> {
        let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
            return no_such_bucket(path);
        };
        if kind == ConfigKind::Versioning {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "Bucket versioning must be updated via PutBucketVersioning.",
                path,
            );
        }
        let max_bytes = if kind == ConfigKind::Policy { 20 * 1024 } else { 64 * 1024 };
        if body.len() > max_bytes {
            return s3_err(
                StatusCode::BAD_REQUEST,
                if kind == ConfigKind::Policy { "MalformedPolicy" } else { "MalformedXML" },
                "Bucket configuration document exceeds maximum allowed size.",
                path,
            );
        }
        let Ok(text) = std::str::from_utf8(body) else {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8 body.", path);
        };
        let bucket_name = self
            .node
            .state_machine()
            .latest_snapshot()
            .buckets
            .get(&bid)
            .map(|b| b.name.clone());
        match kind {
            ConfigKind::Policy => {
                if let Err(r) = crate::policy::parse_bucket_policy_for_bucket(text, bucket_name.as_deref()) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::Cors => {
                if let Err(r) = crate::cors::parse_cors_xml(text) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::Lifecycle => {
                if let Err(why) = crate::lifecycle::parse_lifecycle_xml(text) {
                    return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", why, path);
                }
            }
            ConfigKind::Encryption => {
                if let Err(e) = crate::sse::parse_bucket_encryption_xml(text) {
                    return sse_header_err(e, path, false);
                }
            }
            ConfigKind::ObjectLock => {
                if let Err(r) = crate::object_lock::parse_lock_configuration(text) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::Tagging => {
                if let Err(r) = crate::tagging::parse_tagging_xml(text, crate::tagging::Scope::Bucket) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::Ownership => {
                if let Err(r) = crate::acl::parse_ownership_xml(text) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::PublicAccessBlock => {
                if let Err(r) = crate::acl::parse_pab_xml(text) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::Website => {
                if let Err(r) = crate::website::parse_website_xml(text) {
                    return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                }
            }
            ConfigKind::Acl => {
                if !text.trim().is_empty() {
                    if let Err(r) = crate::acl::parse_acl_xml_structural(text) {
                        return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
                    }
                }
            }
            ConfigKind::Durability => {
                let trimmed = text.trim();
                if !trimmed.is_empty() && !matches!(trimmed, "fast" | "group" | "strict") {
                    return s3_err(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "Durability must be fast, group, or strict.",
                        path,
                    );
                }
            }
            ConfigKind::Logging | ConfigKind::Owner | ConfigKind::Versioning => {}
        }
        match self
            .node
            .router()
            .submit_control_command(ControlCommand::SetBucketConfig {
                bucket_id: bid,
                kind: kind.as_str().to_string(),
                bytes: body.to_vec(),
            })
            .await
        {
            Ok(ControlResponse::BucketUpdated(_)) => {
                self.sync_bucket_projection_now().await;
                Response::builder()
                    .status(ok_status)
                    .body(empty_body())
                    .unwrap_or_else(|_| internal_err(path))
            }
            Ok(ControlResponse::Rejected(err)) => {
                let st = match err.code.as_str() {
                    "NoSuchBucket" => StatusCode::NOT_FOUND,
                    "InvalidBucketState" => StatusCode::CONFLICT,
                    _ => StatusCode::BAD_REQUEST,
                };
                s3_err(st, &err.code, &err.message, path)
            }
            Ok(_) => internal_err(path),
            Err(e) => s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path),
        }
    }

    async fn handle_delete_bucket_config(
        &self,
        b_id: Option<u32>,
        kind: ConfigKind,
        path: &str,
    ) -> Response<ResponseBody> {
        let Some(bid) = b_id.and_then(|id| u16::try_from(id).ok()) else {
            return no_such_bucket(path);
        };
        match self
            .node
            .router()
            .submit_control_command(ControlCommand::DeleteBucketConfig {
                bucket_id: bid,
                kind: kind.as_str().to_string(),
            })
            .await
        {
            Ok(ControlResponse::BucketUpdated(_)) => {
                self.sync_bucket_projection_now().await;
                Response::builder()
                    .status(StatusCode::NO_CONTENT)
                    .body(empty_body())
                    .unwrap_or_else(|_| internal_err(path))
            }
            Ok(ControlResponse::Rejected(err)) => {
                let st = if err.code == "NoSuchBucket" {
                    StatusCode::NOT_FOUND
                } else {
                    StatusCode::BAD_REQUEST
                };
                s3_err(st, &err.code, &err.message, path)
            }
            Ok(_) => internal_err(path),
            Err(e) => s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path),
        }
    }

    // -----------------------------------------------------------------------
    // Bucket-wide K-way scatter-gather listing & multi-object delete
    // -----------------------------------------------------------------------

    async fn handle_list_objects(
        &self,
        bucket_id: u16,
        bucket: &str,
        query_map: &std::collections::HashMap<String, String>,
        headers: &HeaderMap,
        is_v2: bool,
        hop: u8,
    ) -> Response<ResponseBody> {
        let prefix = query_map.get("prefix").map(String::as_str).unwrap_or("");
        let snap = self.node.read_state().await;
        let mut all_entries: Vec<PartitionListEntry> = Vec::new();
        for (&partition, assign) in &snap.partitions {
            let Some(leader_id) = assign.leader else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Partition has no elected leader.",
                    &format!("/{bucket}"),
                );
            };
            if leader_id == self.node.node_id() {
                all_entries.extend(self.list_local_partition_objects(partition, bucket_id, prefix));
            } else if let Some(addr) = snap.nodes.get(&leader_id).map(|n| n.addr.clone()) {
                let enc_prefix = percent_encode_query(prefix);
                let uri = format!("/{bucket}?list-type=2&prefix={enc_prefix}");
                let meta = ForwardMeta {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    hop: hop.saturating_add(1),
                    method: "GET".to_string(),
                    uri,
                    headers: copy_auth_headers_for_internal(headers),
                    content_length: Some(0),
                    remote_addr: "127.0.0.1:0".to_string(),
                    now_ms: self.clock.now_ns() / 1_000_000,
                    durability: None,
                    is_internal_cluster_op: false,
                    internal_dispatch: Some(InternalForwardKind::ListPartitionObjects { partition }),
                    ingress_tls: self.state.is_https,
                    ingress_allow_ssec_over_http: false,
                };
                match send_forward_stream_with_auth(
                    &addr,
                    &meta,
                    Bytes::new(),
                    self.node.router().rpc_auth(),
                )
                .await
                {
                    Ok((rmeta, rbody)) if rmeta.status == 200 => {
                        if let Ok(rows) = serde_json::from_slice::<Vec<PartitionListEntry>>(&rbody) {
                            all_entries.extend(rows);
                        } else {
                            return s3_err(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "ServiceUnavailable",
                                "Malformed partition listing payload from leader.",
                                &format!("/{bucket}"),
                            );
                        }
                    }
                    _ => {
                        return s3_err(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "ServiceUnavailable",
                            "Failed to gather bucket listing from partition leader.",
                            &format!("/{bucket}"),
                        );
                    }
                }
            } else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Partition leader address missing from cluster state.",
                    &format!("/{bucket}"),
                );
            }
        }

        all_entries.sort_by(|a, b| a.key.cmp(&b.key));
        let delimiter = query_map.get("delimiter").map(String::as_str).unwrap_or("");
        let max_keys = query_map
            .get("max-keys")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(1000)
            .min(1000);
        let start_after = if is_v2 {
            query_map
                .get("continuation-token")
                .or_else(|| query_map.get("start-after"))
                .map(String::as_str)
                .unwrap_or("")
        } else {
            query_map.get("marker").map(String::as_str).unwrap_or("")
        };

        let mut contents: Vec<&PartitionListEntry> = Vec::new();
        let mut common_prefixes: BTreeSet<String> = BTreeSet::new();
        let mut is_truncated = false;
        let mut next_token: Option<String> = None;
        let mut count = 0usize;

        for e in &all_entries {
            if !start_after.is_empty() && e.key.as_str() <= start_after {
                continue;
            }
            if !delimiter.is_empty() {
                if let Some(rest) = e.key.strip_prefix(prefix) {
                    if let Some(idx) = rest.find(delimiter) {
                        let cp = format!("{prefix}{}{delimiter}", &rest[..idx]);
                        if !common_prefixes.contains(&cp) {
                            if count >= max_keys {
                                is_truncated = true;
                                break;
                            }
                            common_prefixes.insert(cp.clone());
                            next_token = Some(cp);
                            count += 1;
                        }
                        continue;
                    }
                }
            }
            if count >= max_keys {
                is_truncated = true;
                break;
            }
            next_token = Some(e.key.clone());
            contents.push(e);
            count += 1;
        }

        let mut xml = String::with_capacity(512 + contents.len() * 192);
        xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
        xml.push_str("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
        xml.push_str(&format!("<Name>{}</Name>", xml_escape(bucket)));
        xml.push_str(&format!("<Prefix>{}</Prefix>", xml_escape(prefix)));
        if !delimiter.is_empty() {
            xml.push_str(&format!("<Delimiter>{}</Delimiter>", xml_escape(delimiter)));
        }
        if is_v2 {
            xml.push_str(&format!("<KeyCount>{}</KeyCount>", count));
        } else {
            xml.push_str(&format!("<Marker>{}</Marker>", xml_escape(start_after)));
        }
        xml.push_str(&format!("<MaxKeys>{}</MaxKeys>", max_keys));
        xml.push_str(&format!("<IsTruncated>{}</IsTruncated>", is_truncated));
        if is_truncated {
            if let Some(ref tok) = next_token {
                if is_v2 {
                    xml.push_str(&format!(
                        "<NextContinuationToken>{}</NextContinuationToken>",
                        xml_escape(tok)
                    ));
                } else {
                    xml.push_str(&format!("<NextMarker>{}</NextMarker>", xml_escape(tok)));
                }
            }
        }
        for e in contents {
            xml.push_str("<Contents>");
            xml.push_str(&format!("<Key>{}</Key>", xml_escape(&e.key)));
            xml.push_str(&format!(
                "<LastModified>{}</LastModified>",
                iso8601(e.last_modified_ns)
            ));
            xml.push_str(&format!("<ETag>&quot;{}&quot;</ETag>", xml_escape(&e.etag)));
            xml.push_str(&format!("<Size>{}</Size>", e.size));
            xml.push_str("<StorageClass>STANDARD</StorageClass>");
            xml.push_str("</Contents>");
        }
        for cp in common_prefixes {
            xml.push_str(&format!(
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                xml_escape(&cp)
            ));
        }
        xml.push_str("</ListBucketResult>");
        xml_resp(StatusCode::OK, xml)
    }

    fn list_local_partition_objects(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        prefix: &str,
    ) -> Vec<PartitionListEntry> {
        self.node
            .replica_store()
            .with_partition_ro(partition, |st| {
                st.list_bucket_objects(bucket_id, prefix)
                    .into_iter()
                    .map(|(k, meta)| PartitionListEntry {
                        key: k,
                        size: meta.size,
                        etag: format_etag(meta.etag_hi, meta.etag_lo, None),
                        last_modified_ns: meta.created_at.saturating_mul(1_000_000),
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    async fn handle_list_object_versions(
        &self,
        bucket_id: u16,
        bucket: &str,
        query_map: &std::collections::HashMap<String, String>,
        headers: &HeaderMap,
        hop: u8,
    ) -> Response<ResponseBody> {
        let prefix = query_map.get("prefix").map(String::as_str).unwrap_or("");
        let snap = self.node.read_state().await;
        let mut all_entries: Vec<PartitionVersionListEntry> = Vec::new();
        for (&partition, assign) in &snap.partitions {
            let Some(leader_id) = assign.leader else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Partition has no elected leader.",
                    &format!("/{bucket}"),
                );
            };
            if leader_id == self.node.node_id() {
                all_entries.extend(self.list_local_partition_versions(partition, bucket_id, prefix));
            } else if let Some(addr) = snap.nodes.get(&leader_id).map(|n| n.addr.clone()) {
                let enc_prefix = percent_encode_query(prefix);
                let uri = format!("/{bucket}?versions&prefix={enc_prefix}");
                let meta = ForwardMeta {
                    protocol_version: CLUSTER_PROTOCOL_VERSION,
                    hop: hop.saturating_add(1),
                    method: "GET".to_string(),
                    uri,
                    headers: copy_auth_headers_for_internal(headers),
                    content_length: Some(0),
                    remote_addr: "127.0.0.1:0".to_string(),
                    now_ms: self.clock.now_ns() / 1_000_000,
                    durability: None,
                    is_internal_cluster_op: false,
                    internal_dispatch: Some(InternalForwardKind::ListPartitionVersions { partition }),
                    ingress_tls: self.state.is_https,
                    ingress_allow_ssec_over_http: false,
                };
                match send_forward_stream_with_auth(
                    &addr,
                    &meta,
                    Bytes::new(),
                    self.node.router().rpc_auth(),
                )
                .await
                {
                    Ok((rmeta, rbody)) if rmeta.status == 200 => {
                        if let Ok(rows) =
                            serde_json::from_slice::<Vec<PartitionVersionListEntry>>(&rbody)
                        {
                            all_entries.extend(rows);
                        } else {
                            return s3_err(
                                StatusCode::SERVICE_UNAVAILABLE,
                                "ServiceUnavailable",
                                "Malformed partition versions payload from leader.",
                                &format!("/{bucket}"),
                            );
                        }
                    }
                    _ => {
                        return s3_err(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "ServiceUnavailable",
                            "Failed to gather object versions from partition leader.",
                            &format!("/{bucket}"),
                        );
                    }
                }
            } else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Partition leader address missing from cluster state.",
                    &format!("/{bucket}"),
                );
            }
        }

        all_entries.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.last_modified_ns.cmp(&a.last_modified_ns)));
        let max_keys = query_map
            .get("max-keys")
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(1000)
            .min(1000);
        let is_truncated = all_entries.len() > max_keys;
        let slice = &all_entries[..all_entries.len().min(max_keys)];

        let mut xml = String::with_capacity(512 + slice.len() * 256);
        xml.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
        xml.push_str("<ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">");
        xml.push_str(&format!("<Name>{}</Name>", xml_escape(bucket)));
        xml.push_str(&format!("<Prefix>{}</Prefix>", xml_escape(prefix)));
        xml.push_str(&format!("<MaxKeys>{}</MaxKeys>", max_keys));
        xml.push_str(&format!("<IsTruncated>{}</IsTruncated>", is_truncated));
        for v in slice {
            if v.is_delete_marker {
                xml.push_str("<DeleteMarker>");
                xml.push_str(&format!("<Key>{}</Key>", xml_escape(&v.key)));
                xml.push_str(&format!("<VersionId>{}</VersionId>", xml_escape(&v.version_id)));
                xml.push_str(&format!("<IsLatest>{}</IsLatest>", v.is_latest));
                xml.push_str(&format!(
                    "<LastModified>{}</LastModified>",
                    iso8601(v.last_modified_ns)
                ));
                xml.push_str("</DeleteMarker>");
            } else {
                xml.push_str("<Version>");
                xml.push_str(&format!("<Key>{}</Key>", xml_escape(&v.key)));
                xml.push_str(&format!("<VersionId>{}</VersionId>", xml_escape(&v.version_id)));
                xml.push_str(&format!("<IsLatest>{}</IsLatest>", v.is_latest));
                xml.push_str(&format!(
                    "<LastModified>{}</LastModified>",
                    iso8601(v.last_modified_ns)
                ));
                xml.push_str(&format!("<ETag>&quot;{}&quot;</ETag>", xml_escape(&v.etag)));
                xml.push_str(&format!("<Size>{}</Size>", v.size));
                xml.push_str("<StorageClass>STANDARD</StorageClass>");
                xml.push_str("</Version>");
            }
        }
        xml.push_str("</ListVersionsResult>");
        xml_resp(StatusCode::OK, xml)
    }

    fn list_local_partition_versions(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        prefix: &str,
    ) -> Vec<PartitionVersionListEntry> {
        let mut out = Vec::new();
        self.node.replica_store().with_partition_ro(partition, |st| {
            for (k, vs) in st.list_bucket_versions(bucket_id, prefix) {
                for (idx, v) in vs.iter().enumerate() {
                    out.push(PartitionVersionListEntry {
                        key: k.clone(),
                        version_id: v.id_string(),
                        is_latest: idx == 0,
                        is_delete_marker: v.marker,
                        size: v.size,
                        etag: if v.marker {
                            String::new()
                        } else {
                            format_etag(v.etag_hi, v.etag_lo, None)
                        },
                        last_modified_ns: v.modified,
                    });
                }
            }
        });
        out
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_delete_objects(
        &self,
        bucket_id: u16,
        bucket: &str,
        path: &str,
        headers: &HeaderMap,
        bypass_governance: bool,
        body: &Bytes,
        conn_info: crate::reactor::ConnectionInfo,
        hop: u8,
    ) -> Response<ResponseBody> {
        let Ok(xml_str) = std::str::from_utf8(body) else {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8 XML", path);
        };
        let objects = parse_delete_objects_xml(xml_str);
        let quiet = xml_str.contains("<Quiet>true</Quiet>");
        let mut deleted_xml = String::new();
        let mut errors_xml = String::new();
        for (obj_key, obj_vid) in objects {
            let mut qm = std::collections::HashMap::new();
            let uri_str = match obj_vid {
                Some(ref vid) => {
                    qm.insert("versionid".to_string(), vid.clone());
                    qm.insert("versionId".to_string(), vid.clone());
                    format!("/{bucket}/{}?versionId={}", percent_encode_path(&obj_key), percent_encode_query(vid))
                }
                None => format!("/{bucket}/{}", percent_encode_path(&obj_key)),
            };
            let uri: Uri = uri_str.parse().unwrap_or_else(|_| Uri::from_static("/"));
            let resp = self
                .route_object_op(
                    Operation::DeleteObject,
                    bucket_id,
                    bucket,
                    &obj_key,
                    &uri_str,
                    &Method::DELETE,
                    &uri,
                    headers,
                    &qm,
                    bypass_governance,
                    Bytes::new(),
                    Bytes::new(),
                    conn_info,
                    hop,
                )
                .await;
            if resp.status().is_success() {
                if !quiet {
                    deleted_xml.push_str("<Deleted>");
                    deleted_xml.push_str(&format!("<Key>{}</Key>", xml_escape(&obj_key)));
                    if let Some(vid) = obj_vid {
                        deleted_xml.push_str(&format!("<VersionId>{}</VersionId>", xml_escape(&vid)));
                    }
                    if let Some(dm) = resp.headers().get("x-amz-delete-marker").and_then(|v| v.to_str().ok()) {
                        deleted_xml.push_str(&format!("<DeleteMarker>{}</DeleteMarker>", xml_escape(dm)));
                    }
                    if let Some(dvid) = resp.headers().get("x-amz-version-id").and_then(|v| v.to_str().ok()) {
                        deleted_xml.push_str(&format!("<DeleteMarkerVersionId>{}</DeleteMarkerVersionId>", xml_escape(dvid)));
                    }
                    deleted_xml.push_str("</Deleted>");
                }
            } else {
                errors_xml.push_str("<Error>");
                errors_xml.push_str(&format!("<Key>{}</Key>", xml_escape(&obj_key)));
                errors_xml.push_str("<Code>AccessDenied</Code><Message>Delete failed</Message>");
                errors_xml.push_str("</Error>");
            }
        }
        let out = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{deleted_xml}{errors_xml}</DeleteResult>"
        );
        xml_resp(StatusCode::OK, out)
    }

    // -----------------------------------------------------------------------
    // Object-level partition routing, forwarding & leader AWN3 execution
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    async fn route_object_op(
        &self,
        op: Operation,
        bucket_id: u16,
        bucket: &str,
        key: &str,
        path: &str,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        query_map: &std::collections::HashMap<String, String>,
        bypass_governance: bool,
        decoded_body: Bytes,
        raw_body_for_forward: Bytes,
        conn_info: crate::reactor::ConnectionInfo,
        hop: u8,
    ) -> Response<ResponseBody> {
        let is_read_only = matches!(
            op,
            Operation::GetObject
                | Operation::HeadObject
                | Operation::GetObjectAttributes
                | Operation::GetObjectTagging
                | Operation::GetObjectRetention
                | Operation::GetObjectLegalHold
                | Operation::GetObjectAcl
                | Operation::ListParts
        );
        let mut last_err = "cluster routing exhausted".to_string();
        for attempt in 0..MAX_FORWARD_ATTEMPTS {
            let snap = self.node.read_state().await;
            let num_parts = snap.partitions.len() as u32;
            if num_parts == 0 {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Cluster partition map is not yet initialized.",
                    path,
                );
            }
            let partition = partition_for_key(bucket, key, num_parts);
            let Some(assign) = snap.partitions.get(&partition).cloned() else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Partition missing from partition map.",
                    path,
                );
            };
            let Some(leader_id) = assign.leader else {
                last_err = format!("partition {partition} has no active leader");
                if attempt + 1 < MAX_FORWARD_ATTEMPTS {
                    tokio::time::sleep(FORWARD_RETRY_DELAY).await;
                    continue;
                }
                break;
            };

            if leader_id == self.node.node_id() {
                let peer_addrs: BTreeMap<NodeId, String> = snap
                    .nodes
                    .iter()
                    .map(|(&id, n)| (id, n.addr.clone()))
                    .collect();
                let is_deleting = snap
                    .buckets
                    .get(&bucket_id)
                    .is_some_and(|b| b.deleting);
                return self
                    .execute_object_on_leader(
                        op,
                        partition,
                        &assign,
                        &peer_addrs,
                        bucket_id,
                        bucket,
                        key,
                        path,
                        headers,
                        query_map,
                        bypass_governance,
                        is_deleting,
                        decoded_body,
                        conn_info,
                        hop,
                    )
                    .await;
            }

            let Some(leader_addr) = snap.nodes.get(&leader_id).map(|n| n.addr.clone()) else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Missing peer address for partition leader.",
                    path,
                );
            };

            // Optional follower read for GET/HEAD when explicitly requested via header.
            let wants_follower = matches!(op, Operation::GetObject | Operation::HeadObject)
                && headers
                    .get("x-awanfs-read-consistency")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|s| s.eq_ignore_ascii_case("follower"))
                && assign.replicas.contains(&self.node.node_id());
            if wants_follower {
                let (_, now_ms) = match self.now_ns_and_ms() {
                    Ok(t) => t,
                    Err(resp) => return resp,
                };
                if let Ok(Ok(ridx)) = send_read_index_with_auth(
                    &leader_addr,
                    &crate::cluster::router::ReadIndexRequest { partition, now_ms },
                    self.node.router().rpc_auth(),
                )
                .await
                {
                    let (local_ep, local_seq, _, _, local_dig) =
                        self.node.replica_store().partition_watermark(partition);
                    let dig_ok = local_seq > ridx.applied_seq
                        || ridx.state_digest == 0
                        || local_dig == ridx.state_digest;
                    if local_ep >= ridx.epoch && local_seq >= ridx.applied_seq && dig_ok {
                        return self
                            .execute_local_get_or_head(
                                partition,
                                bucket_id,
                                bucket,
                                key,
                                path,
                                headers,
                                query_map,
                                op == Operation::HeadObject,
                                true,
                                conn_info,
                                false,
                            )
                            .await;
                    }
                }
            }

            if hop >= 2 {
                let mut resp = s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Exceeded maximum cluster forward hops.",
                    path,
                );
                resp.headers_mut().insert(
                    PRECOMMIT_NOT_LEADER_HEADER,
                    hyper::header::HeaderValue::from_static("1"),
                );
                return resp;
            }

            let meta = ForwardMeta {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                hop: hop.saturating_add(1),
                method: method.as_str().to_string(),
                uri: uri.to_string(),
                headers: headers
                    .iter()
                    .filter(|(k, _)| !k.as_str().starts_with("x-awanfs-internal-"))
                    .filter_map(|(k, v)| v.to_str().ok().map(|vs| (k.as_str().to_string(), vs.to_string())))
                    .collect(),
                content_length: Some(raw_body_for_forward.len() as u64),
                remote_addr: "127.0.0.1:0".to_string(),
                now_ms: self.clock.now_ns() / 1_000_000,
                durability: Some(self.durability_for_bucket(u32::from(bucket_id))),
                is_internal_cluster_op: false,
                internal_dispatch: None,
                ingress_tls: conn_info.tls,
                ingress_allow_ssec_over_http: conn_info.allow_ssec_over_http,
            };
            match send_forward_stream_with_auth(
                &leader_addr,
                &meta,
                raw_body_for_forward.clone(),
                self.node.router().rpc_auth(),
            )
            .await
            {
                Ok((rmeta, rbody)) => {
                    let explicit_precommit_not_leader = rmeta.headers.iter().any(|(k, v)| {
                        k.eq_ignore_ascii_case(PRECOMMIT_NOT_LEADER_HEADER) && v == "1"
                    });
                    // Finding #8: NEVER retry mutating writes after a post-send 503 unless the peer
                    // explicitly proved pre-commit NotLeader rejection.
                    if rmeta.status == 503
                        && (is_read_only || explicit_precommit_not_leader)
                        && attempt + 1 < MAX_FORWARD_ATTEMPTS
                    {
                        last_err = String::from_utf8_lossy(&rbody).to_string();
                        tokio::time::sleep(FORWARD_RETRY_DELAY).await;
                        continue;
                    }
                    let mut builder = Response::builder().status(
                        StatusCode::from_u16(rmeta.status)
                            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    );
                    for (k, v) in rmeta.headers {
                        if !k.eq_ignore_ascii_case(PRECOMMIT_NOT_LEADER_HEADER) {
                            builder = builder.header(k, v);
                        }
                    }
                    return builder
                        .body(full_body(rbody))
                        .unwrap_or_else(|_| internal_err(path));
                }
                Err(e) => {
                    last_err = e;
                    // Finding #8: Only retry transport failures on idempotent reads; mutating writes
                    // return 503 immediately instead of risking false 412 / duplicate versions.
                    if is_read_only && attempt + 1 < MAX_FORWARD_ATTEMPTS {
                        tokio::time::sleep(FORWARD_RETRY_DELAY).await;
                        continue;
                    }
                    break;
                }
            }
        }
        s3_err(
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            &last_err,
            path,
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_object_on_leader(
        &self,
        op: Operation,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        bucket: &str,
        key: &str,
        path: &str,
        headers: &HeaderMap,
        query_map: &std::collections::HashMap<String, String>,
        bypass_governance: bool,
        bucket_deleting: bool,
        body: Bytes,
        conn_info: crate::reactor::ConnectionInfo,
        hop: u8,
    ) -> Response<ResponseBody> {
        let (now_ns, now_ms) = match self.now_ns_and_ms() {
            Ok(t) => t,
            Err(resp) => return resp,
        };
        if now_ms >= assign.lease_expires_ms {
            let mut resp = s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "Partition leader lease expired.",
                path,
            );
            resp.headers_mut().insert(
                PRECOMMIT_NOT_LEADER_HEADER,
                hyper::header::HeaderValue::from_static("1"),
            );
            return resp;
        }

        match op {
            Operation::GetObject => {
                self.execute_local_get_or_head(
                    partition, bucket_id, bucket, key, path, headers, query_map, false, false,
                    conn_info, false,
                )
                .await
            }
            Operation::HeadObject => {
                self.execute_local_get_or_head(
                    partition, bucket_id, bucket, key, path, headers, query_map, true, false,
                    conn_info, false,
                )
                .await
            }
            Operation::PutObject => {
                if bucket_deleting {
                    return s3_err(
                        StatusCode::CONFLICT,
                        "InvalidBucketState",
                        "Bucket is currently being deleted.",
                        path,
                    );
                }
                self.execute_local_put(
                    partition, assign, peer_addrs, bucket_id, bucket, key, path, headers, body,
                    conn_info, now_ns, now_ms,
                )
                .await
            }
            Operation::DeleteObject => {
                self.execute_local_delete(
                    partition,
                    assign,
                    peer_addrs,
                    bucket_id,
                    key,
                    path,
                    headers,
                    query_map,
                    bypass_governance,
                    now_ns,
                    now_ms,
                )
                .await
            }
            Operation::CopyObject => {
                if bucket_deleting {
                    return s3_err(
                        StatusCode::CONFLICT,
                        "InvalidBucketState",
                        "Bucket is currently being deleted.",
                        path,
                    );
                }
                self.execute_local_copy(
                    partition, assign, peer_addrs, bucket_id, bucket, key, path, headers,
                    conn_info, now_ns, now_ms, hop,
                )
                .await
            }
            Operation::GetObjectTagging => {
                self.execute_local_get_tagging(partition, bucket_id, key, path, query_map)
            }
            Operation::PutObjectTagging | Operation::DeleteObjectTagging => {
                self.execute_local_mutate_tagging(
                    partition,
                    assign,
                    peer_addrs,
                    bucket_id,
                    key,
                    path,
                    query_map,
                    op == Operation::DeleteObjectTagging,
                    &body,
                    now_ns,
                    now_ms,
                )
                .await
            }
            Operation::GetObjectRetention => {
                self.execute_local_get_retention(partition, bucket_id, key, path, query_map)
            }
            Operation::PutObjectRetention => {
                self.execute_local_put_retention(
                    partition,
                    assign,
                    peer_addrs,
                    bucket_id,
                    key,
                    path,
                    query_map,
                    bypass_governance,
                    &body,
                    now_ns,
                    now_ms,
                )
                .await
            }
            Operation::GetObjectLegalHold => {
                self.execute_local_get_legal_hold(partition, bucket_id, key, path, query_map)
            }
            Operation::PutObjectLegalHold => {
                self.execute_local_put_legal_hold(
                    partition,
                    assign,
                    peer_addrs,
                    bucket_id,
                    key,
                    path,
                    query_map,
                    &body,
                    now_ns,
                    now_ms,
                )
                .await
            }
            Operation::GetObjectAcl => {
                self.execute_local_get_object_acl(partition, bucket_id, key, path, query_map)
            }
            Operation::PutObjectAcl => {
                self.execute_local_put_object_acl(
                    partition,
                    assign,
                    peer_addrs,
                    bucket_id,
                    key,
                    path,
                    headers,
                    query_map,
                    &body,
                    now_ns,
                    now_ms,
                )
                .await
            }
            Operation::CreateMultipartUpload => {
                if bucket_deleting {
                    return s3_err(
                        StatusCode::CONFLICT,
                        "InvalidBucketState",
                        "Bucket is currently being deleted.",
                        path,
                    );
                }
                self.execute_create_multipart(
                    partition, bucket_id, bucket, key, path, headers, conn_info, now_ns,
                )
            }
            Operation::UploadPart => {
                self.execute_upload_part(bucket, key, path, query_map, headers, conn_info, &body)
            }
            Operation::CompleteMultipartUpload => {
                self.execute_complete_multipart(
                    partition, assign, peer_addrs, bucket_id, bucket, key, path, query_map,
                    conn_info, &body, now_ns, now_ms,
                )
                .await
            }
            Operation::AbortMultipartUpload => {
                self.execute_abort_multipart(path, query_map)
            }
            Operation::ListParts => self.execute_list_parts(bucket, key, path, query_map),
            Operation::GetObjectAttributes => {
                self.execute_local_get_attributes(partition, bucket_id, key, path, query_map)
            }
            _ => s3_err(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "Operation not implemented in cluster mode.",
                path,
            ),
        }
    }

    fn make_live_lease_checker(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
    ) -> impl Fn() -> Result<(), ReplicationError> + Send + Sync + 'static {
        let clock = Arc::clone(&self.clock);
        let guard = Arc::clone(&self.clock_guard);
        let sm = self.node.state_machine().clone();
        let self_id = self.node.node_id();
        let lease_expires_ms = assign.lease_expires_ms;
        let epoch = assign.epoch;

        move || -> Result<(), ReplicationError> {
            let (ns, frozen) = guard.sample(clock.as_ref());
            let cur_ms = ns / 1_000_000;
            // Finding #8: verify live Raft state machine still holds leadership at `epoch`
            // (catches mid-write `TransferLease` / `ReleaseLease` / failover before commit!).
            let live_snap = sm.latest_snapshot();
            let mut eff_expires = lease_expires_ms;
            if let Some(live) = live_snap.partitions.get(&partition) {
                if live.leader != Some(self_id) || live.epoch != epoch {
                    return Err(ReplicationError::LeaseExpired {
                        partition,
                        epoch,
                        now_ms: cur_ms,
                        lease_expires_ms: live.lease_expires_ms,
                    });
                }
                eff_expires = live.lease_expires_ms;
            }
            if frozen || cur_ms >= eff_expires {
                return Err(ReplicationError::LeaseExpired {
                    partition,
                    epoch,
                    now_ms: cur_ms,
                    lease_expires_ms: eff_expires,
                });
            }
            Ok(())
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn replicate_spec_on_leader(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        spec: ReplicatedNeedleSpec,
        payload: Bytes,
        now_ms: u64,
    ) -> Result<u64, Response<ResponseBody>> {
        let durability = self.durability_for_bucket(u32::from(bucket_id));
        let check_lease = self.make_live_lease_checker(partition, assign);

        match replicate_needle_with_quorum(
            self.node.node_id(),
            self.node.replica_store(),
            assign,
            peer_addrs,
            spec,
            payload,
            durability,
            now_ms,
            false,
            self.node.router().rpc_auth(),
            check_lease,
        )
        .await
        {
            Ok(receipt) => Ok(receipt.seq),
            Err(ReplicationError::PreconditionFailed { reason, .. }) => {
                Err(s3_err(StatusCode::PRECONDITION_FAILED, "PreconditionFailed", &reason, "/"))
            }
            Err(e) => Err(s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                &e.to_string(),
                "/",
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_put(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        _bucket: &str,
        key: &str,
        path: &str,
        headers: &HeaderMap,
        payload: Bytes,
        conn_info: crate::reactor::ConnectionInfo,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;

        // Verify Content-MD5 if supplied (payload was already SigV4/aws-chunked verified at ingress/leader).
        let md5_bytes: [u8; 16] = Md5::digest(&payload).into();
        if let Some(hdr_md5) = headers.get("content-md5").and_then(|v| v.to_str().ok()) {
            let expected = base64_encode(&md5_bytes);
            if hdr_md5.trim() != expected {
                return s3_err(
                    StatusCode::BAD_REQUEST,
                    "BadDigest",
                    "The Content-MD5 you specified did not match what we received.",
                    path,
                );
            }
        }

        // Preconditions: If-None-Match: * and If-Match.
        let if_none_match = headers
            .get("if-none-match")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.trim() == "*");
        let if_match = headers
            .get("if-match")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim().trim_matches('"').to_string());
        if if_none_match || if_match.is_some() {
            let check = self
                .node
                .replica_store()
                .with_partition_mut(partition, |st| {
                    st.check_precondition(bucket_id, key, if_none_match, if_match.as_deref())
                });
            match check {
                Ok(Ok(())) => {}
                Ok(Err(reason)) => {
                    return s3_err(
                        StatusCode::PRECONDITION_FAILED,
                        "PreconditionFailed",
                        &reason,
                        path,
                    );
                }
                Err(e) => {
                    return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                }
            }
        }

        // Parse & validate SSE write headers fail-closed BEFORE building attrs (#897 Finding #3).
        let write_sse = match parse_write_sse_request(headers) {
            Ok(req) => req,
            Err(e) => return sse_header_err(e, path, false),
        };
        if matches!(write_sse, WriteSseRequest::SseC(_))
            && !conn_info.tls
            && !conn_info.allow_ssec_over_http
        {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.",
                path,
            );
        }

        // Build Attrs (content-type, user-meta, tagging, object lock, SSE).
        let mut attrs = Attrs::new();
        if let Some(ct) = headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_CONTENT_TYPE, ct.as_bytes());
        }
        if let Some(v) = headers.get(CACHE_CONTROL).and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_CACHE_CONTROL, v.as_bytes());
        }
        if let Some(v) = headers.get(CONTENT_DISPOSITION).and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_CONTENT_DISPOSITION, v.as_bytes());
        }
        if let Some(v) = headers.get(CONTENT_ENCODING).and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_CONTENT_ENCODING, v.as_bytes());
        }
        if let Some(v) = headers.get(CONTENT_LANGUAGE).and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_CONTENT_LANGUAGE, v.as_bytes());
        }
        if let Some(v) = headers.get(EXPIRES).and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_EXPIRES, v.as_bytes());
        }
        if let Some(v) = headers.get("x-amz-storage-class").and_then(|v| v.to_str().ok()) {
            attrs.set(TAG_STORAGE_CLASS, v.as_bytes());
        }
        let mut user_meta: BTreeMap<String, String> = BTreeMap::new();
        for (k, v) in headers {
            if let Some(suffix) = k.as_str().strip_prefix("x-amz-meta-") {
                if let Ok(vs) = v.to_str() {
                    user_meta.insert(suffix.to_ascii_lowercase(), vs.to_string());
                }
            }
        }
        if !user_meta.is_empty() {
            attrs.set_user_meta(user_meta.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        }
        if let Some(tag_hdr) = headers.get("x-amz-tagging").and_then(|v| v.to_str().ok()) {
            match crate::tagging::parse_tagging_header(tag_hdr) {
                Ok(ts) => {
                    attrs.set(TAG_TAGGING, &encode_tags(&ts));
                }
                Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
            }
        }

        // Object lock headers + bucket default retention.
        let bcfg = self
            .state
            .bucket_config_reader
            .load_bucket(u32::from(bucket_id));
        let lock_cfg = bcfg
            .as_ref()
            .and_then(|c| c.get(ConfigKind::ObjectLock))
            .and_then(|p| p.parsed.as_ref())
            .and_then(|a| a.downcast_ref::<crate::object_lock::LockConfiguration>());
        let req_lock = match crate::object_lock::lock_headers(headers) {
            Ok(l) => l,
            Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
        };
        if (req_lock.retention.is_some() || req_lock.legal_hold.is_some()) && lock_cfg.is_none() {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Bucket is missing Object Lock Configuration.",
                path,
            );
        }
        let now_sec = now_ns / 1_000_000_000;
        let eff_retention = req_lock.retention.or_else(|| {
            lock_cfg
                .and_then(|lc| lc.default_retention)
                .map(|def| crate::object_lock::compute_default_retention(def, now_sec))
        });
        if let Some(ret) = eff_retention {
            if let Err(r) = lock_step_with_clock(
                crate::fsm::Lock::default(),
                LockEvent::PutRetention {
                    mode: ret.mode,
                    until: ret.retain_until_epoch,
                    bypass_governance: false,
                },
                now_sec,
                self.clock_guard.is_frozen(),
            ) {
                return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
            }
            attrs.set_retention(Some(&ret));
        }
        if let Some(lh) = req_lock.legal_hold {
            attrs.set_legal_hold(lh);
        }

        // Determine versioning & effective version_id BEFORE AWE2/TAG_SSE v3 encryption so AAD
        // binds the exact committed `(bucket_id, key, version_id)` (#881, #897 Finding #3).
        let versioning = bcfg
            .as_ref()
            .map(|c| c.versioning)
            .unwrap_or(Versioning::Unset);
        let mut needle_flags = FLAG_ACTIVE;
        let created_at_ns = match versioning {
            Versioning::Enabled => {
                needle_flags |= FLAG_VERSIONED;
                self.node
                    .replica_store()
                    .with_partition_mut(partition, |st| st.next_version_ts(bucket_id, key, now_ns))
                    .unwrap_or(now_ns)
            }
            Versioning::Suspended => {
                needle_flags |= FLAG_VERSIONED | FLAG_NULL_ID;
                now_ns
            }
            Versioning::Unset => now_ns,
        };
        let effective_vid = if versioning == Versioning::Enabled {
            created_at_ns
        } else {
            0
        };

        // Resolve fail-closed SSE (SSE-C, SSE-S3, SSE-KMS, or bucket default encryption) with AWE2/v3.
        let bucket_default_sse = self.bucket_default_encryption(bucket_id);
        let sse_ctx = SseObjectContext {
            bucket_id: u32::from(bucket_id),
            key,
            version_id: effective_vid,
        };
        let logical_size = payload.len() as u64;
        let resolved_sse = match resolve_write_sse_v3(
            &write_sse,
            bucket_default_sse.as_ref(),
            self.state.sse_master_key.as_deref(),
            self.state.sse_kms_store.as_deref(),
            &sse_ctx,
            false,
            false,
            logical_size,
        ) {
            Ok(pair) => pair,
            Err(e) => return sse_header_err(e, path, false),
        };

        let (stored_payload, etag_raw, sse_resp_headers) = match resolved_sse {
            Some((sse_attr, dek)) => {
                let (ct, ct_tag) = match encrypt_full_awe2(
                    &dek,
                    &sse_ctx,
                    sse_attr.nonce_prefix_v3(),
                    0,
                    &payload,
                ) {
                    Ok(pair) => pair,
                    Err(e) => {
                        return s3_err(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "InternalError",
                            &e.to_string(),
                            path,
                        );
                    }
                };
                attrs.set(TAG_SSE, &sse_attr.encode());
                let etag_bytes = if sse_attr.uses_opaque_etag() {
                    ct_tag
                } else {
                    md5_bytes
                };
                let hdrs = sse_attr.response_headers();
                (Bytes::from(ct), etag_bytes, hdrs)
            }
            None => (payload, md5_bytes, Vec::new()),
        };

        let attrs_raw = if attrs.is_empty() {
            Vec::new()
        } else {
            match attrs.encode() {
                Ok(b) => b,
                Err(e) => {
                    return s3_err(
                        StatusCode::BAD_REQUEST,
                        "MetadataTooLarge",
                        &format!("{e:?}"),
                        path,
                    );
                }
            }
        };
        if !attrs_raw.is_empty() {
            needle_flags |= FLAG_ATTRS;
        }

        let (etag_hi, etag_lo) = crate::ops::md5_halves(&etag_raw);
        let payload_crc = crc32c::crc32c(&stored_payload);
        let spec = ReplicatedNeedleSpec::new(
            ReplRecordKind::Put,
            bucket_id,
            key.to_string(),
            needle_flags,
            created_at_ns,
            0,
            etag_hi,
            etag_lo,
            logical_size,
            attrs_raw,
            payload_crc,
        );

        if let Err(resp) = self
            .replicate_spec_on_leader(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                spec,
                stored_payload,
                now_ms,
            )
            .await
        {
            return resp;
        }

        let etag_hex = format!("{etag_hi:016x}{etag_lo:016x}");
        let mut builder = Response::builder()
            .status(StatusCode::OK)
            .header(ETAG, format!("\"{etag_hex}\""));
        if versioning == Versioning::Enabled {
            builder = builder.header("x-amz-version-id", id_string(created_at_ns));
        } else if versioning == Versioning::Suspended {
            builder = builder.header("x-amz-version-id", "null");
        }
        for (hk, hv) in sse_resp_headers {
            builder = builder.header(hk, hv);
        }
        builder.body(empty_body()).unwrap_or_else(|_| internal_err(path))
    }

    fn bucket_default_encryption(&self, bucket_id: u16) -> Option<BucketEncryptionConfig> {
        let bcfg = self
            .state
            .bucket_config_reader
            .load_bucket(u32::from(bucket_id))?;
        let raw = bcfg.get(ConfigKind::Encryption)?.raw.as_ref();
        let xml = std::str::from_utf8(raw).ok()?;
        crate::sse::parse_bucket_encryption_xml(xml).ok()
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_get_or_head(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        _bucket: &str,
        key: &str,
        path: &str,
        headers: &HeaderMap,
        query_map: &std::collections::HashMap<String, String>,
        is_head: bool,
        follower_read: bool,
        conn_info: crate::reactor::ConnectionInfo,
        is_copy_source: bool,
    ) -> Response<ResponseBody> {
        let req_vid = match query_map
            .get("versionid")
            .or_else(|| query_map.get("versionId"))
        {
            Some(s) => match parse_id(s) {
                Some(id) => Some(id),
                None => {
                    return s3_err(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "Invalid version id specified",
                        path,
                    );
                }
            },
            None => None,
        };

        let read_sse_key = if is_copy_source {
            match parse_copy_source_sse_c(headers) {
                Ok(k) => k,
                Err(e) => return sse_header_err(e, path, is_head),
            }
        } else {
            match parse_read_sse_headers(headers) {
                Ok(k) => k,
                Err(e) => return sse_header_err(e, path, is_head),
            }
        };
        if read_sse_key.is_some()
            && !conn_info.tls
            && !conn_info.allow_ssec_over_http
        {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.",
                path,
            );
        }

        let info = match self
            .node
            .replica_store()
            .read_s3_object_info(partition, bucket_id, key, req_vid)
        {
            Ok(Some(i)) => i,
            Ok(None) => {
                if req_vid.is_some() {
                    return s3_err(
                        StatusCode::NOT_FOUND,
                        "NoSuchVersion",
                        "The specified version does not exist.",
                        path,
                    );
                }
                return s3_err(
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "The specified key does not exist.",
                    path,
                );
            }
            Err(e) => {
                return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
            }
        };

        if info.is_delete_marker {
            let mut b = Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .header("x-amz-delete-marker", "true")
                .header("x-amz-version-id", id_string(info.version_id));
            if req_vid.is_none() {
                b = Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header("x-amz-delete-marker", "true")
                    .header("x-amz-version-id", id_string(info.version_id));
            }
            return b
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(s3_error_xml(
                    "NoSuchKey",
                    "The specified key does not exist.",
                    path,
                    "req-dm",
                ))))
                .unwrap_or_else(|_| internal_err(path));
        }

        let sse_attr = match info.attrs.get(TAG_SSE) {
            Some(raw) => match SseAttr::decode(raw) {
                Ok(a) => Some(a),
                Err(_) => {
                    return s3_err(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "InternalError",
                        "Corrupt object SSE metadata.",
                        path,
                    );
                }
            },
            None => None,
        };

        // Fail-closed SSE-C / SSE-S3 / SSE-KMS key verification BEFORE preconditions, HEAD, or payload read!
        let sse_ctx = SseObjectContext {
            bucket_id: u32::from(bucket_id),
            key,
            version_id: info.version_id,
        };
        let sse_dek = match authorize_read_sse_with_context(
            sse_attr.as_ref(),
            read_sse_key.as_ref(),
            self.state.sse_master_key.as_deref(),
            self.state.sse_kms_store.as_deref(),
            &sse_ctx,
        ) {
            Ok(dek) => dek,
            Err(e) => return sse_header_err(e, path, is_head),
        };

        let etag_hex = format_etag(info.etag_hi, info.etag_lo, Some(&info.attrs));
        let quoted_etag = format!("\"{etag_hex}\"");

        // Conditional GET/HEAD headers.
        if let Some(im) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
            let cleaned = im.trim().trim_matches('"');
            if cleaned != "*" && cleaned != etag_hex {
                return s3_err(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                    path,
                );
            }
        }
        if let Some(inm) = headers.get("if-none-match").and_then(|v| v.to_str().ok()) {
            let cleaned = inm.trim().trim_matches('"');
            if cleaned == "*" || cleaned == etag_hex {
                return Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header(ETAG, quoted_etag)
                    .body(empty_body())
                    .unwrap_or_else(|_| internal_err(path));
            }
        }

        let mut builder = Response::builder()
            .header(ETAG, quoted_etag)
            .header(LAST_MODIFIED, http_date_from_ns(info.created_at_ns))
            .header("accept-ranges", "bytes");
        if follower_read {
            builder = builder.header("x-awanfs-served-by", "follower");
        }
        if let Some(ct) = info.attrs.content_type() {
            builder = builder.header(CONTENT_TYPE, ct);
        } else {
            builder = builder.header(CONTENT_TYPE, "application/octet-stream");
        }
        if let Some(v) = info.attrs.get(TAG_CACHE_CONTROL).and_then(|b| std::str::from_utf8(b).ok()) {
            builder = builder.header(CACHE_CONTROL, v);
        }
        if let Some(v) = info.attrs.get(TAG_CONTENT_DISPOSITION).and_then(|b| std::str::from_utf8(b).ok()) {
            builder = builder.header(CONTENT_DISPOSITION, v);
        }
        if let Some(v) = info.attrs.get(TAG_CONTENT_ENCODING).and_then(|b| std::str::from_utf8(b).ok()) {
            builder = builder.header(CONTENT_ENCODING, v);
        }
        if let Some(v) = info.attrs.get(TAG_CONTENT_LANGUAGE).and_then(|b| std::str::from_utf8(b).ok()) {
            builder = builder.header(CONTENT_LANGUAGE, v);
        }
        if let Some(v) = info.attrs.get(TAG_EXPIRES).and_then(|b| std::str::from_utf8(b).ok()) {
            builder = builder.header(EXPIRES, v);
        }
        for (mk, mv) in info.attrs.user_meta() {
            builder = builder.header(format!("x-amz-meta-{mk}"), mv);
        }
        let tag_count = info.attrs.tag_count();
        if tag_count > 0 {
            builder = builder.header("x-amz-tagging-count", tag_count.to_string());
        }
        if let Ok(Some(ret)) = info.attrs.retention() {
            let mode_str = match ret.mode {
                crate::fsm::RetentionMode::Governance => "GOVERNANCE",
                crate::fsm::RetentionMode::Compliance => "COMPLIANCE",
            };
            builder = builder
                .header("x-amz-object-lock-mode", mode_str)
                .header("x-amz-object-lock-retain-until-date", ret.retain_until_date);
        }
        if let Ok(Some(lh)) = info.attrs.legal_hold() {
            builder = builder.header("x-amz-object-lock-legal-hold", if lh { "ON" } else { "OFF" });
        }
        if let Some(ref sa) = sse_attr {
            for (hk, hv) in sa.response_headers() {
                builder = builder.header(hk, hv);
            }
        }
        if info.flags & FLAG_VERSIONED != 0 {
            builder = builder.header("x-amz-version-id", id_string(info.version_id));
        }

        if is_head {
            return builder
                .status(StatusCode::OK)
                .header(CONTENT_LENGTH, info.logical_size.to_string())
                .body(empty_body())
                .unwrap_or_else(|_| internal_err(path));
        }

        // Byte range handling.
        if let Some(range_hdr) = headers.get(RANGE).and_then(|v| v.to_str().ok()) {
            match parse_range_header(range_hdr, info.logical_size) {
                Ok(Some(br)) => {
                    let len = br.end.saturating_sub(br.start).saturating_add(1);
                    let slice = if let Some(ref sa) = sse_attr {
                        let full = match self.read_and_decrypt_payload(
                            partition,
                            bucket_id,
                            &info,
                            Some((sa, sse_dek.as_ref(), &sse_ctx)),
                        ) {
                            Ok(b) => b,
                            Err(resp) => return resp,
                        };
                        full.slice(br.start as usize..(br.end as usize + 1))
                    } else {
                        match self.node.replica_store().read_s3_payload_range(
                            partition,
                            bucket_id,
                            info.vol_offset,
                            br.start,
                            len,
                        ) {
                            Ok(b) => b,
                            Err(e) => {
                                return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                            }
                        }
                    };
                    return builder
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(CONTENT_LENGTH, slice.len().to_string())
                        .header(
                            CONTENT_RANGE,
                            format!("bytes {}-{}/{}", br.start, br.end, info.logical_size),
                        )
                        .body(full_body(slice))
                        .unwrap_or_else(|_| internal_err(path));
                }
                Ok(None) => {}
                Err(()) => {
                    return s3_err(
                        StatusCode::RANGE_NOT_SATISFIABLE,
                        "InvalidRange",
                        "The requested range is not satisfiable",
                        path,
                    );
                }
            }
        }

        let sse_bundle = sse_attr.as_ref().map(|sa| (sa, sse_dek.as_ref(), &sse_ctx));
        let data = match self.read_and_decrypt_payload(partition, bucket_id, &info, sse_bundle) {
            Ok(b) => b,
            Err(resp) => return resp,
        };
        builder
            .status(StatusCode::OK)
            .header(CONTENT_LENGTH, data.len().to_string())
            .body(full_body(data))
            .unwrap_or_else(|_| internal_err(path))
    }

    fn read_and_decrypt_payload(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        info: &PartitionObjectInfo,
        sse_info: Option<(&SseAttr, Option<&crate::sse::SseDek>, &SseObjectContext<'_>)>,
    ) -> Result<Bytes, Response<ResponseBody>> {
        let raw = self
            .node
            .replica_store()
            .read_s3_payload(partition, bucket_id, info.vol_offset)
            .map_err(|e| s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), "/"))?;
        let Some((sa, dek_opt, ctx)) = sse_info else {
            return Ok(raw);
        };
        let Some(dek) = dek_opt else {
            return Err(s3_err(
                StatusCode::INTERNAL_SERVER_ERROR,
                "InternalError",
                "Missing authorized decryption key for encrypted object.",
                "/",
            ));
        };
        match sa.format() {
            SseFormat::V3Awe2 => decrypt_full_awe2(
                dek,
                ctx,
                Some(sa.nonce_prefix_v3()),
                0,
                sa.plaintext_size(),
                &raw,
            )
            .map(Bytes::from)
            .map_err(|e| s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), "/")),
            SseFormat::LegacyAwe1 => decrypt_full(
                dek,
                Some(sa.nonce_prefix()),
                0,
                sa.plaintext_size(),
                &raw,
            )
            .map(Bytes::from)
            .map_err(|e| s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), "/")),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_delete(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        key: &str,
        path: &str,
        headers: &HeaderMap,
        query_map: &std::collections::HashMap<String, String>,
        bypass_governance: bool,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;

        let req_vid = match query_map
            .get("versionid")
            .or_else(|| query_map.get("versionId"))
        {
            Some(s) => match parse_id(s) {
                Some(id) => Some(id),
                None => {
                    return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Invalid versionId", path);
                }
            },
            None => None,
        };

        // Conditional If-Match delete check.
        if let Some(im) = headers.get("if-match").and_then(|v| v.to_str().ok()) {
            let cleaned = im.trim().trim_matches('"');
            if cleaned != "*" {
                let check = self
                    .node
                    .replica_store()
                    .with_partition_mut(partition, |st| {
                        st.check_precondition(bucket_id, key, false, Some(cleaned))
                    });
                if !matches!(check, Ok(Ok(()))) {
                    return s3_err(
                        StatusCode::PRECONDITION_FAILED,
                        "PreconditionFailed",
                        "If-Match precondition failed on DeleteObject.",
                        path,
                    );
                }
            }
        }

        // Permanent version delete (?versionId=...) enforces Object Lock via fsm::Lock::may_delete_with_clock!
        if let Some(target_vid) = req_vid {
            if let Ok(Some(info)) = self
                .node
                .replica_store()
                .read_s3_object_info(partition, bucket_id, key, Some(target_vid))
            {
                if !info.is_delete_marker {
                    let ls = info.attrs.lock_state().unwrap_or_default();
                    let clock_frozen = self.clock_guard.is_frozen();
                    let now_sec = now_ns / 1_000_000_000;
                    if let Err(r) = ls.may_delete_with_clock(now_sec, bypass_governance, clock_frozen) {
                        return s3_err(StatusCode::FORBIDDEN, r.code, r.why, path);
                    }
                }
            }
            let payload = Bytes::copy_from_slice(&target_vid.to_le_bytes());
            let spec = ReplicatedNeedleSpec::new(
                ReplRecordKind::Delete,
                bucket_id,
                key.to_string(),
                FLAG_VERSION_DELETE,
                now_ns,
                target_vid,
                0,
                0,
                0,
                Vec::new(),
                crc32c::crc32c(&payload),
            );
            if let Err(resp) = self
                .replicate_spec_on_leader(partition, assign, peer_addrs, bucket_id, spec, payload, now_ms)
                .await
            {
                return resp;
            }
            return Response::builder()
                .status(StatusCode::NO_CONTENT)
                .header("x-amz-version-id", id_string(target_vid))
                .body(empty_body())
                .unwrap_or_else(|_| internal_err(path));
        }

        let versioning = self
            .state
            .bucket_config_reader
            .load_bucket(u32::from(bucket_id))
            .map(|c| c.versioning)
            .unwrap_or(Versioning::Unset);

        let (flags, created_at_ns, dm_vid) = match versioning {
            Versioning::Enabled => {
                let ts = self
                    .node
                    .replica_store()
                    .with_partition_mut(partition, |st| st.next_version_ts(bucket_id, key, now_ns))
                    .unwrap_or(now_ns);
                (FLAG_TOMBSTONE | FLAG_VERSIONED, ts, Some(id_string(ts)))
            }
            Versioning::Suspended => (
                FLAG_TOMBSTONE | FLAG_VERSIONED | FLAG_NULL_ID,
                now_ns,
                Some("null".to_string()),
            ),
            Versioning::Unset => (FLAG_TOMBSTONE, now_ns, None),
        };

        let spec = ReplicatedNeedleSpec::new(
            ReplRecordKind::Delete,
            bucket_id,
            key.to_string(),
            flags,
            created_at_ns,
            0,
            0,
            0,
            0,
            Vec::new(),
            crc32c::crc32c(&[]),
        );
        if let Err(resp) = self
            .replicate_spec_on_leader(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                spec,
                Bytes::new(),
                now_ms,
            )
            .await
        {
            return resp;
        }

        let mut b = Response::builder().status(StatusCode::NO_CONTENT);
        if let Some(vid) = dm_vid {
            b = b
                .header("x-amz-delete-marker", "true")
                .header("x-amz-version-id", vid);
        }
        b.body(empty_body()).unwrap_or_else(|_| internal_err(path))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_copy(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        dest_bucket_id: u16,
        dest_bucket: &str,
        dest_key: &str,
        path: &str,
        headers: &HeaderMap,
        conn_info: crate::reactor::ConnectionInfo,
        now_ns: u64,
        now_ms: u64,
        hop: u8,
    ) -> Response<ResponseBody> {
        let Some(raw_src) = headers.get("x-amz-copy-source").and_then(|v| v.to_str().ok()) else {
            return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Missing x-amz-copy-source", path);
        };
        let (src_bucket, src_key, src_vid) = match parse_copy_source(raw_src) {
            Some(t) => t,
            None => {
                return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Invalid x-amz-copy-source", path);
            }
        };
        let src_bid = match self.state.engine.read().lookup_bucket(&src_bucket) {
            Ok(id) => match u16::try_from(id) {
                Ok(v) => v,
                Err(_) => return no_such_bucket(path),
            },
            Err(_) => return no_such_bucket(path),
        };

        // Fetch source object directly from its partition leader using typed
        // `InternalForwardKind::CopySourceFetch` (ingress already authorized `s3:GetObject` on source!).
        let mut qm = std::collections::HashMap::new();
        let src_uri_str = match src_vid {
            Some(ref v) => {
                qm.insert("versionid".to_string(), v.clone());
                qm.insert("versionId".to_string(), v.clone());
                format!("/{src_bucket}/{}?versionId={}", percent_encode_path(&src_key), percent_encode_query(v))
            }
            None => format!("/{src_bucket}/{}", percent_encode_path(&src_key)),
        };
        let mut fetch_headers = HeaderMap::new();
        for (k, v) in headers {
            let ks = k.as_str();
            if ks.starts_with("x-amz-copy-source-server-side-encryption-customer-") {
                fetch_headers.insert(k.clone(), v.clone());
            }
        }

        let snap = self.node.read_state().await;
        let num_parts = snap.partitions.len() as u32;
        if num_parts == 0 {
            return s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "Cluster partition map is not yet initialized.",
                path,
            );
        }
        let src_part = partition_for_key(&src_bucket, &src_key, num_parts);
        let Some(src_leader) = snap.partitions.get(&src_part).and_then(|a| a.leader) else {
            return s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                "Source partition has no active leader.",
                path,
            );
        };
        let src_resp = if src_leader == self.node.node_id() {
            self.execute_local_get_or_head(
                src_part,
                src_bid,
                &src_bucket,
                &src_key,
                &src_uri_str,
                &fetch_headers,
                &qm,
                false,
                false,
                conn_info,
                true,
            )
            .await
        } else {
            let Some(src_addr) = snap.nodes.get(&src_leader).map(|n| n.addr.clone()) else {
                return s3_err(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "ServiceUnavailable",
                    "Missing peer address for source partition leader.",
                    path,
                );
            };
            let meta = ForwardMeta {
                protocol_version: CLUSTER_PROTOCOL_VERSION,
                hop: hop.saturating_add(1),
                method: "GET".to_string(),
                uri: src_uri_str.clone(),
                headers: fetch_headers
                    .iter()
                    .filter_map(|(k, v)| v.to_str().ok().map(|vs| (k.as_str().to_string(), vs.to_string())))
                    .collect(),
                content_length: Some(0),
                remote_addr: "127.0.0.1:0".to_string(),
                now_ms: self.clock.now_ns() / 1_000_000,
                durability: None,
                is_internal_cluster_op: false,
                internal_dispatch: Some(InternalForwardKind::CopySourceFetch),
                ingress_tls: conn_info.tls,
                ingress_allow_ssec_over_http: conn_info.allow_ssec_over_http,
            };
            match send_forward_stream_with_auth(
                &src_addr,
                &meta,
                Bytes::new(),
                self.node.router().rpc_auth(),
            )
            .await
            {
                Ok((rmeta, rbody)) => {
                    let mut b = Response::builder().status(
                        StatusCode::from_u16(rmeta.status)
                            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                    );
                    for (k, v) in rmeta.headers {
                        b = b.header(k, v);
                    }
                    b.body(full_body(rbody)).unwrap_or_else(|_| internal_err(path))
                }
                Err(e) => {
                    return s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e, path);
                }
            }
        };
        if !src_resp.status().is_success() {
            return src_resp;
        }
        let src_headers = src_resp.headers().clone();
        let src_bytes = match src_resp.into_body().collect().await {
            Ok(c) => c.to_bytes(),
            Err(_) => return internal_err(path),
        };

        // Assemble destination headers honoring x-amz-metadata-directive.
        let mut put_headers = headers.clone();
        let replace_meta = headers
            .get("x-amz-metadata-directive")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.eq_ignore_ascii_case("REPLACE"));
        if !replace_meta {
            for (k, v) in &src_headers {
                let ks = k.as_str();
                if ks == "content-type"
                    || ks == "cache-control"
                    || ks == "content-disposition"
                    || ks == "content-encoding"
                    || ks == "content-language"
                    || ks == "expires"
                    || ks.starts_with("x-amz-meta-")
                {
                    put_headers.entry(k.clone()).or_insert_with(|| v.clone());
                }
            }
        }
        put_headers.remove("x-amz-copy-source");
        put_headers.remove("x-amz-content-sha256");
        put_headers.remove("content-md5");

        let put_resp = self
            .execute_local_put(
                partition,
                assign,
                peer_addrs,
                dest_bucket_id,
                dest_bucket,
                dest_key,
                path,
                &put_headers,
                src_bytes,
                conn_info,
                now_ns,
                now_ms,
            )
            .await;
        if !put_resp.status().is_success() {
            return put_resp;
        }
        let etag = put_resp
            .headers()
            .get(ETAG)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("\"\"")
            .to_string();
        let ver_hdr = put_resp
            .headers()
            .get("x-amz-version-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><LastModified>{}</LastModified><ETag>{}</ETag></CopyObjectResult>",
            iso8601(now_ns),
            xml_escape(&etag)
        );
        let mut b = Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml");
        if let Some(vid) = ver_hdr {
            b = b.header("x-amz-version-id", vid);
        }
        b.body(full_body(Bytes::from(xml)))
            .unwrap_or_else(|_| internal_err(path))
    }

    // -----------------------------------------------------------------------
    // 0x200 AttrUpdate mutations (Tagging, Retention, LegalHold, ACL)
    // -----------------------------------------------------------------------

    fn resolve_target_object(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Result<PartitionObjectInfo, Response<ResponseBody>> {
        let req_vid = match query_map
            .get("versionid")
            .or_else(|| query_map.get("versionId"))
        {
            Some(s) => match parse_id(s) {
                Some(id) => Some(id),
                None => {
                    return Err(s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Invalid versionId", path));
                }
            },
            None => None,
        };
        match self
            .node
            .replica_store()
            .read_s3_object_info(partition, bucket_id, key, req_vid)
        {
            Ok(Some(i)) if !i.is_delete_marker => Ok(i),
            Ok(_) => Err(s3_err(StatusCode::NOT_FOUND, "NoSuchKey", "Object not found", path)),
            Err(e) => Err(s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn replicate_attr_update(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        key: &str,
        target_version_id: u64,
        delta_attrs: &Attrs,
        now_ns: u64,
        now_ms: u64,
    ) -> Result<(), Response<ResponseBody>> {
        let encoded_attrs = delta_attrs
            .encode()
            .map_err(|e| s3_err(StatusCode::BAD_REQUEST, "MetadataTooLarge", &format!("{e:?}"), "/"))?;
        let mut payload = Vec::with_capacity(8 + encoded_attrs.len());
        payload.extend_from_slice(&target_version_id.to_le_bytes());
        payload.extend_from_slice(&encoded_attrs);
        let payload_crc = crc32c::crc32c(&payload);
        let spec = ReplicatedNeedleSpec::new(
            ReplRecordKind::AttrUpdate,
            bucket_id,
            key.to_string(),
            FLAG_ATTR_UPDATE,
            now_ns,
            target_version_id,
            0,
            0,
            0,
            Vec::new(),
            payload_crc,
        );
        self.replicate_spec_on_leader(
            partition,
            assign,
            peer_addrs,
            bucket_id,
            spec,
            Bytes::from(payload),
            now_ms,
        )
        .await?;
        Ok(())
    }

    fn execute_local_get_tagging(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let ts = info.attrs.tag_set().unwrap_or_default();
        xml_resp(StatusCode::OK, crate::tagging::tagging_xml(&ts))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_mutate_tagging(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
        is_delete: bool,
        body: &Bytes,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let ts = if is_delete {
            crate::tagging::TagSet::default()
        } else {
            let Ok(s) = std::str::from_utf8(body) else {
                return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8", path);
            };
            match crate::tagging::parse_tagging_xml(s, crate::tagging::Scope::Object) {
                Ok(t) => t,
                Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
            }
        };
        let mut delta = Attrs::new();
        delta.set(TAG_TAGGING, &encode_tags(&ts));
        if let Err(r) = self
            .replicate_attr_update(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                key,
                info.version_id,
                &delta,
                now_ns,
                now_ms,
            )
            .await
        {
            return r;
        }
        let status = if is_delete {
            StatusCode::NO_CONTENT
        } else {
            StatusCode::OK
        };
        Response::builder()
            .status(status)
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    fn execute_local_get_retention(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let Some(ret) = info.attrs.retention().ok().flatten() else {
            return s3_err(
                StatusCode::NOT_FOUND,
                "NoSuchObjectLockConfiguration",
                "The specified object does not have a Retention configuration.",
                path,
            );
        };
        xml_resp(StatusCode::OK, crate::object_lock::retention_xml(&ret))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_put_retention(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
        bypass_governance: bool,
        body: &Bytes,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let Ok(xml_s) = std::str::from_utf8(body) else {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8", path);
        };
        let requested = match crate::object_lock::parse_retention_or_clear(xml_s) {
            Ok(r) => r,
            Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
        };
        let cur = info.attrs.lock_state().unwrap_or_default();
        let now_sec = now_ns / 1_000_000_000;
        let clock_frozen = self.clock_guard.is_frozen();
        let ev = match requested {
            Some(ref ret) => LockEvent::PutRetention {
                mode: ret.mode,
                until: ret.retain_until_epoch,
                bypass_governance,
            },
            None => LockEvent::ClearRetention { bypass_governance },
        };
        if let Err(r) = lock_step_with_clock(cur, ev, now_sec, clock_frozen) {
            let st = if r.code == "AccessDenied" {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_REQUEST
            };
            return s3_err(st, r.code, r.why, path);
        }
        let mut delta = Attrs::new();
        delta.set_retention(requested.as_ref());
        if let Err(r) = self
            .replicate_attr_update(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                key,
                info.version_id,
                &delta,
                now_ns,
                now_ms,
            )
            .await
        {
            return r;
        }
        Response::builder()
            .status(StatusCode::OK)
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    fn execute_local_get_legal_hold(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let on = info.attrs.legal_hold().ok().flatten().unwrap_or(false);
        xml_resp(StatusCode::OK, crate::object_lock::legal_hold_xml(on))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_put_legal_hold(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
        body: &Bytes,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let Ok(xml_s) = std::str::from_utf8(body) else {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8", path);
        };
        let on = match crate::object_lock::parse_legal_hold(xml_s) {
            Ok(b) => b,
            Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
        };
        let cur = info.attrs.lock_state().unwrap_or_default();
        let now_sec = now_ns / 1_000_000_000;
        let clock_frozen = self.clock_guard.is_frozen();
        if let Err(r) = lock_step_with_clock(cur, LockEvent::PutLegalHold { on }, now_sec, clock_frozen) {
            return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
        }
        let mut delta = Attrs::new();
        delta.set_legal_hold(on);
        if let Err(r) = self
            .replicate_attr_update(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                key,
                info.version_id,
                &delta,
                now_ns,
                now_ms,
            )
            .await
        {
            return r;
        }
        Response::builder()
            .status(StatusCode::OK)
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    fn execute_local_get_object_acl(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        if let Some(raw_acl) = info.attrs.get(TAG_ACL) {
            if let Ok(s) = std::str::from_utf8(raw_acl) {
                return xml_resp(StatusCode::OK, s.to_string());
            }
        }
        let owner = crate::iam::ROOT_ACCOUNT;
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><AccessControlPolicy xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>{owner}</ID><DisplayName>{owner}</DisplayName></Owner><AccessControlList><Grant><Grantee xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\" xsi:type=\"CanonicalUser\"><ID>{owner}</ID><DisplayName>{owner}</DisplayName></Grantee><Permission>FULL_CONTROL</Permission></Grant></AccessControlList></AccessControlPolicy>"
        );
        xml_resp(StatusCode::OK, xml)
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_local_put_object_acl(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        key: &str,
        path: &str,
        headers: &HeaderMap,
        query_map: &std::collections::HashMap<String, String>,
        body: &Bytes,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        // Finding #8: validate object ACL XML or canned `x-amz-acl` header before persisting.
        let acl_bytes: Vec<u8> = if !body.is_empty() {
            if body.len() > 64 * 1024 {
                return s3_err(StatusCode::BAD_REQUEST, "MalformedACLError", "ACL body exceeds 64 KiB.", path);
            }
            let Ok(xml) = std::str::from_utf8(body) else {
                return s3_err(StatusCode::BAD_REQUEST, "MalformedACLError", "Invalid UTF-8 ACL XML.", path);
            };
            if let Err(r) = crate::acl::parse_acl_xml_structural(xml) {
                return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
            }
            body.to_vec()
        } else if let Some(canned_raw) = headers.get("x-amz-acl").and_then(|v| v.to_str().ok()) {
            let canned = match crate::acl::parse_canned_acl(canned_raw.trim()) {
                Ok(c) => c,
                Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
            };
            let owner_str = self
                .state
                .bucket_config_reader
                .load_bucket(u32::from(bucket_id))
                .map(|c| c.owner.clone())
                .unwrap_or_else(|| "root".to_string());
            let acl_owner = crate::acl::owner_for_account(&owner_str, None);
            let policy = canned.expand(&acl_owner, Some(&acl_owner));
            crate::acl::render_acl_xml(&policy).into_bytes()
        } else {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "MalformedACLError",
                "PutObjectAcl requires either an ACL XML body or an x-amz-acl header.",
                path,
            );
        };

        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let mut delta = Attrs::new();
        delta.set(TAG_ACL, &acl_bytes);
        if let Err(r) = self
            .replicate_attr_update(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                key,
                info.version_id,
                &delta,
                now_ns,
                now_ms,
            )
            .await
        {
            return r;
        }
        Response::builder()
            .status(StatusCode::OK)
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    fn execute_local_get_attributes(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let info = match self.resolve_target_object(partition, bucket_id, key, path, query_map) {
            Ok(i) => i,
            Err(r) => return r,
        };
        let etag = format_etag(info.etag_hi, info.etag_lo, Some(&info.attrs));
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><GetObjectAttributesResponse xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ETag>{etag}</ETag><ObjectSize>{}</ObjectSize><StorageClass>STANDARD</StorageClass></GetObjectAttributesResponse>",
            info.logical_size
        );
        xml_resp(StatusCode::OK, xml)
    }

    // -----------------------------------------------------------------------
    // Leader-local disk-staged multipart uploads (stream-flattened on Complete!)
    // -----------------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    fn execute_create_multipart(
        &self,
        partition: PartitionId,
        bucket_id: u16,
        bucket: &str,
        key: &str,
        path: &str,
        headers: &HeaderMap,
        conn_info: crate::reactor::ConnectionInfo,
        now_ns: u64,
    ) -> Response<ResponseBody> {
        let write_sse = match parse_write_sse_request(headers) {
            Ok(req) => req,
            Err(e) => return sse_header_err(e, path, false),
        };
        if matches!(write_sse, WriteSseRequest::SseC(_))
            && !conn_info.tls
            && !conn_info.allow_ssec_over_http
        {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.",
                path,
            );
        }
        let bucket_default_sse = self.bucket_default_encryption(bucket_id);
        let probe_ctx = SseObjectContext {
            bucket_id: u32::from(bucket_id),
            key,
            version_id: 0,
        };
        let probe_headers = match resolve_write_sse_v3(
            &write_sse,
            bucket_default_sse.as_ref(),
            self.state.sse_master_key.as_deref(),
            self.state.sse_kms_store.as_deref(),
            &probe_ctx,
            true,
            false,
            0,
        ) {
            Ok(Some((attr, _))) => attr.response_headers(),
            Ok(None) => Vec::new(),
            Err(e) => return sse_header_err(e, path, false),
        };

        let bcfg = self
            .state
            .bucket_config_reader
            .load_bucket(u32::from(bucket_id));
        let lock_cfg = bcfg
            .as_ref()
            .and_then(|c| c.get(ConfigKind::ObjectLock))
            .and_then(|p| p.parsed.as_ref())
            .and_then(|a| a.downcast_ref::<crate::object_lock::LockConfiguration>());
        let req_lock = match crate::object_lock::lock_headers(headers) {
            Ok(l) => l,
            Err(r) => return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path),
        };
        if (req_lock.retention.is_some() || req_lock.legal_hold.is_some()) && lock_cfg.is_none() {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Bucket is missing Object Lock Configuration.",
                path,
            );
        }

        let seq = CLUSTER_UPLOAD_SEQ.fetch_add(1, Ordering::Relaxed);
        let upload_id = format!("cu-{}-{}-{seq}", self.node.node_id(), partition);
        let staging_base = match self
            .node
            .replica_store()
            .with_partition_mut(partition, |st| st.staging_dir())
        {
            Ok(d) => d.join(&upload_id),
            Err(e) => {
                return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
            }
        };
        if let Err(e) = std::fs::create_dir_all(&staging_base) {
            return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
        }
        let mut user_meta = Vec::new();
        for (k, v) in headers {
            if let Some(suf) = k.as_str().strip_prefix("x-amz-meta-") {
                if let Ok(vs) = v.to_str() {
                    user_meta.push((suf.to_ascii_lowercase(), vs.to_string()));
                }
            }
        }
        let meta = ClusterUploadMeta {
            upload_id: upload_id.clone(),
            bucket_id,
            bucket: bucket.to_string(),
            key: key.to_string(),
            partition,
            staging_dir: staging_base,
            content_type: headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_string),
            user_meta,
            tagging_header: headers.get("x-amz-tagging").and_then(|v| v.to_str().ok()).map(str::to_string),
            write_sse,
            retention: req_lock.retention,
            legal_hold: req_lock.legal_hold,
            created_ns: now_ns,
            parts: BTreeMap::new(),
        };
        self.uploads.write().insert(upload_id.clone(), meta);
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
            xml_escape(bucket),
            xml_escape(key),
            xml_escape(&upload_id)
        );
        let mut resp = Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml");
        for (hk, hv) in probe_headers {
            resp = resp.header(hk, hv);
        }
        resp.body(full_body(Bytes::from(xml)))
            .unwrap_or_else(|_| internal_err(path))
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_upload_part(
        &self,
        _bucket: &str,
        _key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
        headers: &HeaderMap,
        conn_info: crate::reactor::ConnectionInfo,
        payload: &Bytes,
    ) -> Response<ResponseBody> {
        let Some(upload_id) = query_map.get("uploadid").or_else(|| query_map.get("uploadId")) else {
            return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Missing uploadId", path);
        };
        let Some(part_num) = query_map
            .get("partnumber")
            .or_else(|| query_map.get("partNumber"))
            .and_then(|s| s.parse::<u32>().ok())
            .filter(|&n| (1..=10_000).contains(&n))
        else {
            return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Invalid partNumber", path);
        };
        let part_sse = match parse_read_sse_headers(headers) {
            Ok(k) => k,
            Err(e) => return sse_header_err(e, path, false),
        };
        if part_sse.is_some()
            && !conn_info.tls
            && !conn_info.allow_ssec_over_http
        {
            return s3_err(
                StatusCode::BAD_REQUEST,
                "InvalidRequest",
                "Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.",
                path,
            );
        }
        let staging_dir = {
            let guard = self.uploads.read();
            let Some(u) = guard.get(upload_id) else {
                return s3_err(StatusCode::NOT_FOUND, "NoSuchUpload", "The specified upload does not exist.", path);
            };
            match (&u.write_sse, &part_sse) {
                (WriteSseRequest::SseC(init_key), Some(part_key)) => {
                    let v_init = crate::sse::compute_ssec_verifier(init_key, &[0u8; 16]);
                    let v_part = crate::sse::compute_ssec_verifier(part_key, &[0u8; 16]);
                    if init_key.key_md5 != part_key.key_md5 || v_init != v_part {
                        return s3_err(
                            StatusCode::BAD_REQUEST,
                            "InvalidArgument",
                            "The SSE-C key on UploadPart does not match the key from CreateMultipartUpload.",
                            path,
                        );
                    }
                }
                (WriteSseRequest::SseC(_), None) => {
                    return s3_err(
                        StatusCode::BAD_REQUEST,
                        "InvalidRequest",
                        "UploadPart requires matching SSE-C headers for this multipart upload.",
                        path,
                    );
                }
                (_, Some(_)) => {
                    return s3_err(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "Unexpected SSE-C headers on non-SSE-C multipart upload.",
                        path,
                    );
                }
                (_, None) => {}
            }
            u.staging_dir.clone()
        };
        // `payload` is already SigV4 / aws-chunked ChunkVerifier verified centrally (Finding #2).
        let md5_raw: [u8; 16] = Md5::digest(payload).into();
        if let Some(hdr_md5) = headers.get("content-md5").and_then(|v| v.to_str().ok()) {
            let expected = base64_encode(&md5_raw);
            if hdr_md5.trim() != expected {
                return s3_err(
                    StatusCode::BAD_REQUEST,
                    "BadDigest",
                    "The Content-MD5 you specified did not match what we received.",
                    path,
                );
            }
        }
        let part_path = staging_dir.join(format!("part_{part_num:05}.dat"));
        let mut f = match std::fs::File::create(&part_path) {
            Ok(f) => f,
            Err(e) => return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path),
        };
        if let Err(e) = f.write_all(payload) {
            return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
        }
        let (ehi, elo) = crate::ops::md5_halves(&md5_raw);
        let etag_hex = format!("{ehi:016x}{elo:016x}");
        if let Some(u) = self.uploads.write().get_mut(upload_id) {
            u.parts.insert(part_num, (etag_hex.clone(), payload.len() as u64, md5_raw));
        }
        Response::builder()
            .status(StatusCode::OK)
            .header(ETAG, format!("\"{etag_hex}\""))
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_complete_multipart(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        bucket: &str,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
        _conn_info: crate::reactor::ConnectionInfo,
        body: &Bytes,
        now_ns: u64,
        now_ms: u64,
    ) -> Response<ResponseBody> {
        let Some(upload_id) = query_map.get("uploadid").or_else(|| query_map.get("uploadId")) else {
            return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Missing uploadId", path);
        };
        let Ok(xml_str) = std::str::from_utf8(body) else {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Invalid UTF-8", path);
        };
        let requested_parts = parse_complete_parts_xml(xml_str);
        if requested_parts.is_empty() {
            return s3_err(StatusCode::BAD_REQUEST, "MalformedXML", "Empty part list", path);
        }

        let upload = {
            let guard = self.uploads.read();
            match guard.get(upload_id) {
                Some(u) => u.clone(),
                None => {
                    return s3_err(StatusCode::NOT_FOUND, "NoSuchUpload", "The specified upload does not exist.", path);
                }
            }
        };

        // Validate every part and compute composite ETag + part_sizes + logical_size without loading payloads into RAM!
        let mut part_paths: Vec<PathBuf> = Vec::with_capacity(requested_parts.len());
        let mut part_sizes: Vec<u64> = Vec::with_capacity(requested_parts.len());
        let mut logical_size = 0u64;
        let mut md5_cat = Md5::new();
        for (pnum, req_etag) in &requested_parts {
            let Some((stored_etag, psize, part_md5)) = upload.parts.get(pnum) else {
                return s3_err(StatusCode::BAD_REQUEST, "InvalidPart", "Part not found", path);
            };
            let cleaned = req_etag.trim().trim_matches('"');
            if !cleaned.is_empty() && cleaned != stored_etag {
                return s3_err(StatusCode::BAD_REQUEST, "InvalidPart", "Part ETag mismatch", path);
            }
            part_paths.push(upload.staging_dir.join(format!("part_{pnum:05}.dat")));
            part_sizes.push(*psize);
            logical_size = logical_size.saturating_add(*psize);
            md5_cat.update(part_md5);
        }

        let comp_md5: [u8; 16] = md5_cat.finalize().into();
        let (ehi, elo) = crate::ops::md5_halves(&comp_md5);
        let composite_etag = format!("{ehi:016x}{elo:016x}-{}", requested_parts.len());

        let part_lock = self.node.router().partition_write_lock(partition);
        let _wguard = part_lock.lock().await;

        let bcfg = self
            .state
            .bucket_config_reader
            .load_bucket(u32::from(bucket_id));
        let versioning = bcfg
            .as_ref()
            .map(|c| c.versioning)
            .unwrap_or(Versioning::Unset);
        let mut flags = FLAG_ACTIVE | FLAG_ATTRS | FLAG_MULTIPART;
        let created_at_ns = match versioning {
            Versioning::Enabled => {
                flags |= FLAG_VERSIONED;
                self.node
                    .replica_store()
                    .with_partition_mut(partition, |st| st.next_version_ts(bucket_id, key, now_ns))
                    .unwrap_or(now_ns)
            }
            Versioning::Suspended => {
                flags |= FLAG_VERSIONED | FLAG_NULL_ID;
                now_ns
            }
            Versioning::Unset => now_ns,
        };
        let effective_vid = if versioning == Versioning::Enabled {
            created_at_ns
        } else {
            0
        };

        let mut attrs = Attrs::new();
        attrs.set(
            crate::cluster::partition_store::TAG_CLUSTER_ETAG_OVERRIDE,
            composite_etag.as_bytes(),
        );
        let mut part_sizes_raw = Vec::with_capacity(part_sizes.len() * 8);
        for sz in &part_sizes {
            part_sizes_raw.extend_from_slice(&sz.to_le_bytes());
        }
        attrs.set(TAG_PART_SIZES, &part_sizes_raw);
        if let Some(ref ct) = upload.content_type {
            attrs.set(TAG_CONTENT_TYPE, ct.as_bytes());
        }
        if !upload.user_meta.is_empty() {
            attrs.set_user_meta(upload.user_meta.iter().map(|(k, v)| (k.as_str(), v.as_str())));
        }
        if let Some(ref th) = upload.tagging_header {
            if let Ok(ts) = crate::tagging::parse_tagging_header(th) {
                attrs.set(TAG_TAGGING, &encode_tags(&ts));
            }
        }

        // Object Lock headers + bucket default retention (Finding #3).
        let lock_cfg = bcfg
            .as_ref()
            .and_then(|c| c.get(ConfigKind::ObjectLock))
            .and_then(|p| p.parsed.as_ref())
            .and_then(|a| a.downcast_ref::<crate::object_lock::LockConfiguration>());
        let now_sec = now_ns / 1_000_000_000;
        let eff_retention = upload.retention.clone().or_else(|| {
            lock_cfg
                .and_then(|lc| lc.default_retention)
                .map(|def| crate::object_lock::compute_default_retention(def, now_sec))
        });
        if let Some(ret) = eff_retention {
            if let Err(r) = lock_step_with_clock(
                crate::fsm::Lock::default(),
                LockEvent::PutRetention {
                    mode: ret.mode,
                    until: ret.retain_until_epoch,
                    bypass_governance: false,
                },
                now_sec,
                self.clock_guard.is_frozen(),
            ) {
                return s3_err(StatusCode::BAD_REQUEST, r.code, r.why, path);
            }
            attrs.set_retention(Some(&ret));
        }
        if let Some(lh) = upload.legal_hold {
            attrs.set_legal_hold(lh);
        }

        // Resolve SSE (SSE-C / SSE-S3 / SSE-KMS / bucket default) and stream-encrypt in 64 KiB
        // chunks to a staged ciphertext file if encrypted (ZERO full-object RAM buffer, Finding #4!).
        let bucket_default_sse = self.bucket_default_encryption(bucket_id);
        let sse_ctx = SseObjectContext {
            bucket_id: u32::from(bucket_id),
            key,
            version_id: effective_vid,
        };
        let resolved_sse = match resolve_write_sse_v3(
            &upload.write_sse,
            bucket_default_sse.as_ref(),
            self.state.sse_master_key.as_deref(),
            self.state.sse_kms_store.as_deref(),
            &sse_ctx,
            false,
            false,
            logical_size,
        ) {
            Ok(pair) => pair,
            Err(e) => return sse_header_err(e, path, false),
        };

        const STREAM_CHUNK: usize = 64 * 1024;
        let (stream_sources, stored_len, payload_crc, sse_resp_headers): (
            Vec<PathBuf>,
            u64,
            u32,
            Vec<(&'static str, String)>,
        ) = match resolved_sse {
            Some((sse_attr, dek)) => {
                let ct_path = upload.staging_dir.join("flat_awe2.dat");
                let mut ct_file = match std::fs::File::create(&ct_path) {
                    Ok(f) => f,
                    Err(e) => {
                        return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                    }
                };
                let mut enc = match Awe2EncryptWriter::new(
                    &dek,
                    crate::sse::SseObjectContextOwned {
                        bucket_id: sse_ctx.bucket_id,
                        key: sse_ctx.key.to_string(),
                        version_id: sse_ctx.version_id,
                    },
                    sse_attr.nonce_prefix_v3(),
                    0,
                    logical_size,
                ) {
                    Ok(w) => w,
                    Err(e) => {
                        return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                    }
                };
                let mut ct_crc = 0u32;
                let mut ct_len = 0u64;
                let mut rbuf = vec![0u8; STREAM_CHUNK];
                for ppath in &part_paths {
                    let mut pf = match std::fs::File::open(ppath) {
                        Ok(f) => f,
                        Err(e) => {
                            return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                        }
                    };
                    loop {
                        let n = match pf.read(&mut rbuf) {
                            Ok(0) => break,
                            Ok(n) => n,
                            Err(e) => {
                                return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                            }
                        };
                        if let Err(e) = enc.write(&rbuf[..n], &mut |ct_chunk| {
                            ct_crc = crc32c::crc32c_append(ct_crc, ct_chunk);
                            ct_len = ct_len.saturating_add(ct_chunk.len() as u64);
                            ct_file.write_all(ct_chunk)
                        }) {
                            return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &format!("{e:?}"), path);
                        }
                    }
                }
                if let Err(e) = enc.finish(|ct_chunk| {
                    ct_crc = crc32c::crc32c_append(ct_crc, ct_chunk);
                    ct_len = ct_len.saturating_add(ct_chunk.len() as u64);
                    ct_file.write_all(ct_chunk)
                }) {
                    return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &format!("{e:?}"), path);
                }
                if let Err(e) = ct_file.flush() {
                    return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                }
                attrs.set(TAG_SSE, &sse_attr.encode());
                let hdrs = sse_attr.response_headers();
                (vec![ct_path], ct_len, ct_crc, hdrs)
            }
            None => {
                // Unencrypted: single 64 KiB streaming CRC pass over staged part files.
                let mut crc = 0u32;
                let mut rbuf = vec![0u8; STREAM_CHUNK];
                for ppath in &part_paths {
                    let mut pf = match std::fs::File::open(ppath) {
                        Ok(f) => f,
                        Err(e) => {
                            return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                        }
                    };
                    loop {
                        let n = match pf.read(&mut rbuf) {
                            Ok(0) => break,
                            Ok(n) => n,
                            Err(e) => {
                                return s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path);
                            }
                        };
                        crc = crc32c::crc32c_append(crc, &rbuf[..n]);
                    }
                }
                (part_paths, logical_size, crc, Vec::new())
            }
        };

        let attrs_raw = match attrs.encode() {
            Ok(b) => b,
            Err(e) => {
                return s3_err(StatusCode::BAD_REQUEST, "MetadataTooLarge", &format!("{e:?}"), path);
            }
        };
        let spec = ReplicatedNeedleSpec::new(
            ReplRecordKind::Put,
            bucket_id,
            key.to_string(),
            flags,
            created_at_ns,
            0,
            ehi,
            elo,
            logical_size,
            attrs_raw,
            payload_crc,
        );

        // Stream-flatten directly into local NeedleWriter + follower append-needle RPC channels
        // in 64 KiB chunks (ZERO full-object RAM allocation, Finding #4!).
        if let Err(resp) = self
            .replicate_streamed_files_on_leader(
                partition,
                assign,
                peer_addrs,
                bucket_id,
                spec,
                stream_sources,
                stored_len,
                now_ms,
                path,
            )
            .await
        {
            return resp;
        }

        // Remove staged parts cleanly after replicated commit.
        self.uploads.write().remove(upload_id);
        let _ = std::fs::remove_dir_all(&upload.staging_dir);

        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Location>/{}/{}</Location><Bucket>{}</Bucket><Key>{}</Key><ETag>&quot;{}&quot;</ETag></CompleteMultipartUploadResult>",
            xml_escape(bucket),
            xml_escape(key),
            xml_escape(bucket),
            xml_escape(key),
            xml_escape(&composite_etag)
        );
        let mut b = Response::builder()
            .status(StatusCode::OK)
            .header(CONTENT_TYPE, "application/xml");
        if versioning == Versioning::Enabled {
            b = b.header("x-amz-version-id", id_string(created_at_ns));
        }
        for (hk, hv) in sse_resp_headers {
            b = b.header(hk, hv);
        }
        b.body(full_body(Bytes::from(xml)))
            .unwrap_or_else(|_| internal_err(path))
    }

    /// Stream-replicates one or more staged disk files directly into the leader's `NeedleWriter`
    /// and every follower's `/cluster/replication/append-needle` channel in 64 KiB chunks
    /// (O(64 KiB) peak RAM for multi-GiB multipart completions, Finding #4).
    #[allow(clippy::too_many_arguments)]
    async fn replicate_streamed_files_on_leader(
        &self,
        partition: PartitionId,
        assign: &PartitionAssignment,
        peer_addrs: &BTreeMap<NodeId, String>,
        bucket_id: u16,
        spec: ReplicatedNeedleSpec,
        source_files: Vec<PathBuf>,
        payload_len: u64,
        now_ms: u64,
        path: &str,
    ) -> Result<u64, Response<ResponseBody>> {
        let durability = self.durability_for_bucket(u32::from(bucket_id));
        let check_lease = self.make_live_lease_checker(partition, assign);
        if let Err(e) = check_lease() {
            return Err(s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e.to_string(), path));
        }
        let mut prepared = match self
            .node
            .replica_store()
            .begin_streamed_leader_needle(partition, assign.epoch, spec.clone(), payload_len)
        {
            Ok(p) => p,
            Err(e) => {
                return Err(s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e.to_string(), path));
            }
        };

        let seq = prepared.seq;
        let hdr = AppendNeedleHeader::from_spec(
            partition,
            assign.epoch,
            seq,
            durability,
            &spec,
            payload_len,
        )
        .map_err(|e| s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &e.to_string(), path))?;
        let mut prefix_buf = Vec::with_capacity(
            crate::cluster::replication::APPEND_NEEDLE_HEADER_LEN
                + spec.key.len()
                + spec.attrs_raw.len(),
        );
        prefix_buf.extend_from_slice(&hdr.encode());
        prefix_buf.extend_from_slice(spec.key.as_bytes());
        prefix_buf.extend_from_slice(&spec.attrs_raw);
        let prefix_bytes = Bytes::from(prefix_buf);
        let total_wire_len = (prefix_bytes.len() as u64).saturating_add(payload_len);

        let self_id = self.node.node_id();
        let followers: Vec<(NodeId, String)> = assign
            .replicas
            .iter()
            .copied()
            .filter(|&nid| nid != self_id)
            .filter_map(|nid| peer_addrs.get(&nid).map(|a| (nid, a.clone())))
            .collect();
        let quorum = (assign.replicas.len() / 2) + 1;
        let required_acks = match durability {
            Durability::Fast => 1,
            Durability::Group => quorum,
            Durability::Strict => assign.replicas.len(),
        };

        let mut peer_txs = Vec::with_capacity(followers.len());
        let mut peer_handles = Vec::with_capacity(followers.len());
        let rpc_auth = self.node.router().rpc_auth().clone();
        for (_nid, addr) in followers {
            let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Bytes>>(8);
            let _ = tx.send(Ok(prefix_bytes.clone())).await;
            let auth_c = rpc_auth.clone();
            let handle = tokio::spawn(async move {
                send_append_needle_channel_with_auth(&addr, total_wire_len, rx, &auth_c).await
            });
            peer_txs.push(tx);
            peer_handles.push(handle);
        }

        // Stream 64 KiB chunks into local NeedleWriter + all follower channels concurrently.
        let mut stream_err: Option<String> = None;
        let mut rbuf = vec![0u8; 64 * 1024];
        'files: for src_path in &source_files {
            let mut f = match std::fs::File::open(src_path) {
                Ok(f) => f,
                Err(e) => {
                    stream_err = Some(format!("open staged part: {e}"));
                    break 'files;
                }
            };
            loop {
                let n = match f.read(&mut rbuf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) => {
                        stream_err = Some(format!("read staged part: {e}"));
                        break 'files;
                    }
                };
                if let Err(e) = prepared.write_payload(&rbuf[..n]) {
                    stream_err = Some(format!("leader NeedleWriter::write: {e}"));
                    break 'files;
                }
                let chunk = Bytes::copy_from_slice(&rbuf[..n]);
                for tx in &peer_txs {
                    let _ = tx.send(Ok(chunk.clone())).await;
                }
            }
        }
        drop(peer_txs);

        if let Some(err) = stream_err {
            let _ = self.node.replica_store().abort_leader_needle(prepared, durability);
            for h in peer_handles {
                let _ = h.await;
            }
            return Err(s3_err(StatusCode::INTERNAL_SERVER_ERROR, "InternalError", &err, path));
        }

        let mut acks = 1usize; // leader itself
        let mut stale_err: Option<String> = None;
        for h in peer_handles {
            if let Ok(Ok(resp)) = h.await {
                match resp {
                    AppendNeedleWireResponse::Ack { .. } => {
                        acks += 1;
                    }
                    AppendNeedleWireResponse::StaleEpoch { current_epoch, .. } => {
                        stale_err = Some(format!(
                            "fenced by follower epoch {current_epoch} (ours {})",
                            assign.epoch
                        ));
                    }
                    _ => {}
                }
            }
        }
        let _ = now_ms;
        if let Some(se) = stale_err {
            let _ = self.node.replica_store().abort_leader_needle(prepared, durability);
            return Err(s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &se, path));
        }
        if acks < required_acks {
            let _ = self.node.replica_store().abort_leader_needle(prepared, durability);
            return Err(s3_err(
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailable",
                &format!("quorum not reached for streamed multipart commit ({acks}/{required_acks})"),
                path,
            ));
        }
        if let Err(e) = check_lease() {
            let _ = self.node.replica_store().abort_leader_needle(prepared, durability);
            return Err(s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e.to_string(), path));
        }
        self.node
            .replica_store()
            .commit_leader_needle(prepared, durability)
            .map_err(|e| s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", &e.to_string(), path))?;
        Ok(seq)
    }

    fn execute_abort_multipart(
        &self,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let Some(upload_id) = query_map.get("uploadid").or_else(|| query_map.get("uploadId")) else {
            return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Missing uploadId", path);
        };
        if let Some(u) = self.uploads.write().remove(upload_id) {
            let _ = std::fs::remove_dir_all(&u.staging_dir);
        }
        Response::builder()
            .status(StatusCode::NO_CONTENT)
            .body(empty_body())
            .unwrap_or_else(|_| internal_err(path))
    }

    fn execute_list_parts(
        &self,
        bucket: &str,
        key: &str,
        path: &str,
        query_map: &std::collections::HashMap<String, String>,
    ) -> Response<ResponseBody> {
        let Some(upload_id) = query_map.get("uploadid").or_else(|| query_map.get("uploadId")) else {
            return s3_err(StatusCode::BAD_REQUEST, "InvalidArgument", "Missing uploadId", path);
        };
        let guard = self.uploads.read();
        let Some(u) = guard.get(upload_id) else {
            return s3_err(StatusCode::NOT_FOUND, "NoSuchUpload", "The specified upload does not exist.", path);
        };
        let mut xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListPartsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId><IsTruncated>false</IsTruncated>",
            xml_escape(bucket),
            xml_escape(key),
            xml_escape(upload_id)
        );
        for (&pnum, (etag, size, _)) in &u.parts {
            xml.push_str(&format!(
                "<Part><PartNumber>{pnum}</PartNumber><ETag>&quot;{etag}&quot;</ETag><Size>{size}</Size></Part>"
            ));
        }
        xml.push_str("</ListPartsResult>");
        xml_resp(StatusCode::OK, xml)
    }

    fn render_list_multipart_uploads(&self, bucket: &str) -> String {
        let guard = self.uploads.read();
        let mut xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>{}</Bucket><IsTruncated>false</IsTruncated>",
            xml_escape(bucket)
        );
        for u in guard.values().filter(|u| u.bucket == bucket) {
            xml.push_str(&format!(
                "<Upload><Key>{}</Key><UploadId>{}</UploadId><Initiated>{}</Initiated></Upload>",
                xml_escape(&u.key),
                xml_escape(&u.upload_id),
                iso8601(u.created_ns)
            ));
        }
        xml.push_str("</ListMultipartUploadsResult>");
        xml
    }
}

impl BucketProjectionSink for ClusterS3Bridge {
    fn sync_from_cluster_snapshot(&self, snap: &ClusterSnapshot) {
        let projections: Vec<ClusterBucketProjection> = snap
            .buckets
            .values()
            .map(|b| ClusterBucketProjection {
                bucket_id: b.bucket_id,
                name: b.name.clone(),
                owner: b.owner.clone(),
                namespace: b.namespace.clone(),
                created_ns: b.created_ns,
                versioning: b.versioning.clone(),
                configs: b.configs.clone(),
            })
            .collect();
        self.state
            .bucket_configs
            .lock()
            .project_cluster_buckets(&projections);

        let live_ids: BTreeSet<u32> = snap.buckets.keys().map(|&id| u32::from(id)).collect();
        {
            let mut engine = self.state.engine.write();
            let stale: Vec<u32> = engine
                .buckets
                .keys()
                .copied()
                .filter(|id| !live_ids.contains(id))
                .collect();
            for id in stale {
                let _ = engine.delete_bucket(id);
            }
            for b in snap.buckets.values() {
                engine.restore_bucket_in(u32::from(b.bucket_id), &b.namespace, &b.name);
            }
        }
    }
}

impl ClusterS3Dispatcher for ClusterS3Bridge {
    fn prepare_bucket_catalog<'a>(
        &'a self,
        op: Operation,
        bucket: Option<&'a str>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let needs_linearizable = matches!(
                op,
                Operation::ListBuckets
                    | Operation::CreateBucket
                    | Operation::DeleteBucket
                    | Operation::HeadBucket
                    | Operation::GetBucketVersioning
                    | Operation::PutBucketVersioning
                    | Operation::GetBucketPolicy
                    | Operation::PutBucketPolicy
                    | Operation::DeleteBucketPolicy
                    | Operation::GetBucketPolicyStatus
                    | Operation::GetBucketAcl
                    | Operation::PutBucketAcl
                    | Operation::GetBucketCors
                    | Operation::PutBucketCors
                    | Operation::DeleteBucketCors
                    | Operation::GetBucketTagging
                    | Operation::PutBucketTagging
                    | Operation::DeleteBucketTagging
                    | Operation::GetBucketLifecycle
                    | Operation::PutBucketLifecycle
                    | Operation::DeleteBucketLifecycle
                    | Operation::GetBucketEncryption
                    | Operation::PutBucketEncryption
                    | Operation::DeleteBucketEncryption
                    | Operation::GetObjectLockConfiguration
                    | Operation::PutObjectLockConfiguration
                    | Operation::GetBucketOwnershipControls
                    | Operation::PutBucketOwnershipControls
                    | Operation::DeleteBucketOwnershipControls
                    | Operation::GetPublicAccessBlock
                    | Operation::PutPublicAccessBlock
                    | Operation::DeletePublicAccessBlock
                    | Operation::GetBucketDurability
                    | Operation::PutBucketDurability
                    | Operation::DeleteBucketDurability
                    | Operation::GetBucketWebsite
                    | Operation::PutBucketWebsite
                    | Operation::DeleteBucketWebsite
                    | Operation::GetBucketLogging
                    | Operation::PutBucketLogging
            );
            let bucket_miss = bucket.is_some_and(|b| self.state.engine.read().lookup_bucket(b).is_err());
            if needs_linearizable || bucket_miss {
                self.sync_bucket_projection_now().await;
            }
        })
    }

    fn execute_validated<'a>(
        &'a self,
        _state: Arc<S3ServiceState>,
        validated: Validated<hyper::body::Incoming>,
    ) -> Pin<Box<dyn Future<Output = Result<Response<ResponseBody>, hyper::Error>> + Send + 'a>> {
        Box::pin(async move {
            let bypass_governance = validated.authorized.bypass_governance;
            let resolved = validated.authorized.resolved;
            let auth = resolved.auth;
            let c = auth.classified;
            let path = c.parts.uri.path().to_string();
            let declared_len = c
                .parts
                .headers
                .get(CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.trim().parse::<usize>().ok());
            let limit = crate::s3_api::MAX_OBJECT_BODY as usize;
            let body_bytes = match self.read_body_incoming(c.body, limit, declared_len, &path).await {
                Ok(b) => b,
                Err(resp) => return Ok(resp),
            };
            let converted = Validated {
                authorized: crate::ops::Authorized {
                    resolved: crate::ops::Resolved {
                        auth: crate::ops::Authenticated {
                            classified: crate::ops::Classified {
                                op: c.op,
                                bucket: c.bucket,
                                key: c.key,
                                query: c.query,
                                query_map: c.query_map,
                                parts: c.parts,
                                body: body_bytes,
                                form: c.form,
                            },
                            principal: auth.principal,
                            iam: auth.iam,
                        },
                        b_id: resolved.b_id,
                        bucket_cfg: resolved.bucket_cfg,
                        object_owner: resolved.object_owner,
                        object_acl: resolved.object_acl,
                        object_tags: resolved.object_tags,
                        object_exists: resolved.object_exists,
                        copy_source: resolved.copy_source,
                    },
                    bypass_governance,
                },
            };
            Ok(self.execute_validated_bytes(converted, 0).await)
        })
    }

    fn readiness_error(&self) -> Option<String> {
        self.readiness_err.read().clone()
    }
}

impl ForwardedS3Handler for ClusterS3Bridge {
    fn handle(
        &self,
        meta: ForwardMeta,
        body: Bytes,
    ) -> Pin<Box<dyn Future<Output = (ForwardResponseMeta, Bytes)> + Send + '_>> {
        Box::pin(async move {
            let method = match Method::from_bytes(meta.method.as_bytes()) {
                Ok(m) => m,
                Err(_) => return forward_error_response(400, "InvalidMethod", "Invalid HTTP method"),
            };
            let uri = match meta.uri.parse::<Uri>() {
                Ok(u) => u,
                Err(_) => return forward_error_response(400, "InvalidURI", "Invalid request URI"),
            };
            let ingress_conn = crate::reactor::ConnectionInfo {
                tls: meta.ingress_tls,
                allow_ssec_over_http: meta.ingress_allow_ssec_over_http,
                role: crate::reactor::ListenerRole::All,
                sendfile_capable: false,
            };

            // Sync Raft bucket catalog before resolving bucket on leader.
            self.sync_bucket_projection_now().await;

            // Finding #1: Internal peer-authenticated scatter/copy-fetch dispatch is ONLY triggered
            // by the typed `meta.internal_dispatch` field on the mTLS/shared-secret authenticated
            // `ForwardMeta` envelope — NEVER from client HTTP headers or query strings, and NEVER
            // elevates a normal S3 request to `Principal::Root`!
            if let Some(internal_kind) = meta.internal_dispatch {
                let mut req_builder = Request::builder().method(method).uri(uri);
                for (k, v) in &meta.headers {
                    req_builder = req_builder.header(k.as_str(), v.as_str());
                }
                let Ok(req) = req_builder.body(body) else {
                    return forward_error_response(400, "InvalidRequest", "Failed to build internal request");
                };
                let classified = match crate::ops::classify_request(req) {
                    Ok(c) => c,
                    Err(resp) => return response_to_forward(resp).await,
                };
                let bucket = classified.bucket.clone().unwrap_or_default();
                let Some(bid) = self
                    .state
                    .engine
                    .read()
                    .lookup_bucket(&bucket)
                    .ok()
                    .and_then(|id| u16::try_from(id).ok())
                else {
                    return response_to_forward(no_such_bucket(classified.parts.uri.path())).await;
                };
                let resp = match internal_kind {
                    InternalForwardKind::ListPartitionObjects { partition } => {
                        let prefix = classified.query_map.get("prefix").map(String::as_str).unwrap_or("");
                        let entries = self.list_local_partition_objects(partition, bid, prefix);
                        let json = serde_json::to_vec(&entries).unwrap_or_default();
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(full_body(Bytes::from(json)))
                            .unwrap_or_else(|_| internal_err("/"))
                    }
                    InternalForwardKind::ListPartitionVersions { partition } => {
                        let prefix = classified.query_map.get("prefix").map(String::as_str).unwrap_or("");
                        let entries = self.list_local_partition_versions(partition, bid, prefix);
                        let json = serde_json::to_vec(&entries).unwrap_or_default();
                        Response::builder()
                            .status(StatusCode::OK)
                            .header(CONTENT_TYPE, "application/json")
                            .body(full_body(Bytes::from(json)))
                            .unwrap_or_else(|_| internal_err("/"))
                    }
                    InternalForwardKind::CopySourceFetch => {
                        let key = classified.key.clone().unwrap_or_default();
                        let snap = self.node.read_state().await;
                        let num_parts = snap.partitions.len() as u32;
                        if num_parts == 0 {
                            s3_err(StatusCode::SERVICE_UNAVAILABLE, "ServiceUnavailable", "Cluster not ready.", "/")
                        } else {
                            let part = partition_for_key(&bucket, &key, num_parts);
                            self.execute_local_get_or_head(
                                part,
                                bid,
                                &bucket,
                                &key,
                                classified.parts.uri.path(),
                                &classified.parts.headers,
                                &classified.query_map,
                                false,
                                false,
                                ingress_conn,
                                true,
                            )
                            .await
                        }
                    }
                };
                return response_to_forward(resp).await;
            }

            // Normal forwarded S3 request: strip any internal headers defensively and run the
            // FULL SigV4 auth + bucket resolution + IAM/Policy/ACL/PAB authz + validation pipeline!
            let mut req_builder = Request::builder().method(method).uri(uri);
            for (k, v) in &meta.headers {
                if !k.to_ascii_lowercase().starts_with("x-awanfs-internal-") {
                    req_builder = req_builder.header(k.as_str(), v.as_str());
                }
            }
            let Ok(mut req) = req_builder.body(body) else {
                return forward_error_response(400, "InvalidRequest", "Failed to build forwarded request");
            };
            let remote: SocketAddr = meta
                .remote_addr
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 0)));
            req.extensions_mut().insert(RemoteAddr(remote));
            req.extensions_mut().insert(ingress_conn);

            let classified = match crate::ops::classify_request(req) {
                Ok(c) => c,
                Err(resp) => return response_to_forward(resp).await,
            };
            let authenticated = match crate::ops::authenticate(&self.state, classified) {
                Ok(a) => a,
                Err(resp) => return response_to_forward(resp).await,
            };
            let resolved = match crate::ops::resolve_bucket(&self.state, authenticated) {
                Ok(r) => r,
                Err(resp) => return response_to_forward(resp).await,
            };
            let authorized = match crate::ops::authorize(&self.state, resolved) {
                Ok(a) => a,
                Err(resp) => return response_to_forward(resp).await,
            };
            let validated = match crate::ops::validate(&self.state, authorized) {
                Ok(v) => v,
                Err(resp) => return response_to_forward(resp).await,
            };

            let resp = self.execute_validated_bytes(validated, meta.hop).await;
            response_to_forward(resp).await
        })
    }
}

async fn response_to_forward(resp: Response<ResponseBody>) -> (ForwardResponseMeta, Bytes) {
    let status = resp.status().as_u16();
    let headers: Vec<(String, String)> = resp
        .headers()
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|vs| (k.as_str().to_string(), vs.to_string())))
        .collect();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .map(|c| c.to_bytes())
        .unwrap_or_default();
    let meta = ForwardResponseMeta {
        protocol_version: CLUSTER_PROTOCOL_VERSION,
        status,
        headers,
        content_length: Some(bytes.len() as u64),
    };
    (meta, bytes)
}

fn forward_error_response(status: u16, code: &str, msg: &str) -> (ForwardResponseMeta, Bytes) {
    let body = Bytes::from(s3_error_xml(code, msg, "/", "req-fwd"));
    let meta = ForwardResponseMeta {
        protocol_version: CLUSTER_PROTOCOL_VERSION,
        status,
        headers: vec![("content-type".to_string(), "application/xml".to_string())],
        content_length: Some(body.len() as u64),
    };
    (meta, body)
}

fn sse_header_err(e: SseHeaderError, resource: &str, head: bool) -> Response<ResponseBody> {
    let status = StatusCode::from_u16(e.status).unwrap_or(StatusCode::BAD_REQUEST);
    let body = if head {
        empty_body()
    } else {
        full_body(Bytes::from(s3_error_xml(e.code, e.message, resource, "req-sse")))
    };
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(body)
        .unwrap_or_else(|_| internal_err(resource))
}

fn s3_err(status: StatusCode, code: &str, msg: &str, resource: &str) -> Response<ResponseBody> {
    let xml = s3_error_xml(code, msg, resource, "req-cluster");
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::from_static(b"error"))))
}

fn no_such_bucket(path: &str) -> Response<ResponseBody> {
    s3_err(
        StatusCode::NOT_FOUND,
        "NoSuchBucket",
        "The specified bucket does not exist.",
        path,
    )
}

fn internal_err(path: &str) -> Response<ResponseBody> {
    s3_err(
        StatusCode::INTERNAL_SERVER_ERROR,
        "InternalError",
        "Internal cluster error",
        path,
    )
}

fn xml_resp(status: StatusCode, xml: String) -> Response<ResponseBody> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/xml")
        .header(CONTENT_LENGTH, xml.len().to_string())
        .body(full_body(Bytes::from(xml)))
        .unwrap_or_else(|_| Response::new(full_body(Bytes::new())))
}

fn writer_account_namespace(iam: Option<&crate::iam::Iam>, account: &str) -> String {
    if account.is_empty() || account == crate::iam::ROOT_ACCOUNT {
        return String::new();
    }
    let _ = iam;
    String::new()
}

fn copy_auth_headers_for_internal(headers: &HeaderMap) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if let Some(h) = headers.get(HOST).and_then(|v| v.to_str().ok()) {
        out.push(("host".to_string(), h.to_string()));
    }
    out
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].trim().to_string())
}

fn parse_delete_objects_xml(xml: &str) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(s) = rest.find("<Object>") {
        let after = &rest[s + 8..];
        let Some(e) = after.find("</Object>") else {
            break;
        };
        let chunk = &after[..e];
        if let Some(key) = extract_xml_tag(chunk, "Key") {
            let vid = extract_xml_tag(chunk, "VersionId");
            out.push((unescape_xml_basic(&key), vid));
        }
        rest = &after[e + 9..];
    }
    out
}

fn parse_complete_parts_xml(xml: &str) -> Vec<(u32, String)> {
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(s) = rest.find("<Part>") {
        let after = &rest[s + 6..];
        let Some(e) = after.find("</Part>") else {
            break;
        };
        let chunk = &after[..e];
        if let Some(pnum) = extract_xml_tag(chunk, "PartNumber").and_then(|v| v.parse::<u32>().ok()) {
            let etag = extract_xml_tag(chunk, "ETag")
                .map(|v| unescape_xml_basic(&v))
                .unwrap_or_default();
            out.push((pnum, etag));
        }
        rest = &after[e + 7..];
    }
    out
}

fn unescape_xml_basic(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&apos;", "'")
}

fn parse_copy_source(raw: &str) -> Option<(String, String, Option<String>)> {
    let trimmed = raw.trim().trim_start_matches('/');
    let (path_part, query_part) = match trimmed.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (trimmed, None),
    };
    let (b, k) = path_part.split_once('/')?;
    let bucket = percent_decode(b);
    let key = percent_decode(k);
    let vid = query_part.and_then(|q| {
        q.split('&').find_map(|pair| {
            let (pk, pv) = pair.split_once('=')?;
            if pk.eq_ignore_ascii_case("versionId") {
                Some(percent_decode(pv))
            } else {
                None
            }
        })
    });
    Some((bucket, key, vid))
}

fn percent_encode_query(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn percent_encode_path(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "%{b:02X}");
        }
    }
    out
}

fn http_date_from_ns(ns: u64) -> String {
    crate::clock::format_http_date(ns)
}

fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0];
        let b1 = *chunk.get(1).unwrap_or(&0);
        let b2 = *chunk.get(2).unwrap_or(&0);
        let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(TABLE[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}
