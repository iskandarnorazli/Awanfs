// No request handler may panic (#534): a panic drops the connection and, inside a lock,
// can poison it. Code under `ops/` returns an S3 error instead; a call that truly cannot
// fail carries an `#[allow]` on the smallest item with its reason. Test code is exempt.
#![deny(clippy::unwrap_used, clippy::expect_used)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod acl;
pub mod bucket;
pub mod cors;
pub mod encryption;
pub mod lifecycle;
pub mod lock;
pub mod logging;
pub mod multipart;
pub mod object;
pub mod policy;
pub mod post_object;
pub mod service;
pub mod tagging;
pub mod website;

use bytes::Bytes;
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE, HOST};
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use std::collections::HashMap;
use std::sync::Arc;


use crate::authz::{
    AclGrants, AuthzContext, BucketOwnership, BucketPolicyDecision, BucketTarget, Decision,
    ObjectTarget, PolicyMatch, PublicAccessBlock,
};
use crate::bucket_config::BucketConfig;
use crate::meta_index::unpack_flags;
use crate::fsm::Refusal;
use crate::iam::{Iam, Principal, ROOT_ACCOUNT};
use crate::meta_index::FLAG_ATTRS;
use crate::s3_api::{
    body_limit_for, empty_body, entity_too_large, full_body, parse_s3_target, percent_decode,
    percent_decode_path, percent_decode_path_bytes, raw_s3_key, validate_s3_key, ParsedTarget, ResponseBody, S3ServiceState,
};
use crate::xml::s3_error_xml;
use std::marker::PhantomData;

/// Finishes a `Response::builder()` chain without panicking (#534). The builder fails only
/// when a header name or value is invalid; every handler answers that with a 500
/// InternalError instead of dropping the connection.
pub(crate) trait OrInternalError {
    fn or_500(self) -> Response<ResponseBody>;
}

impl OrInternalError for Result<Response<ResponseBody>, hyper::http::Error> {
    fn or_500(self) -> Response<ResponseBody> {
        match self {
            Ok(r) => r,
            Err(e) => internal_error(&format!("could not build the response: {}", e)),
        }
    }
}

/// A 500 InternalError built without the fallible builder, so it cannot fail itself.
pub(crate) fn internal_error(detail: &str) -> Response<ResponseBody> {
    let xml = s3_error_xml("InternalError", detail, "", "req-internal");
    let mut r = Response::new(full_body(Bytes::from(xml)));
    *r.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
    r.headers_mut()
        .insert(CONTENT_TYPE, hyper::header::HeaderValue::from_static("application/xml"));
    r
}

/// The two big-endian halves of an MD5 (the ETag's `hi`/`lo`), without a fallible slice
/// conversion.
pub(crate) fn md5_halves(m: &[u8; 16]) -> (u64, u64) {
    let v = u128::from_be_bytes(*m);
    ((v >> 64) as u64, v as u64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Operation {
    ListBuckets,
    CreateBucket,
    DeleteBucket,
    HeadBucket,
    ListObjects,
    ListObjectsV2,
    ListObjectVersions,
    GetBucketLocation,
    GetBucketVersioning,
    PutBucketVersioning,
    GetBucketLifecycle,
    PutBucketLifecycle,
    DeleteBucketLifecycle,
    GetBucketCors,
    PutBucketCors,
    DeleteBucketCors,
    GetBucketTagging,
    PutBucketTagging,
    DeleteBucketTagging,
    CorsPreflight,
    ListMultipartUploads,
    DeleteObjects,
    PutObject,
    PostObject,
    CopyObject,
    GetObject,
    GetObjectAttributes,
    HeadObject,
    DeleteObject,
    CreateMultipartUpload,
    UploadPart,
    UploadPartCopy,
    CompleteMultipartUpload,
    AbortMultipartUpload,
    ListParts,
    GetObjectTagging,
    PutObjectTagging,
    DeleteObjectTagging,
    GetObjectLockConfiguration,
    PutObjectLockConfiguration,
    GetObjectRetention,
    PutObjectRetention,
    GetObjectLegalHold,
    PutObjectLegalHold,
    GetBucketPolicy,
    PutBucketPolicy,
    DeleteBucketPolicy,
    GetBucketPolicyStatus,
    GetBucketAcl,
    PutBucketAcl,
    GetObjectAcl,
    PutObjectAcl,
    GetBucketOwnershipControls,
    PutBucketOwnershipControls,
    DeleteBucketOwnershipControls,
    GetPublicAccessBlock,
    PutPublicAccessBlock,
    DeletePublicAccessBlock,
    GetBucketEncryption,
    PutBucketEncryption,
    DeleteBucketEncryption,
    GetBucketLogging,
    PutBucketLogging,
    GetBucketDurability,
    PutBucketDurability,
    DeleteBucketDurability,
    GetBucketWebsite,
    PutBucketWebsite,
    DeleteBucketWebsite,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TargetKind {
    Service,
    Bucket,
    Object,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AclPermission {
    Read,
    Write,
    ReadAcp,
    WriteAcp,
    FullControl,
}

pub struct OpSpec {
    pub op: Operation,
    pub name: &'static str,
    pub iam_action: Option<&'static str>,
    pub acl_permission: Option<AclPermission>,
    pub target: TargetKind,
    pub requires_existing_bucket: bool,
}

pub const OPS: &[OpSpec] = &[
    OpSpec {
        op: Operation::ListBuckets,
        name: "ListBuckets",
        iam_action: Some("s3:ListAllMyBuckets"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Service,
        requires_existing_bucket: false,
    },
    OpSpec {
        op: Operation::CreateBucket,
        name: "CreateBucket",
        iam_action: Some("s3:CreateBucket"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Bucket,
        requires_existing_bucket: false,
    },
    OpSpec {
        op: Operation::DeleteBucket,
        name: "DeleteBucket",
        iam_action: Some("s3:DeleteBucket"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::HeadBucket,
        name: "HeadBucket",
        iam_action: Some("s3:ListBucket"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::ListObjects,
        name: "ListObjects",
        iam_action: Some("s3:ListBucket"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::ListObjectsV2,
        name: "ListObjects",
        iam_action: Some("s3:ListBucket"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::ListObjectVersions,
        name: "ListObjectVersions",
        iam_action: Some("s3:ListBucketVersions"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketLocation,
        name: "GetBucketLocation",
        iam_action: Some("s3:GetBucketLocation"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketVersioning,
        name: "GetBucketVersioning",
        iam_action: Some("s3:GetBucketVersioning"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketVersioning,
        name: "PutBucketVersioning",
        iam_action: Some("s3:PutBucketVersioning"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketLifecycle,
        name: "GetBucketLifecycle",
        iam_action: Some("s3:GetLifecycleConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketLifecycle,
        name: "PutBucketLifecycle",
        iam_action: Some("s3:PutLifecycleConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketLifecycle,
        name: "DeleteBucketLifecycle",
        iam_action: Some("s3:PutLifecycleConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketCors,
        name: "GetBucketCors",
        iam_action: Some("s3:GetBucketCORS"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketCors,
        name: "PutBucketCors",
        iam_action: Some("s3:PutBucketCORS"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketCors,
        name: "DeleteBucketCors",
        iam_action: Some("s3:PutBucketCORS"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketTagging,
        name: "GetBucketTagging",
        iam_action: Some("s3:GetBucketTagging"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketTagging,
        name: "PutBucketTagging",
        iam_action: Some("s3:PutBucketTagging"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketTagging,
        name: "DeleteBucketTagging",
        iam_action: Some("s3:PutBucketTagging"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::CorsPreflight,
        name: "CorsPreflight",
        iam_action: None,
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::ListMultipartUploads,
        name: "ListMultipartUploads",
        iam_action: Some("s3:ListBucketMultipartUploads"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteObjects,
        name: "DeleteObjects",
        iam_action: None,
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutObject,
        name: "PutObject",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    // A browser form upload (#119): a PutObject whose key and credentials are in the form.
    OpSpec {
        op: Operation::PostObject,
        name: "PostObject",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::CopyObject,
        name: "CopyObject",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObject,
        name: "GetObject",
        iam_action: Some("s3:GetObject"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObjectAttributes,
        name: "GetObjectAttributes",
        iam_action: Some("s3:GetObjectAttributes"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::HeadObject,
        name: "HeadObject",
        iam_action: Some("s3:GetObject"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteObject,
        name: "DeleteObject",
        iam_action: Some("s3:DeleteObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::CreateMultipartUpload,
        name: "CreateMultipartUpload",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::UploadPart,
        name: "UploadPart",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::UploadPartCopy,
        name: "UploadPartCopy",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::CompleteMultipartUpload,
        name: "CompleteMultipartUpload",
        iam_action: Some("s3:PutObject"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::AbortMultipartUpload,
        name: "AbortMultipartUpload",
        iam_action: Some("s3:AbortMultipartUpload"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::ListParts,
        name: "ListParts",
        iam_action: Some("s3:ListMultipartUploadParts"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObjectTagging,
        name: "GetObjectTagging",
        iam_action: Some("s3:GetObjectTagging"),
        acl_permission: Some(AclPermission::Read),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutObjectTagging,
        name: "PutObjectTagging",
        iam_action: Some("s3:PutObjectTagging"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteObjectTagging,
        name: "DeleteObjectTagging",
        iam_action: Some("s3:DeleteObjectTagging"),
        acl_permission: Some(AclPermission::Write),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObjectLockConfiguration,
        name: "GetObjectLockConfiguration",
        iam_action: Some("s3:GetBucketObjectLockConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutObjectLockConfiguration,
        name: "PutObjectLockConfiguration",
        iam_action: Some("s3:PutBucketObjectLockConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObjectRetention,
        name: "GetObjectRetention",
        iam_action: Some("s3:GetObjectRetention"),
        acl_permission: None,
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutObjectRetention,
        name: "PutObjectRetention",
        iam_action: Some("s3:PutObjectRetention"),
        acl_permission: None,
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObjectLegalHold,
        name: "GetObjectLegalHold",
        iam_action: Some("s3:GetObjectLegalHold"),
        acl_permission: None,
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutObjectLegalHold,
        name: "PutObjectLegalHold",
        iam_action: Some("s3:PutObjectLegalHold"),
        acl_permission: None,
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketPolicy,
        name: "GetBucketPolicy",
        iam_action: Some("s3:GetBucketPolicy"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketPolicy,
        name: "PutBucketPolicy",
        iam_action: Some("s3:PutBucketPolicy"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketPolicy,
        name: "DeleteBucketPolicy",
        iam_action: Some("s3:DeleteBucketPolicy"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketPolicyStatus,
        name: "GetBucketPolicyStatus",
        iam_action: Some("s3:GetBucketPolicyStatus"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketAcl,
        name: "GetBucketAcl",
        iam_action: Some("s3:GetBucketAcl"),
        acl_permission: Some(AclPermission::ReadAcp),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketAcl,
        name: "PutBucketAcl",
        iam_action: Some("s3:PutBucketAcl"),
        acl_permission: Some(AclPermission::WriteAcp),
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetObjectAcl,
        name: "GetObjectAcl",
        iam_action: Some("s3:GetObjectAcl"),
        acl_permission: Some(AclPermission::ReadAcp),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutObjectAcl,
        name: "PutObjectAcl",
        iam_action: Some("s3:PutObjectAcl"),
        acl_permission: Some(AclPermission::WriteAcp),
        target: TargetKind::Object,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketOwnershipControls,
        name: "GetBucketOwnershipControls",
        iam_action: Some("s3:GetBucketOwnershipControls"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketOwnershipControls,
        name: "PutBucketOwnershipControls",
        iam_action: Some("s3:PutBucketOwnershipControls"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketOwnershipControls,
        name: "DeleteBucketOwnershipControls",
        iam_action: Some("s3:DeleteBucketOwnershipControls"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetPublicAccessBlock,
        name: "GetPublicAccessBlock",
        iam_action: Some("s3:GetBucketPublicAccessBlock"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutPublicAccessBlock,
        name: "PutPublicAccessBlock",
        iam_action: Some("s3:PutBucketPublicAccessBlock"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeletePublicAccessBlock,
        name: "DeletePublicAccessBlock",
        iam_action: Some("s3:DeleteBucketPublicAccessBlock"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketEncryption,
        name: "GetBucketEncryption",
        iam_action: Some("s3:GetEncryptionConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketEncryption,
        name: "PutBucketEncryption",
        iam_action: Some("s3:PutEncryptionConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketEncryption,
        name: "DeleteBucketEncryption",
        iam_action: Some("s3:PutEncryptionConfiguration"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketLogging,
        name: "GetBucketLogging",
        iam_action: Some("s3:GetBucketLogging"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketLogging,
        name: "PutBucketLogging",
        iam_action: Some("s3:PutBucketLogging"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketDurability,
        name: "GetBucketDurability",
        iam_action: Some("s3:ListBucket"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketDurability,
        name: "PutBucketDurability",
        iam_action: Some("s3:CreateBucket"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketDurability,
        name: "DeleteBucketDurability",
        iam_action: Some("s3:CreateBucket"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::GetBucketWebsite,
        name: "GetBucketWebsite",
        iam_action: Some("s3:GetBucketWebsite"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::PutBucketWebsite,
        name: "PutBucketWebsite",
        iam_action: Some("s3:PutBucketWebsite"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
    OpSpec {
        op: Operation::DeleteBucketWebsite,
        name: "DeleteBucketWebsite",
        iam_action: Some("s3:DeleteBucketWebsite"),
        acl_permission: None,
        target: TargetKind::Bucket,
        requires_existing_bucket: true,
    },
];

// `OPS` is a static table with one row per `Operation` variant, so the lookup cannot miss;
// `classification_table_covers_every_operation` checks the table against the classifier (#534).
#[allow(clippy::expect_used)]
pub fn spec(op: Operation) -> &'static OpSpec {
    OPS.iter().find(|s| s.op == op).expect("every Operation variant has an OpSpec row")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClassifyRefusal {
    NotImplemented(&'static str),
    MethodNotAllowed(&'static str),
}

const BUILT_SUBRESOURCES: &[&str] = &[
    "versioning",
    "versions",
    "lifecycle",
    "cors",
    "location",
    "uploads",
    "delete",
    "uploadId",
    "partNumber",
    "versionId",
    "tagging",
    "attributes",
    "object-lock",
    "retention",
    "legal-hold",
    "acl",
    "policy",
    "policyStatus",
    "ownershipControls",
    "publicAccessBlock",
    "encryption",
    "logging",
    "durability",
    "website",
    "notary-receipt",
];

const UNBUILT_S3_SUBRESOURCES: &[&str] = &[
    "notification",
    "replication",
    "accelerate",
    "requestPayment",
    "inventory",
    "analytics",
    "metrics",
    "intelligent-tiering",
    "select",
    "restore",
    "torrent",

    "parts",
];

fn extract_subresources(query: &str) -> Result<(Vec<String>, bool), ClassifyRefusal> {
    let mut subs = Vec::new();
    let mut is_v2 = false;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_k, raw_v, has_eq) = match pair.split_once('=') {
            Some((k, v)) => (k, v, true),
            None => (pair, "", false),
        };
        let dec_k = percent_decode(raw_k);
        if dec_k == "list-type" && percent_decode(raw_v) == "2" {
            is_v2 = true;
        }
        if BUILT_SUBRESOURCES.contains(&dec_k.as_str()) {
            if !subs.contains(&dec_k) {
                subs.push(dec_k);
            }
        } else if UNBUILT_S3_SUBRESOURCES.contains(&dec_k.as_str()) || !has_eq {
            return Err(ClassifyRefusal::NotImplemented("The requested sub-resource is not implemented."));
        }
    }
    subs.sort();
    Ok((subs, is_v2))
}

/// Returns true iff `query` contains the exact (case-sensitive, percent-decoded) subresource `name`.
pub(crate) fn has_exact_subresource(query: &str, name: &str) -> bool {
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let raw_k = pair.split_once('=').map_or(pair, |(k, _)| k);
        if percent_decode(raw_k) == name {
            return true;
        }
    }
    false
}

pub fn classify(
    method: &Method,
    bucket: Option<&str>,
    key: Option<&str>,
    query: &str,
    headers: &HeaderMap,
) -> Result<Operation, ClassifyRefusal> {
    let (subs, is_v2) = extract_subresources(query)?;
    let subs_ref: Vec<&str> = subs.iter().map(|s| s.as_str()).collect();
    let has_copy = headers.contains_key("x-amz-copy-source");

    match (bucket, key) {
        (None, _) => {
            if !subs_ref.is_empty() {
                return Err(ClassifyRefusal::NotImplemented("The requested sub-resource is not implemented."));
            }
            match *method {
                Method::GET => Ok(Operation::ListBuckets),
                _ => Err(ClassifyRefusal::MethodNotAllowed("Method not allowed on service")),
            }
        }
        (Some(_), None) => match (method, subs_ref.as_slice()) {
            (&Method::PUT, ["versioning"]) => Ok(Operation::PutBucketVersioning),
            (&Method::GET, ["versioning"]) => Ok(Operation::GetBucketVersioning),
            (&Method::GET, ["versions"]) => Ok(Operation::ListObjectVersions),
            (&Method::PUT, ["lifecycle"]) => Ok(Operation::PutBucketLifecycle),
            (&Method::GET, ["lifecycle"]) => Ok(Operation::GetBucketLifecycle),
            (&Method::DELETE, ["lifecycle"]) => Ok(Operation::DeleteBucketLifecycle),
            (&Method::PUT, ["cors"]) => Ok(Operation::PutBucketCors),
            (&Method::GET, ["cors"]) => Ok(Operation::GetBucketCors),
            (&Method::DELETE, ["cors"]) => Ok(Operation::DeleteBucketCors),
            (&Method::PUT, ["tagging"]) => Ok(Operation::PutBucketTagging),
            (&Method::GET, ["tagging"]) => Ok(Operation::GetBucketTagging),
            (&Method::DELETE, ["tagging"]) => Ok(Operation::DeleteBucketTagging),
            (&Method::GET, ["object-lock"]) => Ok(Operation::GetObjectLockConfiguration),
            (&Method::PUT, ["object-lock"]) => Ok(Operation::PutObjectLockConfiguration),
            (&Method::GET, ["policy"]) => Ok(Operation::GetBucketPolicy),
            (&Method::PUT, ["policy"]) => Ok(Operation::PutBucketPolicy),
            (&Method::DELETE, ["policy"]) => Ok(Operation::DeleteBucketPolicy),
            (&Method::GET, ["policyStatus"]) => Ok(Operation::GetBucketPolicyStatus),
            (&Method::GET, ["acl"]) => Ok(Operation::GetBucketAcl),
            (&Method::PUT, ["acl"]) => Ok(Operation::PutBucketAcl),
            (&Method::GET, ["ownershipControls"]) => Ok(Operation::GetBucketOwnershipControls),
            (&Method::PUT, ["ownershipControls"]) => Ok(Operation::PutBucketOwnershipControls),
            (&Method::DELETE, ["ownershipControls"]) => Ok(Operation::DeleteBucketOwnershipControls),
            (&Method::GET, ["publicAccessBlock"]) => Ok(Operation::GetPublicAccessBlock),
            (&Method::PUT, ["publicAccessBlock"]) => Ok(Operation::PutPublicAccessBlock),
            (&Method::DELETE, ["publicAccessBlock"]) => Ok(Operation::DeletePublicAccessBlock),
            (&Method::GET, ["encryption"]) => Ok(Operation::GetBucketEncryption),
            (&Method::PUT, ["encryption"]) => Ok(Operation::PutBucketEncryption),
            (&Method::DELETE, ["encryption"]) => Ok(Operation::DeleteBucketEncryption),
            (&Method::GET, ["logging"]) => Ok(Operation::GetBucketLogging),
            (&Method::PUT, ["logging"]) => Ok(Operation::PutBucketLogging),
            (&Method::GET, ["durability"]) => Ok(Operation::GetBucketDurability),
            (&Method::PUT, ["durability"]) => Ok(Operation::PutBucketDurability),
            (&Method::DELETE, ["durability"]) => Ok(Operation::DeleteBucketDurability),
            (&Method::GET, ["website"]) => Ok(Operation::GetBucketWebsite),
            (&Method::PUT, ["website"]) => Ok(Operation::PutBucketWebsite),
            (&Method::DELETE, ["website"]) => Ok(Operation::DeleteBucketWebsite),
            (&Method::OPTIONS, []) => Ok(Operation::CorsPreflight),
            (&Method::GET, ["location"]) => Ok(Operation::GetBucketLocation),
            (&Method::GET, ["uploads"]) => Ok(Operation::ListMultipartUploads),
            (&Method::POST, ["delete"]) => Ok(Operation::DeleteObjects),
            (&Method::POST, []) if post_object::is_form_upload(headers) => Ok(Operation::PostObject),
            (_, s) if !s.is_empty() => Err(ClassifyRefusal::NotImplemented("The requested sub-resource is not implemented.")),
            (&Method::PUT, []) => Ok(Operation::CreateBucket),
            (&Method::DELETE, []) => Ok(Operation::DeleteBucket),
            (&Method::HEAD, []) => Ok(Operation::HeadBucket),
            (&Method::GET, []) => Ok(if is_v2 { Operation::ListObjectsV2 } else { Operation::ListObjects }),
            _ => Err(ClassifyRefusal::MethodNotAllowed("Method not allowed")),
        },
        (Some(_), Some(_)) => match (method, subs_ref.as_slice()) {
            (&Method::POST, ["uploads"]) => Ok(Operation::CreateMultipartUpload),
            (&Method::PUT, ["partNumber", "uploadId"]) => {
                if has_copy {
                    Ok(Operation::UploadPartCopy)
                } else {
                    Ok(Operation::UploadPart)
                }
            }
            (&Method::POST, ["uploadId"]) => Ok(Operation::CompleteMultipartUpload),
            (&Method::DELETE, ["uploadId"]) => Ok(Operation::AbortMultipartUpload),
            (&Method::GET, ["uploadId"]) => Ok(Operation::ListParts),
            (&Method::GET, ["tagging"]) | (&Method::GET, ["tagging", "versionId"]) => Ok(Operation::GetObjectTagging),
            (&Method::PUT, ["tagging"]) | (&Method::PUT, ["tagging", "versionId"]) => Ok(Operation::PutObjectTagging),
            (&Method::DELETE, ["tagging"]) | (&Method::DELETE, ["tagging", "versionId"]) => Ok(Operation::DeleteObjectTagging),
            (&Method::GET, ["attributes"]) | (&Method::GET, ["attributes", "versionId"]) => {
                Ok(Operation::GetObjectAttributes)
            }
            (&Method::GET, ["retention"]) | (&Method::GET, ["retention", "versionId"]) => {
                Ok(Operation::GetObjectRetention)
            }
            (&Method::PUT, ["retention"]) | (&Method::PUT, ["retention", "versionId"]) => {
                Ok(Operation::PutObjectRetention)
            }
            (&Method::GET, ["legal-hold"]) | (&Method::GET, ["legal-hold", "versionId"]) => {
                Ok(Operation::GetObjectLegalHold)
            }
            (&Method::PUT, ["legal-hold"]) | (&Method::PUT, ["legal-hold", "versionId"]) => {
                Ok(Operation::PutObjectLegalHold)
            }
            (&Method::GET, ["acl"]) | (&Method::GET, ["acl", "versionId"]) => Ok(Operation::GetObjectAcl),
            (&Method::PUT, ["acl"]) | (&Method::PUT, ["acl", "versionId"]) => Ok(Operation::PutObjectAcl),
            (&Method::GET, ["notary-receipt"]) | (&Method::GET, ["notary-receipt", "versionId"]) => {
                Ok(Operation::GetObject)
            }
            (_, ["notary-receipt"]) | (_, ["notary-receipt", "versionId"]) => Err(
                ClassifyRefusal::MethodNotAllowed("The specified method is not allowed against this resource."),
            ),
            (&Method::GET, ["versionId"])
            | (&Method::GET, ["partNumber"])
            | (&Method::GET, ["partNumber", "versionId"])
            | (&Method::GET, []) => Ok(Operation::GetObject),
            (&Method::HEAD, ["versionId"])
            | (&Method::HEAD, ["partNumber"])
            | (&Method::HEAD, ["partNumber", "versionId"])
            | (&Method::HEAD, []) => Ok(Operation::HeadObject),
            (&Method::DELETE, ["versionId"]) | (&Method::DELETE, []) => Ok(Operation::DeleteObject),
            (_, s) if !s.is_empty() => Err(ClassifyRefusal::NotImplemented("The requested sub-resource is not implemented.")),
            (&Method::PUT, []) => Ok(if has_copy { Operation::CopyObject } else { Operation::PutObject }),
            (&Method::OPTIONS, []) => Ok(Operation::CorsPreflight),
            _ => Err(ClassifyRefusal::MethodNotAllowed("Method not allowed")),
        },
    }
}

pub fn iam_requirements(
    op: Operation,
    bucket: Option<&str>,
    key: Option<&str>,
    copy_source: Option<&str>,
) -> Vec<(&'static str, String)> {
    let s = spec(op);
    let Some(action) = s.iam_action else {
        return vec![];
    };
    let resource = match (s.target, bucket, key) {
        (TargetKind::Service, _, _) => "arn:aws:s3:::*".to_string(),
        (TargetKind::Bucket, Some(b), _) => format!("arn:aws:s3:::{}", b),
        (TargetKind::Object, Some(b), Some(k)) => format!("arn:aws:s3:::{}/{}", b, k),
        _ => return vec![],
    };
    let mut out = vec![(action, resource)];
    if matches!(op, Operation::CopyObject | Operation::UploadPartCopy) {
        if let Some(src) = copy_source {
            let src = percent_decode_path(src.split('?').next().unwrap_or(src));
            out.push(("s3:GetObject", format!("arn:aws:s3:::{}", src.trim_start_matches('/'))));
        }
    }
    out
}

pub struct Classified<B = hyper::body::Incoming> {
    pub op: Operation,
    pub bucket: Option<String>,
    pub key: Option<String>,
    pub query: String,
    pub query_map: HashMap<String, String>,
    pub parts: hyper::http::request::Parts,
    pub body: B,
    /// PostObject only: the form read by `post_object::read_form` (#119).
    pub form: Option<Box<post_object::PostForm>>,
}

pub struct Authenticated<B = hyper::body::Incoming> {
    pub classified: Classified<B>,
    pub principal: Principal,
    pub iam: Option<Arc<Iam>>,
}

pub struct CopySourceResolved {
    pub bucket: String,
    pub key: String,
    pub bucket_cfg: Option<Arc<BucketConfig>>,
    pub object_owner: Option<String>,
    pub object_acl: Option<AclGrants>,
    pub object_tags: Vec<(String, String)>,
    pub object_exists: bool,
    pub bucket_exists: bool,
    pub has_version_id: bool,
}

pub struct Resolved<B = hyper::body::Incoming> {
    pub auth: Authenticated<B>,
    pub b_id: Option<u32>,
    pub bucket_cfg: Option<Arc<BucketConfig>>,
    pub object_owner: Option<String>,
    pub object_acl: Option<AclGrants>,
    pub object_tags: Vec<(String, String)>,
    pub object_exists: bool,
    pub copy_source: Option<CopySourceResolved>,
}

pub struct Authorized<B = hyper::body::Incoming> {
    pub resolved: Resolved<B>,
    pub bypass_governance: bool,
}

pub struct Validated<B = hyper::body::Incoming> {
    pub authorized: Authorized<B>,
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub fn classify_request<B>(req: Request<B>) -> Result<Classified<B>, Response<ResponseBody>> {
    let (parts, body) = req.into_parts();
    let path = parts.uri.path();
    let query = parts.uri.query().unwrap_or("").to_string();
    let host_hdr = parts.headers.get(HOST).and_then(|v| v.to_str().ok());
    let (bucket, key) = match parse_s3_target(path, host_hdr) {
        ParsedTarget::Service => (None, None),
        ParsedTarget::Bucket { bucket } => (Some(bucket), None),
        ParsedTarget::Object { bucket, key } => (Some(bucket), Some(key)),
    };

    let op = match classify(&parts.method, bucket.as_deref(), key.as_deref(), &query, &parts.headers) {
        Ok(op) => op,
        Err(ClassifyRefusal::NotImplemented(msg)) => {
            let resource = key.as_deref().or(bucket.as_deref()).unwrap_or("/");
            let xml = s3_error_xml("NotImplemented", msg, resource, "req-not-impl");
            return Err(Response::builder()
                .status(StatusCode::NOT_IMPLEMENTED)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        Err(ClassifyRefusal::MethodNotAllowed(msg)) => {
            let resource = key.as_deref().or(bucket.as_deref()).unwrap_or("/");
            let xml = s3_error_xml("MethodNotAllowed", msg, resource, "req-err");
            return Err(Response::builder()
                .status(StatusCode::METHOD_NOT_ALLOWED)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    };

    let mut query_map = HashMap::new();
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            let dec_k = percent_decode(k);
            let dec_v = percent_decode(v);
            // First-wins matches auth.rs::query_pairs so verifier and handlers read identical values.
            query_map.entry(dec_k.to_lowercase()).or_insert_with(|| dec_v.clone());
            query_map.entry(dec_k).or_insert(dec_v);
        } else if !pair.is_empty() {
            let dec_k = percent_decode(pair);
            query_map.entry(dec_k.to_lowercase()).or_insert_with(String::new);
            query_map.entry(dec_k).or_insert_with(String::new);
        }
    }

    Ok(Classified {
        op,
        bucket,
        key,
        query,
        query_map,
        parts,
        body,
        form: None,
    })
}

fn source_ip_of(parts: &hyper::http::request::Parts) -> Option<String> {
    parts
        .extensions
        .get::<crate::s3_api::RemoteAddr>()
        .map(|ra| ra.0.ip().to_string())
}

fn principal_audit_label(principal: &Principal) -> String {
    match principal {
        Principal::Root => ROOT_ACCOUNT.to_string(),
        Principal::User { account, name, .. } => {
            if account == name {
                name.clone()
            } else {
                format!("{}:{}", account, name)
            }
        }
        Principal::Anonymous => "anonymous".to_string(),
    }
}

fn is_presigned_query(query: &str) -> bool {
    query.split('&').any(|pair| {
        let k = pair.split('=').next().unwrap_or("");
        k.eq_ignore_ascii_case("x-amz-algorithm")
            || k.eq_ignore_ascii_case("x-amz-signature")
            || k.eq_ignore_ascii_case("x-amz-credential")
    })
}

fn detect_auth_type(parts: &hyper::http::request::Parts, query: &str, op: Operation) -> &'static str {
    if parts.extensions.get::<crate::tls::ClientCert>().is_some() {
        return "mtls_spiffe";
    }
    if op == Operation::PostObject {
        return "sigv4_post_form";
    }
    if is_presigned_query(query) {
        return "sigv4_presigned";
    }
    if parts.headers.contains_key(hyper::header::AUTHORIZATION) {
        return "sigv4_header";
    }
    "anonymous"
}

#[allow(clippy::too_many_arguments)]
fn emit_auth_denial<B>(
    state: &S3ServiceState,
    c: &Classified<B>,
    event_type: &str,
    auth_type: &str,
    principal: Option<String>,
    http_status: u16,
    error_code: &str,
    reason: Option<&str>,
    spiffe_uris: Option<&[String]>,
) {
    if !state.has_security_audit() {
        return;
    }
    let mut req_secrets = crate::security_audit::RequestSecrets::from_request(&c.parts.headers, &c.query);
    if let Some(form) = c.form.as_deref() {
        for field in [
            "x-amz-signature",
            "signature",
            "x-amz-security-token",
            crate::sse::HDR_SSE_C_KEY,
            crate::sse::HDR_SSE_C_KEY_MD5,
        ] {
            if let Some(v) = form.fields.get(field) {
                req_secrets.push_extra(v);
            }
        }
    }
    let mut ev = crate::security_audit::SecurityAuditEvent::new(
        crate::security_audit::SecurityAuditCategory::AuthDenial,
        event_type,
        crate::security_audit::SecurityAuditSeverity::Warning,
        crate::security_audit::SecurityAuditOutcome::Denied,
    )
    .with_operation(spec(c.op).name)
    .with_method(c.parts.method.as_str())
    .with_bucket(c.bucket.as_deref())
    .with_key(c.key.as_deref())
    .with_principal(principal)
    .with_source_ip(source_ip_of(&c.parts))
    .with_auth_type(auth_type)
    .with_http_status(http_status)
    .with_error_code(error_code);
    if let Some(r) = reason {
        ev = ev.with_reason(r);
    }
    if let Some(uris) = spiffe_uris {
        ev = ev.with_detail("spiffe_uris", serde_json::json!(uris));
    }
    state.emit_security_audit_with_secrets(ev, &req_secrets);
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub fn authenticate<B>(state: &S3ServiceState, c: Classified<B>) -> Result<Authenticated<B>, Response<ResponseBody>> {
    let now_sec = state.sample_clock().0 / 1_000_000_000;
    let iam = state.iam.read().as_ref().map(|r| {
        state.sigv4_cache.sync_iam_generation(r.generation());
        r.current()
    });
    if c.op == Operation::CorsPreflight {
        return Ok(Authenticated { classified: c, principal: Principal::Anonymous, iam });
    }
    if c.op == Operation::PostObject {
        return authenticate_form(state, c);
    }
    let path = c.parts.uri.path();
    let principal = match crate::auth::authenticate_with(
        &state.auth,
        iam.as_deref(),
        &state.sigv4_cache,
        c.parts.method.as_str(),
        path,
        &c.query,
        &c.parts.headers,
        now_sec,
    ) {
        Ok(p) => p,
        Err(code) => {
            let status = match code {
                "AuthorizationHeaderMalformed"
                | "AuthorizationQueryParametersError"
                | "InvalidArgument" => StatusCode::BAD_REQUEST,
                _ => StatusCode::FORBIDDEN,
            };
            let presigned = is_presigned_query(&c.query);
            let event_type = if presigned {
                "presigned_auth_denied"
            } else {
                "sigv4_auth_denied"
            };
            let auth_type = if presigned { "sigv4_presigned" } else { "sigv4_header" };
            let claimed = crate::request_log::claimed_access_key(
                c.parts.headers.get("authorization").and_then(|v| v.to_str().ok()),
                &c.query,
            );
            emit_auth_denial(
                state,
                &c,
                event_type,
                auth_type,
                (claimed != "-").then_some(claimed),
                status.as_u16(),
                code,
                Some("Authentication failed"),
                None,
            );
            let xml = s3_error_xml(code, "Authentication failed", path, "req-auth");
            return Err(Response::builder()
                .status(status)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    };
    let principal = with_client_cert(state, &c, iam.as_deref(), principal, path)?;
    let principal_label = principal_audit_label(&principal);
    crate::request_log::note_principal(principal_label);
    Ok(Authenticated { classified: c, principal, iam })
}

/// Folds the connection's verified client certificate into who signed the request (#360,
/// owner decision rule 2 A). Without a certificate `signed` stands. With one, it must name an
/// IAM user (`client_cert_uri`); an unsigned request becomes that user, and a signed one stands
/// only when the signature names the same user. `Principal::Root` is intentionally refused when
/// a client certificate is presented because root keys are not bound to a SPIFFE IAM user.
/// Anything else is `403 AccessDenied`.
#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
fn with_client_cert<B>(
    state: &S3ServiceState,
    c: &Classified<B>,
    iam: Option<&crate::iam::Iam>,
    signed: Principal,
    path: &str,
) -> Result<Principal, Response<ResponseBody>> {
    let Some(cert) = c.parts.extensions.get::<crate::tls::ClientCert>() else { return Ok(signed) };
    let mapped = iam.and_then(|i| i.user_by_cert_uris(&cert.uris)).map(|u| Principal::User {
        account: u.account.clone(),
        name: u.name.clone(),
        id: u.id.clone(),
    });
    match (mapped, signed) {
        (Some(user), Principal::Anonymous) => Ok(user),
        (Some(user), signed) if user == signed => Ok(user),
        (_, signed) => {
            emit_auth_denial(
                state,
                c,
                "mtls_spiffe_denied",
                "mtls_spiffe",
                Some(principal_audit_label(&signed)),
                403,
                "AccessDenied",
                Some("The client certificate names no user, or another user than the signature"),
                Some(&cert.uris),
            );
            let xml = s3_error_xml("AccessDenied", "The client certificate names no user, or another user than the signature", path, "req-auth");
            Err(Response::builder()
                .status(StatusCode::FORBIDDEN)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500())
        }
    }
}

/// The authenticate stage for a form: the form's own signature stands in for the
/// Authorization header. A signed form's policy is checked here too, once its signature is
/// known to be good, so nothing the policy refuses reaches storage.
#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
fn authenticate_form<B>(state: &S3ServiceState, mut c: Classified<B>) -> Result<Authenticated<B>, Response<ResponseBody>> {
    let path = c.parts.uri.path().to_string();
    // Reject stacked/ambiguous credentials: PostObject authenticates via multipart form fields,
    // never alongside an Authorization header or presigned query parameters.
    let has_auth_header = c.parts.headers.contains_key(hyper::header::AUTHORIZATION);
    let has_presigned_query = c.parts.uri.query().is_some_and(|q| {
        q.split('&').any(|pair| {
            let k = pair.split('=').next().unwrap_or("");
            k.eq_ignore_ascii_case("x-amz-signature")
                || k.eq_ignore_ascii_case("x-amz-algorithm")
                || k.eq_ignore_ascii_case("x-amz-credential")
                || k.eq_ignore_ascii_case("signature")
                || k.eq_ignore_ascii_case("awsaccesskeyid")
        })
    });
    if has_auth_header || has_presigned_query {
        emit_auth_denial(
            state,
            &c,
            "post_form_auth_denied",
            "sigv4_post_form",
            None,
            400,
            "InvalidArgument",
            Some("Only one auth mechanism allowed"),
            None,
        );
        return Err(crate::bad_request(
            "InvalidArgument",
            "Only one auth mechanism allowed; only the X-Amz-Algorithm query parameter, Signature query string parameter or the Authorization header should be specified",
            &path,
        ));
    }
    let iam = state.iam.read().as_ref().map(|r| {
        state.sigv4_cache.sync_iam_generation(r.generation());
        r.current()
    });
    let now = state.sample_clock().0 / 1_000_000_000;
    let sig_check: Result<(Principal, Option<crate::post_object::Policy>), Refusal> = (|| {
        let Some(form) = c.form.as_ref() else {
            return Err(Refusal {
                status: 500,
                code: "InternalError",
                why: "PostObject reached authentication without its form",
            });
        };
        let signature = crate::post_object::read_signature(&form.fields)?;
        let no_keys = state.auth.credentials.is_none() && iam.as_deref().is_none_or(|i| i.is_empty());
        let principal = match &signature {
            None => Principal::Anonymous,
            Some(_) if no_keys && state.auth.allow_anonymous => Principal::Anonymous,
            Some(_) if no_keys => return Err(crate::post_object::UNKNOWN_KEY),
            Some(sig) => {
                let (principal, secret) = crate::auth::secret_for(&state.auth, iam.as_deref(), &sig.access_key)
                    .ok_or(crate::post_object::UNKNOWN_KEY)?;
                let want = crate::post_object::expected_signature(&state.sigv4_cache, secret, sig);
                if !crate::auth::constant_time_eq(&want, &sig.signature) {
                    return Err(crate::post_object::BAD_SIGNATURE);
                }
                principal
            }
        };
        let policy = if signature.is_some() {
            let bucket = c.bucket.as_deref().unwrap_or("");
            let key = c.key.as_deref().unwrap_or("");
            let policy = crate::post_object::parse_policy(form.fields.get("policy").unwrap_or(""))?;
            crate::post_object::check_policy(&policy, &form.fields, bucket, key, now)?;
            Some(policy)
        } else {
            None
        };
        Ok((principal, policy))
    })();
    let (principal, policy) = match sig_check {
        Ok(ok) => ok,
        Err(r) => {
            if r.status == 500 {
                return Err(internal_error(r.why));
            }
            emit_auth_denial(
                state,
                &c,
                "post_form_auth_denied",
                "sigv4_post_form",
                None,
                r.status,
                r.code,
                Some(r.why),
                None,
            );
            return Err(post_object::refusal_response(r, &path));
        }
    };
    if let (Some(form), Some(pol)) = (c.form.as_mut(), policy) {
        form.policy = Some(pol);
    }
    let principal = with_client_cert(state, &c, iam.as_deref(), principal, &path)?;
    crate::request_log::note_principal(principal_audit_label(&principal));
    Ok(Authenticated { classified: c, principal, iam })
}

/// Parsed `x-amz-copy-source` header components (`bucket`, `key`, optional `versionId`) (#152, #445).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCopySource {
    pub bucket: String,
    pub key: String,
    pub version_id: Option<String>,
}

/// Parses an `x-amz-copy-source` header value into bucket, key, and optional `versionId`.
pub fn parse_copy_source(raw: &str) -> Option<ParsedCopySource> {
    let (copy_path, copy_query) = raw.split_once('?').unwrap_or((raw, ""));
    let version_id = copy_query
        .split('&')
        .find_map(|kv| kv.strip_prefix("versionId="))
        .map(percent_decode_path);
    let decoded = percent_decode_path(copy_path);
    let trimmed = decoded.trim_start_matches('/');
    let (bucket, key) = trimmed.split_once('/')?;
    if bucket.is_empty() || key.is_empty() {
        return None;
    }
    Some(ParsedCopySource {
        bucket: bucket.to_string(),
        key: key.to_string(),
        version_id,
    })
}

struct ResolvedObjectMeta {
    exists: bool,
    owner: Option<String>,
    acl: Option<AclGrants>,
    tags: Vec<(String, String)>,
}

fn resolve_object_meta(
    state: &S3ServiceState,
    b_id: u32,
    key: &str,
    vid: Option<&str>,
) -> Result<ResolvedObjectMeta, crate::volume::VolumeError> {
    let empty = ResolvedObjectMeta {
        exists: false,
        owner: None,
        acl: None,
        tags: Vec::new(),
    };
    let (target_vid, vol_offset, flags) = if vid.is_some() || state.versions.read().has(b_id, key) {
        let id = vid.and_then(crate::versions::parse_id);
        if vid.is_some() && id.is_none() {
            return Ok(empty);
        }
        let Some(v) = object::find_version(state, b_id, key, id) else {
            return Ok(empty);
        };
        if v.marker && vid.is_none() {
            return Ok(empty);
        }
        (v.id(), v.vol_offset, v.flags)
    } else {
        let m = match state.engine.read().get_object(b_id, key.as_bytes()) {
            Ok(m) => m,
            Err(crate::meta_index::ERR_SPILL) => {
                return Err(crate::volume::VolumeError::Io(std::io::Error::other(
                    "spill index lookup failed during authorization",
                )));
            }
            Err(_) => return Ok(empty),
        };
        (0, m.vol_offset, unpack_flags(m.bucket_flags))
    };
    if flags & FLAG_ATTRS == 0 && !state.attr_updates.has_updates() {
        return Ok(ResolvedObjectMeta { exists: true, owner: None, acl: None, tags: Vec::new() });
    }
    let view = state.object_view_for(b_id, key, target_vid, vol_offset, flags)?;
    let owner = view.attrs.owner().map(str::to_string);
    let acl = view
        .attrs
        .acl_xml()
        .and_then(|x| crate::acl::parse_acl_xml_structural(x).ok())
        .map(|a| a.to_authz_grants());
    let tags = view
        .attrs
        .tag_set()
        .map(|ts| ts.tags.into_iter().map(|t| (t.key, t.value)).collect())
        .unwrap_or_default();
    Ok(ResolvedObjectMeta {
        exists: true,
        owner,
        acl,
        tags,
    })
}

fn meta_read_error_response(
    op: Operation,
    key: &str,
    err: crate::volume::VolumeError,
) -> Response<ResponseBody> {
    if op == Operation::HeadObject {
        return Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500();
    }
    crate::s3_api::internal_error_response(
        key,
        &format!("could not read object metadata for authorization: {:?}", err),
    )
}

fn bucket_not_found_response(op: Operation, bucket: &str) -> Response<ResponseBody> {
    if op == Operation::HeadBucket {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header(CONTENT_LENGTH, "0")
            .body(empty_body())
            .or_500();
    }
    let xml = s3_error_xml("NoSuchBucket", "The specified bucket does not exist", bucket, "req-bucket");
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500()
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub fn resolve_bucket<B>(state: &S3ServiceState, a: Authenticated<B>) -> Result<Resolved<B>, Response<ResponseBody>> {
    let s = spec(a.classified.op);
    if !s.requires_existing_bucket {
        return Ok(Resolved {
            auth: a,
            b_id: None,
            bucket_cfg: None,
            object_owner: None,
            object_acl: None,
            object_tags: Vec::new(),
            object_exists: false,
            copy_source: None,
        });
    }
    let Some(bucket) = a.classified.bucket.as_deref() else {
        return Err(internal_error("a bucket operation reached its handler without a bucket name"));
    };
    let b_id = match state.engine.read().lookup_bucket(bucket) {
        Ok(id) => id,
        Err(_) => return Err(bucket_not_found_response(a.classified.op, bucket)),
    };
    let bucket_cfg = state.bucket_config_reader.load_bucket(b_id);
    let ownership = bucket_cfg
        .as_ref()
        .map_or(state.default_bucket_ownership, |c| c.ownership_or(state.default_bucket_ownership));
    let (object_owner, object_acl, object_tags, object_exists) = if s.target == TargetKind::Object
        && matches!(
            a.classified.op,
            Operation::GetObject
                | Operation::HeadObject
                | Operation::GetObjectAttributes
                | Operation::DeleteObject
                | Operation::GetObjectTagging
                | Operation::PutObjectTagging
                | Operation::DeleteObjectTagging
                | Operation::GetObjectRetention
                | Operation::PutObjectRetention
                | Operation::GetObjectLegalHold
                | Operation::PutObjectLegalHold
                | Operation::GetObjectAcl
                | Operation::PutObjectAcl
        ) {
        let vid = a.classified.query_map.get("versionId").map(String::as_str);
        if let Some(k) = a.classified.key.as_deref() {
            let meta = match resolve_object_meta(state, b_id, k, vid) {
                Ok(m) => m,
                Err(e) => return Err(meta_read_error_response(a.classified.op, k, e)),
            };
            let owner = if ownership != BucketOwnership::BucketOwnerEnforced {
                meta.owner
            } else {
                None
            };
            (owner, meta.acl, meta.tags, meta.exists)
        } else {
            (None, None, Vec::new(), false)
        }
    } else {
        (None, None, Vec::new(), false)
    };

    let copy_source = if matches!(
        a.classified.op,
        Operation::CopyObject | Operation::UploadPartCopy
    ) {
        if let Some(src) = a
            .classified
            .parts
            .headers
            .get("x-amz-copy-source")
            .and_then(|v| v.to_str().ok())
            .and_then(parse_copy_source)
        {
            match state.engine.read().lookup_bucket(&src.bucket) {
                Ok(src_b_id) => {
                    let src_cfg = state.bucket_config_reader.load_bucket(src_b_id);
                    let src_ownership = src_cfg
                        .as_ref()
                        .map_or(state.default_bucket_ownership, |c| c.ownership_or(state.default_bucket_ownership));
                    let src_meta = match resolve_object_meta(state, src_b_id, &src.key, src.version_id.as_deref()) {
                        Ok(m) => m,
                        Err(e) => return Err(meta_read_error_response(a.classified.op, &src.key, e)),
                    };
                    let src_obj_owner = if src_ownership != BucketOwnership::BucketOwnerEnforced {
                        src_meta.owner
                    } else {
                        None
                    };
                    Some(CopySourceResolved {
                        bucket: src.bucket,
                        key: src.key,
                        bucket_cfg: src_cfg,
                        object_owner: src_obj_owner,
                        object_acl: src_meta.acl,
                        object_tags: src_meta.tags,
                        object_exists: src_meta.exists,
                        bucket_exists: true,
                        has_version_id: src.version_id.is_some(),
                    })
                }
                Err(_) => Some(CopySourceResolved {
                    bucket: src.bucket,
                    key: src.key,
                    bucket_cfg: None,
                    object_owner: None,
                    object_acl: None,
                    object_tags: Vec::new(),
                    object_exists: false,
                    bucket_exists: false,
                    has_version_id: src.version_id.is_some(),
                }),
            }
        } else {
            None
        }
    } else {
        None
    };

    Ok(Resolved {
        auth: a,
        b_id: Some(b_id),
        bucket_cfg,
        object_owner,
        object_acl,
        object_tags,
        object_exists,
        copy_source,
    })
}

fn record_authz_reason(reason: &'static str) {
    crate::request_log::note_authz_reason(reason);
    tracing::Span::current().record("authz_reason", reason);
}

/// Returns the effective IAM action for `op`, dispatching `s3:*ObjectVersion*` when a
/// `versionId` query parameter is present (C6).
pub fn effective_iam_action(op: Operation, has_version_id: bool) -> Option<&'static str> {
    if has_version_id {
        match op {
            Operation::GetObject | Operation::HeadObject => return Some("s3:GetObjectVersion"),
            Operation::DeleteObject => return Some("s3:DeleteObjectVersion"),
            Operation::GetObjectAcl => return Some("s3:GetObjectVersionAcl"),
            Operation::PutObjectAcl => return Some("s3:PutObjectVersionAcl"),
            Operation::GetObjectTagging => return Some("s3:GetObjectVersionTagging"),
            Operation::PutObjectTagging => return Some("s3:PutObjectVersionTagging"),
            Operation::DeleteObjectTagging => return Some("s3:DeleteObjectVersionTagging"),
            Operation::GetObjectAttributes => return Some("s3:GetObjectVersionAttributes"),
            _ => {}
        }
    }
    spec(op).iam_action
}

fn identity_policy_for(
    principal: &Principal,
    iam: Option<&Iam>,
    op: Operation,
    bucket: Option<&str>,
    key: Option<&str>,
    has_version_id: bool,
) -> PolicyMatch {
    let Principal::User { name, .. } = principal else {
        return PolicyMatch::NoOpinion;
    };
    let Some(iam) = iam else {
        return PolicyMatch::NoOpinion;
    };
    if op == Operation::DeleteObjects {
        return match bucket {
            Some(b) => iam.may_delete_in_bucket(name, b),
            None => PolicyMatch::NoOpinion,
        };
    }
    let s = spec(op);
    let Some(action) = effective_iam_action(op, has_version_id) else {
        return PolicyMatch::NoOpinion;
    };
    let resource = match (s.target, bucket, key) {
        (TargetKind::Service, _, _) => "arn:aws:s3:::*".to_string(),
        (TargetKind::Bucket, Some(b), _) => format!("arn:aws:s3:::{}", b),
        (TargetKind::Object, Some(b), Some(k)) => format!("arn:aws:s3:::{}/{}", b, k),
        _ => return PolicyMatch::NoOpinion,
    };
    iam.evaluate_user(name, action, &resource)
}

fn policy_actions_for(op: Operation, has_version_id: bool) -> Vec<&'static str> {
    if op == Operation::DeleteObjects {
        return vec!["s3:DeleteObject", "s3:DeleteObjectVersion"];
    }
    let real = match op {
        Operation::ListObjectVersions => Some("s3:ListBucketVersions"),
        Operation::GetBucketVersioning => Some("s3:GetBucketVersioning"),
        Operation::PutBucketVersioning => Some("s3:PutBucketVersioning"),
        Operation::GetBucketLocation => Some("s3:GetBucketLocation"),
        Operation::GetBucketCors => Some("s3:GetBucketCors"),
        Operation::PutBucketCors | Operation::DeleteBucketCors => Some("s3:PutBucketCors"),
        Operation::GetBucketTagging => Some("s3:GetBucketTagging"),
        Operation::PutBucketTagging | Operation::DeleteBucketTagging => Some("s3:PutBucketTagging"),
        _ => effective_iam_action(op, has_version_id),
    };
    real.into_iter().collect()
}

fn parse_request_tags_list(
    op: Operation,
    headers: &HeaderMap,
    form: Option<&post_object::PostForm>,
) -> Vec<(String, String)> {
    let mut out = Vec::new();
    if op == Operation::PostObject {
        if let Some(f) = form {
            if let Some(xml) = f.fields.get("tagging") {
                if let Ok(ts) = crate::tagging::parse_tagging_xml(xml, crate::tagging::Scope::Object) {
                    for t in ts.tags {
                        out.push((t.key, t.value));
                    }
                }
            }
        }
        return out;
    }
    if op == Operation::CopyObject {
        let replace = headers
            .get("x-amz-tagging-directive")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|d| d.trim().eq_ignore_ascii_case("REPLACE"));
        if !replace {
            return out;
        }
    }
    if let Some(raw) = headers.get("x-amz-tagging").and_then(|v| v.to_str().ok()) {
        for pair in raw.split('&').filter(|s| !s.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            out.push((percent_decode(k), percent_decode(v)));
        }
    }
    out
}

fn evaluate_bucket_policy_actions(
    cfg: Option<&BucketConfig>,
    principal: &Principal,
    actions: &[&str],
    resource: &str,
    ctx: &crate::policy::PolicyRequestContext<'_>,
) -> BucketPolicyDecision {
    let Some(cfg) = cfg else {
        return BucketPolicyDecision::none();
    };
    let Some(policy) = cfg.bucket_policy() else {
        return BucketPolicyDecision::none();
    };
    policy.evaluate(principal, actions, resource, ctx)
}

fn evaluate_bucket_policy_decision(
    cfg: Option<&BucketConfig>,
    principal: &Principal,
    op: Operation,
    bucket: &str,
    key: Option<&str>,
    has_version_id: bool,
    ctx: &crate::policy::PolicyRequestContext<'_>,
) -> BucketPolicyDecision {
    let resource = match (spec(op).target, key) {
        (TargetKind::Object, Some(k)) => format!("arn:aws:s3:::{}/{}", bucket, k),
        _ => format!("arn:aws:s3:::{}", bucket),
    };
    let actions = policy_actions_for(op, has_version_id);
    evaluate_bucket_policy_actions(cfg, principal, &actions, &resource, ctx)
}

#[allow(clippy::too_many_arguments)]
fn bucket_target_for<'a>(
    name: &'a str,
    cfg: Option<&'a BucketConfig>,
    default_ownership: BucketOwnership,
    policy: BucketPolicyDecision,
    bucket_acl: &'a AclGrants,
) -> BucketTarget<'a> {
    match cfg {
        Some(c) => BucketTarget {
            name,
            owner_account: c.effective_owner(),
            ownership: c.ownership_or(default_ownership),
            public_access_block: c.public_access_block(),
            policy,
            acl: bucket_acl,
        },
        None => BucketTarget {
            name,
            owner_account: ROOT_ACCOUNT,
            ownership: default_ownership,
            public_access_block: PublicAccessBlock::default(),
            policy,
            acl: bucket_acl,
        },
    }
}

fn expected_owner_matches(expected: &str, owner_account: &str, iam: Option<&Iam>) -> bool {
    let owner_id = crate::acl::owner_for_account(owner_account, iam).id;
    expected == owner_id || expected == owner_account
}

fn access_denied_response(path: &str) -> Response<ResponseBody> {
    let xml = s3_error_xml("AccessDenied", "Access Denied", path, "req-authz");
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .header(CONTENT_TYPE, "application/xml")
        .body(full_body(Bytes::from(xml)))
        .or_500()
}

fn audit_and_deny<B>(
    state: &S3ServiceState,
    c: &Classified<B>,
    principal: &Principal,
    reason: &str,
) -> Response<ResponseBody> {
    emit_auth_denial(
        state,
        c,
        "authz_denied",
        detect_auth_type(&c.parts, &c.query, c.op),
        Some(principal_audit_label(principal)),
        403,
        "AccessDenied",
        Some(reason),
        None,
    );
    access_denied_response(c.parts.uri.path())
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub fn authorize<B>(state: &S3ServiceState, r: Resolved<B>) -> Result<Authorized<B>, Response<ResponseBody>> {
    let c = &r.auth.classified;
    if c.op == Operation::CorsPreflight {
        record_authz_reason("cors-preflight");
        return Ok(Authorized {
            resolved: r,
            bypass_governance: false,
        });
    }
    let wants_bypass = matches!(c.op, Operation::PutObjectRetention | Operation::DeleteObject)
        && crate::object_lock::parse_bypass_governance_header(&c.parts.headers);
    if c.op == Operation::ListBuckets
        && state.auth.allow_anonymous
        && state.auth.credentials.is_none()
        && matches!(r.auth.principal, Principal::Anonymous)
        && r.auth.iam.as_deref().is_none_or(|i| i.is_empty())
    {
        record_authz_reason("allow-anonymous");
        return Ok(Authorized {
            resolved: r,
            bypass_governance: false,
        });
    }

    if c.op == Operation::ListBuckets && matches!(r.auth.principal, Principal::Anonymous) {
        record_authz_reason("anonymous-list-buckets-empty");
        return Ok(Authorized {
            resolved: r,
            bypass_governance: false,
        });
    }

    if r.b_id.is_some() {
        if let Some(raw_expected) = c.parts.headers.get("x-amz-expected-bucket-owner") {
            let Ok(expected) = raw_expected.to_str() else {
                return Err(crate::s3_api::bad_request(
                    "InvalidArgument",
                    "Invalid x-amz-expected-bucket-owner header",
                    c.parts.uri.path(),
                ));
            };
            let actual = r.bucket_cfg.as_deref().map_or(ROOT_ACCOUNT, |cfg| cfg.effective_owner());
            if !expected_owner_matches(expected, actual, r.auth.iam.as_deref()) {
                return Err(audit_and_deny(state, c, &r.auth.principal, "expected-bucket-owner-mismatch"));
            }
        }
    }

    let hdr = |k: &str| c.parts.headers.get(k).and_then(|v| v.to_str().ok());
    let grant_vals = |k: &str| -> Result<Vec<&str>, Response<ResponseBody>> {
        let mut vals = Vec::new();
        for hv in c.parts.headers.get_all(k) {
            let Ok(s) = hv.to_str() else {
                return Err(crate::s3_api::bad_request(
                    "InvalidArgument",
                    "Invalid header value",
                    c.parts.uri.path(),
                ));
            };
            vals.push(s);
        }
        Ok(vals)
    };
    let grant_read = grant_vals("x-amz-grant-read")?;
    let grant_write = grant_vals("x-amz-grant-write")?;
    let grant_read_acp = grant_vals("x-amz-grant-read-acp")?;
    let grant_write_acp = grant_vals("x-amz-grant-write-acp")?;
    let grant_full_control = grant_vals("x-amz-grant-full-control")?;
    let qstr = |k: &str| c.query_map.get(k).map(|s| s.as_str());
    let req_tags = parse_request_tags_list(c.op, &c.parts.headers, c.form.as_deref());
    let src_ip_owned = c
        .parts
        .extensions
        .get::<crate::s3_api::RemoteAddr>()
        .map(|ra| ra.0.ip().to_string());
    let copy_src_norm = r
        .copy_source
        .as_ref()
        .map(|s| format!("{}/{}", s.bucket, s.key));
    let form_acl = c
        .form
        .as_deref()
        .and_then(|f| f.fields.get("acl"));
    let pctx_acl = if c.op == Operation::PostObject {
        form_acl
    } else {
        if let Some(raw_acl) = c.parts.headers.get("x-amz-acl") {
            if raw_acl.to_str().is_err() {
                return Err(crate::s3_api::bad_request(
                    "InvalidArgument",
                    "Invalid x-amz-acl header",
                    c.parts.uri.path(),
                ));
            }
        }
        hdr("x-amz-acl").or(form_acl)
    };

    let form_field = |k: &str| c.form.as_deref().and_then(|f| f.fields.get(k));
    let pctx_sse = if c.op == Operation::PostObject {
        form_field("x-amz-server-side-encryption")
    } else {
        hdr("x-amz-server-side-encryption")
    };
    let pctx_sse_kms = if c.op == Operation::PostObject {
        form_field("x-amz-server-side-encryption-aws-kms-key-id")
    } else {
        hdr("x-amz-server-side-encryption-aws-kms-key-id")
    };
    let pctx_sse_c_alg = if c.op == Operation::PostObject {
        form_field("x-amz-server-side-encryption-customer-algorithm")
    } else {
        hdr("x-amz-server-side-encryption-customer-algorithm")
    };

    let secure_transport = c
        .parts
        .extensions
        .get::<crate::reactor::ConnectionInfo>()
        .is_some_and(|ci| ci.tls);
    let pctx = crate::policy::PolicyRequestContext {
        acl: pctx_acl,
        grant_read: &grant_read,
        grant_write: &grant_write,
        grant_read_acp: &grant_read_acp,
        grant_write_acp: &grant_write_acp,
        grant_full_control: &grant_full_control,
        sse: pctx_sse,
        sse_kms_key_id: pctx_sse_kms,
        sse_c_alg: pctx_sse_c_alg,
        copy_source: copy_src_norm.as_deref(),
        metadata_directive: hdr("x-amz-metadata-directive"),
        tagging_directive: hdr("x-amz-tagging-directive"),
        existing_tags: &r.object_tags,
        request_tags: &req_tags,
        prefix: qstr("prefix"),
        delimiter: qstr("delimiter"),
        max_keys: qstr("max-keys"),
        secure_transport,
        source_ip: src_ip_owned.as_deref(),
        referer: hdr("referer"),
        now_epoch_secs: state.sample_clock().0 / 1_000_000_000,
        source_arn: None,
        source_account: None,
    };

    let default_own = state.default_bucket_ownership;
    let bucket_acl_grants = r
        .bucket_cfg
        .as_deref()
        .and_then(|cfg| cfg.acl())
        .map(|a| a.to_authz_grants())
        .unwrap_or_default();
    let has_version_id = c.query_map.contains_key("versionId");
    let bucket_pol_decision = match (r.b_id, c.bucket.as_deref()) {
        (Some(_), Some(b)) => evaluate_bucket_policy_decision(
            r.bucket_cfg.as_deref(),
            &r.auth.principal,
            c.op,
            b,
            c.key.as_deref(),
            has_version_id,
            &pctx,
        ),
        _ => BucketPolicyDecision::none(),
    };
    let bucket_target = if r.b_id.is_some() {
        c.bucket.as_deref().map(|b| {
            bucket_target_for(
                b,
                r.bucket_cfg.as_deref(),
                default_own,
                bucket_pol_decision,
                &bucket_acl_grants,
            )
        })
    } else {
        None
    };
    let empty_acl = AclGrants::default();
    let object_acl = r.object_acl.as_ref().unwrap_or(&empty_acl);
    let is_bucket_write_op = matches!(
        c.op,
        Operation::PutObject
            | Operation::PostObject
            | Operation::CopyObject
            | Operation::DeleteObject
            | Operation::CreateMultipartUpload
            | Operation::UploadPart
            | Operation::UploadPartCopy
            | Operation::CompleteMultipartUpload
            | Operation::AbortMultipartUpload
    );
    let object_target = if spec(c.op).target == TargetKind::Object && r.object_exists && !is_bucket_write_op {
        c.key.as_deref().map(|k| ObjectTarget {
            key: k,
            owner_account: r
                .object_owner
                .as_deref()
                .or_else(|| bucket_target.as_ref().map(|b| b.owner_account))
                .unwrap_or(ROOT_ACCOUNT),
            acl: object_acl,
        })
    } else {
        None
    };
    let id_pol = identity_policy_for(
        &r.auth.principal,
        r.auth.iam.as_deref(),
        c.op,
        c.bucket.as_deref(),
        c.key.as_deref(),
        has_version_id,
    );
    let ctx = AuthzContext {
        identity_policy: id_pol,
        _marker: PhantomData,
    };
    let decision = crate::authz::authorize(
        &r.auth.principal,
        c.op,
        bucket_target.as_ref(),
        object_target.as_ref(),
        &ctx,
    );
    record_authz_reason(decision.reason().as_str());
    let mut bypassed_allow_anonymous = false;
    if matches!(decision, Decision::Deny { .. }) {
        // S3 returns 404 NoSuchKey for GetObject/HeadObject on a missing object whenever the caller
        // has `s3:ListBucket` permission matching `s3:prefix = key` (`test_head_object_404_with_policy_prefix`
        // and `test_object_raw_get_object_gone`). Never override explicit Deny.
        let allow_missing_404 = matches!(decision, Decision::Deny { reason: crate::authz::Reason::DefaultDeny, .. })
            && matches!(c.op, Operation::GetObject | Operation::HeadObject)
            && !r.object_exists
            && bucket_target.is_some()
            && c.bucket.is_some()
            && c.key.is_some()
            && {
                // Both are Some: checked just above.
                let b = c.bucket.as_deref().unwrap_or_default();
                let k = c.key.as_deref().unwrap_or_default();
                let mut list_ctx = pctx.clone();
                list_ctx.prefix = Some(k);
                let list_pol = evaluate_bucket_policy_decision(
                    r.bucket_cfg.as_deref(),
                    &r.auth.principal,
                    Operation::ListObjects,
                    b,
                    None,
                    false,
                    &list_ctx,
                );
                let list_b_target = bucket_target_for(
                    b,
                    r.bucket_cfg.as_deref(),
                    default_own,
                    list_pol,
                    &bucket_acl_grants,
                );
                let list_id_pol = identity_policy_for(
                    &r.auth.principal,
                    r.auth.iam.as_deref(),
                    Operation::ListObjects,
                    Some(b),
                    None,
                    false,
                );
                let list_authz_ctx = AuthzContext {
                    identity_policy: list_id_pol,
                    _marker: PhantomData,
                };
                crate::authz::authorize(
                    &r.auth.principal,
                    Operation::ListObjects,
                    Some(&list_b_target),
                    None,
                    &list_authz_ctx,
                )
                .is_allowed()
            };
        if allow_missing_404 {
            // H10: return 404 directly rather than Ok(Authorized) so a concurrent PutObject
            // cannot turn a ListBucket-only 404 probe into a 200 OK secret leak.
            let is_head = c.op == Operation::HeadObject;
            let body = if is_head {
                empty_body()
            } else {
                full_body(Bytes::from(s3_error_xml(
                    "NoSuchKey",
                    "The specified key does not exist.",
                    c.key.as_deref().unwrap_or(""),
                    "req-404",
                )))
            };
            return Err(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(body)
                .or_500());
        }
        {
            let allow_anon_fallback = matches!(decision, Decision::Deny { reason: crate::authz::Reason::DefaultDeny, .. })
                && state.auth.allow_anonymous
                && matches!(r.auth.principal, Principal::Anonymous)
                && r.auth.iam.as_deref().is_none_or(|i| i.is_empty())
                && !bucket_target.as_ref().is_some_and(|b| b.public_access_block.restrict_public_buckets);
            if allow_anon_fallback {
                record_authz_reason("allow-anonymous");
                bypassed_allow_anonymous = true;
            } else {
                let defer_to_delete_keys = c.op == Operation::DeleteObjects
                    && matches!(decision, Decision::Deny { reason: crate::authz::Reason::DefaultDeny, .. })
                    && r.bucket_cfg.as_deref().is_some_and(|cfg| cfg.bucket_policy().is_some());
                if !defer_to_delete_keys {
                    return Err(audit_and_deny(state, c, &r.auth.principal, decision.reason().as_str()));
                }
            }
        }
    }

    if let Some(ref src) = r.copy_source {
        if !src.bucket_exists {
            let xml = s3_error_xml(
                "NoSuchBucket",
                "Source bucket does not exist",
                &src.bucket,
                "req-cp",
            );
            return Err(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        if let Some(raw_expected_src) = c.parts.headers.get("x-amz-copy-source-expected-bucket-owner") {
            let Ok(expected_src) = raw_expected_src.to_str() else {
                return Err(crate::s3_api::bad_request(
                    "InvalidArgument",
                    "Invalid x-amz-copy-source-expected-bucket-owner header",
                    c.parts.uri.path(),
                ));
            };
            let actual_src = src.bucket_cfg.as_deref().map_or(ROOT_ACCOUNT, |cfg| cfg.effective_owner());
            if !expected_owner_matches(expected_src, actual_src, r.auth.iam.as_deref()) {
                return Err(audit_and_deny(
                    state,
                    c,
                    &r.auth.principal,
                    "copy-source-expected-bucket-owner-mismatch",
                ));
            }
        }
        let mut src_pctx = pctx.clone();
        src_pctx.existing_tags = &src.object_tags;
        let src_b_acl = src
            .bucket_cfg
            .as_deref()
            .and_then(|cfg| cfg.acl())
            .map(|a| a.to_authz_grants())
            .unwrap_or_default();
        let src_has_vid = src.has_version_id;
        let src_b_pol = evaluate_bucket_policy_decision(
            src.bucket_cfg.as_deref(),
            &r.auth.principal,
            Operation::GetObject,
            &src.bucket,
            Some(&src.key),
            src_has_vid,
            &src_pctx,
        );
        let src_bucket = bucket_target_for(
            &src.bucket,
            src.bucket_cfg.as_deref(),
            default_own,
            src_b_pol,
            &src_b_acl,
        );
        let src_obj_acl = src.object_acl.as_ref().unwrap_or(&empty_acl);
        let src_object = ObjectTarget {
            key: &src.key,
            owner_account: src.object_owner.as_deref().unwrap_or(src_bucket.owner_account),
            acl: src_obj_acl,
        };
        let src_pol = identity_policy_for(
            &r.auth.principal,
            r.auth.iam.as_deref(),
            Operation::GetObject,
            Some(&src.bucket),
            Some(&src.key),
            src_has_vid,
        );
        let src_ctx = AuthzContext {
            identity_policy: src_pol,
            _marker: PhantomData,
        };
        let src_obj_opt = if src.object_exists { Some(&src_object) } else { None };
        let src_dec = crate::authz::authorize(
            &r.auth.principal,
            Operation::GetObject,
            Some(&src_bucket),
            src_obj_opt,
            &src_ctx,
        );
        if matches!(src_dec, Decision::Deny { .. }) {
            let allow_src_anon_fallback = matches!(
                src_dec,
                Decision::Deny {
                    reason: crate::authz::Reason::DefaultDeny,
                    ..
                }
            ) && state.auth.allow_anonymous
                && matches!(r.auth.principal, Principal::Anonymous)
                && r.auth.iam.as_deref().is_none_or(|i| i.is_empty())
                && !src_bucket.public_access_block.restrict_public_buckets;
            if allow_src_anon_fallback {
                record_authz_reason("allow-anonymous");
            } else {
                record_authz_reason(src_dec.reason().as_str());
                return Err(audit_and_deny(state, c, &r.auth.principal, src_dec.reason().as_str()));
            }
        }
    }

    // C5: Secondary IAM/policy action checks triggered by request headers on write operations
    // (prevents a PutObject-only caller from downgrading bucket default COMPLIANCE retention via
    // x-amz-object-lock-mode: GOVERNANCE, or setting ACLs/legal-hold/tags without permission).
    {
        let mut secondary_actions: Vec<(&'static str, TargetKind)> = Vec::new();
        let has_grant_hdr = c.parts.headers.keys().any(|k| k.as_str().starts_with("x-amz-grant-"));
        match c.op {
            Operation::PutObject
            | Operation::CopyObject
            | Operation::CreateMultipartUpload
            | Operation::PostObject => {
                if c.parts.headers.contains_key("x-amz-object-lock-mode")
                    || c.parts.headers.contains_key("x-amz-object-lock-retain-until-date")
                {
                    secondary_actions.push(("s3:PutObjectRetention", TargetKind::Object));
                }
                if c.parts.headers.contains_key("x-amz-object-lock-legal-hold") {
                    secondary_actions.push(("s3:PutObjectLegalHold", TargetKind::Object));
                }
                let has_acl_hdr = c.parts.headers.contains_key("x-amz-acl")
                    || has_grant_hdr
                    || (c.op == Operation::PostObject
                        && c.form.as_deref().is_some_and(|f| f.fields.get("acl").is_some()));
                if has_acl_hdr {
                    secondary_actions.push(("s3:PutObjectAcl", TargetKind::Object));
                }
                let has_tag_hdr = c.parts.headers.contains_key("x-amz-tagging")
                    || (c.op == Operation::PostObject
                        && c.form.as_deref().is_some_and(|f| f.fields.get("tagging").is_some()));
                if has_tag_hdr {
                    secondary_actions.push(("s3:PutObjectTagging", TargetKind::Object));
                }
            }
            Operation::CreateBucket
                if c.parts.headers.contains_key("x-amz-acl") || has_grant_hdr =>
            {
                secondary_actions.push(("s3:PutBucketAcl", TargetKind::Bucket));
            }
            _ => {}
        }
        for (sec_action, sec_target) in secondary_actions {
            let sec_res_arn = match (sec_target, c.bucket.as_deref(), c.key.as_deref()) {
                (TargetKind::Object, Some(b), Some(k)) => format!("arn:aws:s3:::{}/{}", b, k),
                (TargetKind::Bucket, Some(b), _) => format!("arn:aws:s3:::{}", b),
                _ => continue,
            };
            let sec_id_pol = match (&r.auth.principal, r.auth.iam.as_deref()) {
                (Principal::User { name, .. }, Some(iam)) => {
                    iam.evaluate_user(name, sec_action, &sec_res_arn)
                }
                _ => PolicyMatch::NoOpinion,
            };
            let sec_b_pol = if r.b_id.is_some() {
                evaluate_bucket_policy_actions(
                    r.bucket_cfg.as_deref(),
                    &r.auth.principal,
                    &[sec_action],
                    &sec_res_arn,
                    &pctx,
                )
            } else {
                BucketPolicyDecision::none()
            };
            let sec_bucket = c.bucket.as_deref().filter(|_| r.b_id.is_some()).map(|b| {
                bucket_target_for(
                    b,
                    r.bucket_cfg.as_deref(),
                    default_own,
                    sec_b_pol,
                    &empty_acl,
                )
            });
            let sec_ctx = AuthzContext {
                identity_policy: sec_id_pol,
                _marker: PhantomData,
            };
            let sec_dec = crate::authz::authorize_secondary_action(
                &r.auth.principal,
                sec_target,
                c.op == Operation::CreateBucket,
                sec_bucket.as_ref(),
                object_target.as_ref(),
                &sec_ctx,
            );
            if matches!(sec_dec, Decision::Deny { .. }) {
                let anon_ok = bypassed_allow_anonymous
                    && matches!(
                        sec_dec,
                        Decision::Deny {
                            reason: crate::authz::Reason::DefaultDeny,
                            ..
                        }
                    );
                // When a bucket policy or bucket WRITE ACL authorizes the primary write
                // (`PutObject`/`CopyObject`/`CreateMultipartUpload`/`PostObject`), AWS S3 permits
                // setting an initial ACL or tags on the new object as long as there is no
                // ExplicitDeny on the secondary action AND any authenticated IAM user is still
                // allowed the secondary action by their own identity policy. Object Lock
                // (`s3:PutObjectRetention`, `s3:PutObjectLegalHold`) NEVER gets this fallback.
                let initial_acl_or_tag_via_primary = matches!(sec_action, "s3:PutObjectTagging" | "s3:PutObjectAcl")
                    && matches!(
                        sec_dec,
                        Decision::Deny {
                            reason: crate::authz::Reason::DefaultDeny,
                            ..
                        }
                    )
                    && matches!(
                        decision,
                        Decision::Allow(crate::authz::Reason::BucketPolicy | crate::authz::Reason::Acl)
                    )
                    && matches!(
                        (&r.auth.principal, sec_id_pol),
                        (Principal::User { .. }, PolicyMatch::Allow)
                            | (Principal::Root, _)
                            | (Principal::Anonymous, _)
                    );
                if !anon_ok && !initial_acl_or_tag_via_primary {
                    record_authz_reason(sec_dec.reason().as_str());
                    return Err(audit_and_deny(state, c, &r.auth.principal, sec_dec.reason().as_str()));
                }
            }
        }
    }

    let bypass_governance = if wants_bypass && bypassed_allow_anonymous && state.auth.credentials.is_none() {
        true
    } else if wants_bypass && !bypassed_allow_anonymous {
        let bypass_res_arn = match (c.bucket.as_deref(), c.key.as_deref()) {
            (Some(b), Some(k)) => format!("arn:aws:s3:::{}/{}", b, k),
            (Some(b), None) => format!("arn:aws:s3:::{}", b),
            _ => String::new(),
        };
        let bypass_pol = match (&r.auth.principal, r.auth.iam.as_deref(), c.bucket.as_deref(), c.key.as_deref()) {
            (Principal::User { name, .. }, Some(iam), Some(_), Some(_)) => {
                iam.evaluate_user(name, "s3:BypassGovernanceRetention", &bypass_res_arn)
            }
            _ => PolicyMatch::NoOpinion,
        };
        let bypass_b_pol = if r.b_id.is_some() && !bypass_res_arn.is_empty() {
            evaluate_bucket_policy_actions(
                r.bucket_cfg.as_deref(),
                &r.auth.principal,
                &["s3:BypassGovernanceRetention"],
                &bypass_res_arn,
                &pctx,
            )
        } else {
            BucketPolicyDecision::none()
        };
        let bypass_bucket = c.bucket.as_deref().filter(|_| r.b_id.is_some()).map(|b| {
            bucket_target_for(
                b,
                r.bucket_cfg.as_deref(),
                default_own,
                bypass_b_pol,
                &empty_acl,
            )
        });
        let bypass_object = if r.object_exists {
            object_target.as_ref().map(|o| ObjectTarget {
                key: o.key,
                owner_account: o.owner_account,
                acl: &empty_acl,
            })
        } else {
            None
        };
        let bypass_ctx = AuthzContext {
            identity_policy: bypass_pol,
            _marker: PhantomData,
        };
        crate::authz::authorize_bypass_governance(
            &r.auth.principal,
            bypass_bucket.as_ref(),
            bypass_object.as_ref(),
            &bypass_ctx,
        )
        .is_allowed()
    } else {
        false
    };

    Ok(Authorized {
        resolved: r,
        bypass_governance,
    })
}

#[allow(clippy::too_many_arguments)]
fn authorize_key_action(
    state: &S3ServiceState,
    principal: &Principal,
    iam: Option<&Iam>,
    b_id: u32,
    bucket_cfg: Option<&BucketConfig>,
    bucket: &str,
    key: &str,
    vid: Option<&str>,
    source_ip: Option<&str>,
    referer: Option<&str>,
    secure_transport: bool,
    bypass: bool,
) -> bool {
    let Ok(meta) = resolve_object_meta(state, b_id, key, vid) else {
        return false;
    };
    let pctx = crate::policy::PolicyRequestContext {
        existing_tags: &meta.tags,
        secure_transport,
        source_ip,
        referer,
        now_epoch_secs: state.sample_clock().0 / 1_000_000_000,
        ..Default::default()
    };
    let empty_acl = AclGrants::default();
    if bypass {
        let res_arn = format!("arn:aws:s3:::{}/{}", bucket, key);
        let b_pol = evaluate_bucket_policy_actions(
            bucket_cfg,
            principal,
            &["s3:BypassGovernanceRetention"],
            &res_arn,
            &pctx,
        );
        let b_target = bucket_target_for(bucket, bucket_cfg, state.default_bucket_ownership, b_pol, &empty_acl);
        let obj_owner = if b_target.ownership != BucketOwnership::BucketOwnerEnforced {
            meta.owner.as_deref()
        } else {
            None
        };
        let o_target = ObjectTarget {
            key,
            owner_account: obj_owner.unwrap_or(b_target.owner_account),
            acl: &empty_acl,
        };
        let id_pol = match (principal, iam) {
            (Principal::User { name, .. }, Some(iam)) => iam.evaluate_user(
                name,
                "s3:BypassGovernanceRetention",
                &res_arn,
            ),
            _ => PolicyMatch::NoOpinion,
        };
        let ctx = AuthzContext {
            identity_policy: id_pol,
            _marker: PhantomData,
        };
        let o_target_opt = if meta.exists { Some(&o_target) } else { None };
        let dec = crate::authz::authorize_bypass_governance(principal, Some(&b_target), o_target_opt, &ctx);
        if dec.is_allowed() {
            return true;
        }
        matches!(dec, Decision::Deny { reason: crate::authz::Reason::DefaultDeny, .. })
            && state.auth.allow_anonymous
            && state.auth.credentials.is_none()
            && matches!(principal, Principal::Anonymous)
            && iam.is_none_or(|i| i.is_empty())
            && !b_target.public_access_block.restrict_public_buckets
    } else {
        let b_acl = bucket_cfg
            .and_then(|c| c.acl())
            .map(|a| a.to_authz_grants())
            .unwrap_or_default();
        let has_vid = vid.is_some();
        let b_pol = evaluate_bucket_policy_decision(
            bucket_cfg,
            principal,
            Operation::DeleteObject,
            bucket,
            Some(key),
            has_vid,
            &pctx,
        );
        let b_target = bucket_target_for(bucket, bucket_cfg, state.default_bucket_ownership, b_pol, &b_acl);
        let id_pol = identity_policy_for(principal, iam, Operation::DeleteObject, Some(bucket), Some(key), has_vid);
        let ctx = AuthzContext {
            identity_policy: id_pol,
            _marker: PhantomData,
        };
        let dec = crate::authz::authorize(principal, Operation::DeleteObject, Some(&b_target), None, &ctx);
        if dec.is_allowed() {
            return true;
        }
        matches!(dec, Decision::Deny { reason: crate::authz::Reason::DefaultDeny, .. })
            && state.auth.allow_anonymous
            && matches!(principal, Principal::Anonymous)
            && iam.is_none_or(|i| i.is_empty())
            && !b_target.public_access_block.restrict_public_buckets
    }
}

#[allow(clippy::too_many_arguments)]
fn authorize_delete_key(
    state: &S3ServiceState,
    principal: &Principal,
    iam: Option<&Iam>,
    b_id: u32,
    bucket_cfg: Option<&BucketConfig>,
    bucket: &str,
    key: &str,
    vid: Option<&str>,
    source_ip: Option<&str>,
    referer: Option<&str>,
    secure_transport: bool,
) -> bool {
    authorize_key_action(state, principal, iam, b_id, bucket_cfg, bucket, key, vid, source_ip, referer, secure_transport, false)
}

#[allow(clippy::too_many_arguments)]
fn authorize_bypass_key(
    state: &S3ServiceState,
    principal: &Principal,
    iam: Option<&Iam>,
    b_id: u32,
    bucket_cfg: Option<&BucketConfig>,
    bucket: &str,
    key: &str,
    vid: Option<&str>,
    source_ip: Option<&str>,
    referer: Option<&str>,
    secure_transport: bool,
) -> bool {
    authorize_key_action(state, principal, iam, b_id, bucket_cfg, bucket, key, vid, source_ip, referer, secure_transport, true)
}

fn has_ssec_header(headers: &HeaderMap, form: Option<&post_object::PostForm>) -> bool {
    const SSEC_HEADERS: &[&str] = &[
        crate::sse::HDR_SSE_C_ALGO,
        crate::sse::HDR_SSE_C_KEY,
        crate::sse::HDR_SSE_C_KEY_MD5,
        crate::sse::HDR_COPY_SSE_C_ALGO,
        crate::sse::HDR_COPY_SSE_C_KEY,
        crate::sse::HDR_COPY_SSE_C_KEY_MD5,
    ];
    if SSEC_HEADERS.iter().any(|name| headers.contains_key(*name)) {
        return true;
    }
    form.is_some_and(|f| SSEC_HEADERS.iter().any(|name| f.fields.has(name)))
}

#[allow(clippy::result_large_err)] // HTTP Response is >128 bytes; returned only on cold error paths
pub fn validate<B>(state: &S3ServiceState, a: Authorized<B>) -> Result<Validated<B>, Response<ResponseBody>> {
    let c = &a.resolved.auth.classified;
    if has_ssec_header(&c.parts.headers, c.form.as_deref()) {
        let conn = c
            .parts
            .extensions
            .get::<crate::reactor::ConnectionInfo>()
            .copied()
            .unwrap_or_default();
        if !conn.tls && !conn.allow_ssec_over_http {
            emit_auth_denial(
                state,
                c,
                "ssec_cleartext_refused",
                detect_auth_type(&c.parts, &c.query, c.op),
                Some(principal_audit_label(&a.resolved.auth.principal)),
                400,
                "InvalidRequest",
                Some("SSE-C requires HTTPS"),
                None,
            );
            let mut resp = crate::s3_api::bad_request(
                "InvalidRequest",
                "Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.",
                c.parts.uri.path(),
            );
            if c.parts.method == Method::HEAD {
                *resp.body_mut() = empty_body();
            }
            return Err(resp);
        }
    }
    if let Some(ref key) = c.key {
        let host_hdr = c.parts.headers.get(HOST).and_then(|v| v.to_str().ok());
        let invalid_utf8 = raw_s3_key(c.parts.uri.path(), host_hdr)
            .is_some_and(|raw_key| std::str::from_utf8(&percent_decode_path_bytes(raw_key)).is_err());
        let has_c1_or_del = key.chars().any(|ch| matches!(ch, '\u{007f}' | '\u{0080}'..='\u{009f}'));
        if invalid_utf8 || has_c1_or_del {
            let xml = s3_error_xml("InvalidURI", "Couldn't parse the specified URI.", c.parts.uri.path(), "req-val-uri");
            return Err(Response::builder()
                .status(StatusCode::BAD_REQUEST)
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
        if let Err(err_code) = validate_s3_key(key) {
            let xml = s3_error_xml(err_code.as_str(), err_code.description(), key, "req-val-key");
            return Err(Response::builder()
                .status(err_code.status_code())
                .header(CONTENT_TYPE, "application/xml")
                .body(full_body(Bytes::from(xml)))
                .or_500());
        }
    }

    let target = match (&c.bucket, &c.key) {
        (None, _) => ParsedTarget::Service,
        (Some(b), None) => ParsedTarget::Bucket { bucket: b.clone() },
        (Some(b), Some(k)) => ParsedTarget::Object {
            bucket: b.clone(),
            key: k.clone(),
        },
    };
    // A form carries the file and at most 2 MiB of fields (100 of 20 KiB) around it.
    let body_limit = if c.op == Operation::PostObject {
        crate::s3_api::MAX_OBJECT_BODY + crate::s3_api::MAX_XML_BODY
    } else {
        body_limit_for(&c.parts.method, &target)
    };
    // A form's size is its Content-Length; `x-amz-decoded-content-length` applies ONLY to
    // aws-chunked bodies and must not let non-chunked PUTs or forms bypass `body_limit` (F70).
    let decoded = if c.op != Operation::PostObject && crate::auth::is_aws_chunked(&c.parts.headers) {
        c.parts.headers.get("x-amz-decoded-content-length")
    } else {
        None
    };
    let declared = decoded
        .or_else(|| c.parts.headers.get(CONTENT_LENGTH))
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    if declared.is_some_and(|n| n > body_limit) {
        return Err(entity_too_large(c.parts.uri.path(), body_limit));
    }
    Ok(Validated { authorized: a })
}

fn is_mutating_op(op: Operation) -> bool {
    !matches!(
        op,
        Operation::ListBuckets
            | Operation::HeadBucket
            | Operation::ListObjects
            | Operation::ListObjectsV2
            | Operation::ListObjectVersions
            | Operation::GetBucketLocation
            | Operation::GetBucketVersioning
            | Operation::GetBucketLifecycle
            | Operation::GetBucketCors
            | Operation::GetBucketTagging
            | Operation::CorsPreflight
            | Operation::ListMultipartUploads
            | Operation::GetObject
            | Operation::GetObjectAttributes
            | Operation::HeadObject
            | Operation::ListParts
            | Operation::GetObjectTagging
            | Operation::GetObjectLockConfiguration
            | Operation::GetObjectRetention
            | Operation::GetObjectLegalHold
            | Operation::GetBucketPolicy
            | Operation::GetBucketPolicyStatus
            | Operation::GetBucketAcl
            | Operation::GetObjectAcl
            | Operation::GetBucketOwnershipControls
            | Operation::GetPublicAccessBlock
            | Operation::GetBucketEncryption
            | Operation::GetBucketLogging
            | Operation::GetBucketDurability
            | Operation::GetBucketWebsite
    )
}

fn is_bucket_security_config_op(op: Operation) -> bool {
    matches!(
        op,
        Operation::PutBucketPolicy
            | Operation::DeleteBucketPolicy
            | Operation::PutPublicAccessBlock
            | Operation::DeletePublicAccessBlock
            | Operation::PutBucketOwnershipControls
            | Operation::DeleteBucketOwnershipControls
            | Operation::PutBucketAcl
            | Operation::PutObjectAcl
            | Operation::PutBucketEncryption
            | Operation::DeleteBucketEncryption
            | Operation::PutBucketCors
            | Operation::DeleteBucketCors
            | Operation::PutBucketLifecycle
            | Operation::DeleteBucketLifecycle
            | Operation::PutBucketLogging
            | Operation::PutBucketVersioning
            | Operation::PutBucketDurability
            | Operation::DeleteBucketDurability
            | Operation::PutBucketWebsite
            | Operation::DeleteBucketWebsite
    )
}

struct ExecAuditMeta {
    op: Operation,
    method: String,
    bucket: Option<String>,
    key: Option<String>,
    query_version_id: Option<String>,
    principal: String,
    source_ip: Option<String>,
    auth_type: &'static str,
    bypass_governance: bool,
    has_ssec: bool,
    create_bucket_object_lock: bool,
    req_secrets: crate::security_audit::RequestSecrets,
}

fn audit_executed_operation(
    state: &S3ServiceState,
    meta: &ExecAuditMeta,
    resp: &Response<ResponseBody>,
) {
    let status = resp.status();
    let status_u16 = status.as_u16();
    let resp_vid = resp
        .headers()
        .get("x-amz-version-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let version_id = resp_vid.as_deref().or(meta.query_version_id.as_deref());
    let op_name = spec(meta.op).name;

    // Category 1 (checked FIRST before operation-specific refusals): signed payload hash
    // mismatches (400 XAmzContentSHA256Mismatch) and streaming chunk signature failures
    // (403 SignatureDoesNotMatch / 400 AuthorizationHeaderMalformed) are SigV4 integrity
    // denials across every operation (PutBucketPolicy, PutObject, UploadPart, DeleteObjects,
    // PutObjectLockConfiguration, PutObjectRetention, PutObjectLegalHold, PutObjectAcl, etc.).
    let current_err = crate::request_log::current_error_code();
    if !status.is_success()
        && matches!(
            current_err.as_deref(),
            Some("XAmzContentSHA256Mismatch" | "SignatureDoesNotMatch" | "AuthorizationHeaderMalformed")
        )
    {
        if let Some(code) = current_err {
            let ev = crate::security_audit::SecurityAuditEvent::new(
                crate::security_audit::SecurityAuditCategory::AuthDenial,
                "sigv4_auth_denied",
                crate::security_audit::SecurityAuditSeverity::Warning,
                crate::security_audit::SecurityAuditOutcome::Denied,
            )
            .with_operation(op_name)
            .with_method(&meta.method)
            .with_bucket(meta.bucket.as_deref())
            .with_key(meta.key.as_deref())
            .with_version_id(version_id)
            .with_principal(Some(meta.principal.clone()))
            .with_source_ip(meta.source_ip.clone())
            .with_auth_type(meta.auth_type)
            .with_http_status(status_u16)
            .with_error_code(code);
            state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
            return;
        }
    }

    // Category 2: Object Lock mutations & governance bypasses
    match meta.op {
        Operation::CreateBucket if meta.create_bucket_object_lock && status.is_success() => {
            let ev = crate::security_audit::SecurityAuditEvent::new(
                crate::security_audit::SecurityAuditCategory::ObjectLock,
                "object_lock_config_updated",
                crate::security_audit::SecurityAuditSeverity::Notice,
                crate::security_audit::SecurityAuditOutcome::Allowed,
            )
            .with_operation(op_name)
            .with_method(&meta.method)
            .with_bucket(meta.bucket.as_deref())
            .with_principal(Some(meta.principal.clone()))
            .with_source_ip(meta.source_ip.clone())
            .with_auth_type(meta.auth_type)
            .with_http_status(status_u16)
            .with_detail("object_lock_enabled", serde_json::json!(true));
            state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
        }
        Operation::PutObjectLockConfiguration => {
            let (event_type, sev, outcome) = if status.is_success() {
                (
                    "object_lock_config_updated",
                    crate::security_audit::SecurityAuditSeverity::Notice,
                    crate::security_audit::SecurityAuditOutcome::Allowed,
                )
            } else {
                (
                    "object_lock_config_refused",
                    crate::security_audit::SecurityAuditSeverity::Warning,
                    crate::security_audit::SecurityAuditOutcome::Denied,
                )
            };
            let mut ev = crate::security_audit::SecurityAuditEvent::new(
                crate::security_audit::SecurityAuditCategory::ObjectLock,
                event_type,
                sev,
                outcome,
            )
            .with_operation(op_name)
            .with_method(&meta.method)
            .with_bucket(meta.bucket.as_deref())
            .with_principal(Some(meta.principal.clone()))
            .with_source_ip(meta.source_ip.clone())
            .with_auth_type(meta.auth_type)
            .with_http_status(status_u16);
            if !status.is_success() {
                if let Some(code) = crate::request_log::current_error_code() {
                    ev = ev.with_error_code(code);
                }
            }
            state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
        }
        Operation::PutObjectRetention if status.is_success() => {
            let ev = crate::security_audit::SecurityAuditEvent::new(
                crate::security_audit::SecurityAuditCategory::ObjectLock,
                "object_retention_updated",
                crate::security_audit::SecurityAuditSeverity::Notice,
                crate::security_audit::SecurityAuditOutcome::Allowed,
            )
            .with_operation(op_name)
            .with_method(&meta.method)
            .with_bucket(meta.bucket.as_deref())
            .with_key(meta.key.as_deref())
            .with_version_id(version_id)
            .with_principal(Some(meta.principal.clone()))
            .with_source_ip(meta.source_ip.clone())
            .with_auth_type(meta.auth_type)
            .with_http_status(status_u16)
            .with_detail("bypass_governance", serde_json::json!(meta.bypass_governance));
            state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
            if meta.bypass_governance {
                let byp = crate::security_audit::SecurityAuditEvent::new(
                    crate::security_audit::SecurityAuditCategory::ObjectLock,
                    "governance_bypass_used",
                    crate::security_audit::SecurityAuditSeverity::Warning,
                    crate::security_audit::SecurityAuditOutcome::Allowed,
                )
                .with_operation(op_name)
                .with_method(&meta.method)
                .with_bucket(meta.bucket.as_deref())
                .with_key(meta.key.as_deref())
                .with_version_id(version_id)
                .with_principal(Some(meta.principal.clone()))
                .with_source_ip(meta.source_ip.clone())
                .with_auth_type(meta.auth_type)
                .with_http_status(status_u16)
                .with_detail("bypass_governance", serde_json::json!(true));
                state.emit_security_audit_with_secrets(byp, &meta.req_secrets);
            }
        }
        Operation::PutObjectLegalHold if status.is_success() => {
            let ev = crate::security_audit::SecurityAuditEvent::new(
                crate::security_audit::SecurityAuditCategory::ObjectLock,
                "object_legal_hold_updated",
                crate::security_audit::SecurityAuditSeverity::Notice,
                crate::security_audit::SecurityAuditOutcome::Allowed,
            )
            .with_operation(op_name)
            .with_method(&meta.method)
            .with_bucket(meta.bucket.as_deref())
            .with_key(meta.key.as_deref())
            .with_version_id(version_id)
            .with_principal(Some(meta.principal.clone()))
            .with_source_ip(meta.source_ip.clone())
            .with_auth_type(meta.auth_type)
            .with_http_status(status_u16);
            state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
        }
        _ => {}
    }

    // Category 5: Bucket / object security configuration changes
    if is_bucket_security_config_op(meta.op) && status.is_success() {
        let ev = crate::security_audit::SecurityAuditEvent::new(
            crate::security_audit::SecurityAuditCategory::ConfigAndKeyChange,
            "bucket_security_config_changed",
            crate::security_audit::SecurityAuditSeverity::Notice,
            crate::security_audit::SecurityAuditOutcome::Allowed,
        )
        .with_operation(op_name)
        .with_method(&meta.method)
        .with_bucket(meta.bucket.as_deref())
        .with_key(meta.key.as_deref())
        .with_version_id(version_id)
        .with_principal(Some(meta.principal.clone()))
        .with_source_ip(meta.source_ip.clone())
        .with_auth_type(meta.auth_type)
        .with_http_status(status_u16)
        .with_detail("config_action", serde_json::json!(op_name));
        state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
    }

    // Category 5: SSE-C object write audit metadata (strictly excluding customer key & MD5)
    if meta.has_ssec
        && status.is_success()
        && matches!(
            meta.op,
            Operation::PutObject
                | Operation::CopyObject
                | Operation::PostObject
                | Operation::CreateMultipartUpload
                | Operation::UploadPart
                | Operation::UploadPartCopy
                | Operation::CompleteMultipartUpload
        )
    {
        let ev = crate::security_audit::SecurityAuditEvent::new(
            crate::security_audit::SecurityAuditCategory::ConfigAndKeyChange,
            "ssec_object_write",
            crate::security_audit::SecurityAuditSeverity::Info,
            crate::security_audit::SecurityAuditOutcome::Allowed,
        )
        .with_operation(op_name)
        .with_method(&meta.method)
        .with_bucket(meta.bucket.as_deref())
        .with_key(meta.key.as_deref())
        .with_version_id(version_id)
        .with_principal(Some(meta.principal.clone()))
        .with_source_ip(meta.source_ip.clone())
        .with_auth_type(meta.auth_type)
        .with_http_status(status_u16)
        .with_detail("encryption", serde_json::json!("SSE-C"))
        .with_detail("algorithm", serde_json::json!("AES256"));
        state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
    }

    // Category 1: Handler-level 403 denials (e.g., PAB blocking public policy/ACL, ChunkVerifier
    // SignatureDoesNotMatch, non-owner PutBucketLogging, CORS preflight 403).
    if status == StatusCode::FORBIDDEN
        && !matches!(
            meta.op,
            Operation::DeleteObject | Operation::PutObjectRetention | Operation::PutObjectLegalHold
        )
    {
        let err_code = crate::request_log::current_error_code().unwrap_or_else(|| "AccessDenied".to_string());
        let event_type = if err_code == "SignatureDoesNotMatch" {
            "sigv4_auth_denied"
        } else {
            "authz_denied"
        };
        let ev = crate::security_audit::SecurityAuditEvent::new(
            crate::security_audit::SecurityAuditCategory::AuthDenial,
            event_type,
            crate::security_audit::SecurityAuditSeverity::Warning,
            crate::security_audit::SecurityAuditOutcome::Denied,
        )
        .with_operation(op_name)
        .with_method(&meta.method)
        .with_bucket(meta.bucket.as_deref())
        .with_key(meta.key.as_deref())
        .with_version_id(version_id)
        .with_principal(Some(meta.principal.clone()))
        .with_source_ip(meta.source_ip.clone())
        .with_auth_type(meta.auth_type)
        .with_http_status(status_u16)
        .with_error_code(err_code);
        state.emit_security_audit_with_secrets(ev, &meta.req_secrets);
    }
}

/// Request context metadata passed from `--website-listen` into the central `ops/mod.rs`
/// authorization pipeline (#904).
pub(crate) struct WebsitePolicyMeta<'a> {
    pub(crate) secure_transport: bool,
    pub(crate) source_ip: Option<&'a str>,
    pub(crate) referer: Option<&'a str>,
    pub(crate) now_epoch_secs: u64,
}

impl<'a> WebsitePolicyMeta<'a> {
    fn to_context<'b>(
        &self,
        existing_tags: &'b [(String, String)],
    ) -> crate::policy::PolicyRequestContext<'b>
    where
        'a: 'b,
    {
        crate::policy::PolicyRequestContext {
            acl: None,
            grant_read: &[],
            grant_write: &[],
            grant_read_acp: &[],
            grant_write_acp: &[],
            grant_full_control: &[],
            sse: None,
            sse_kms_key_id: None,
            sse_c_alg: None,
            copy_source: None,
            metadata_directive: None,
            tagging_directive: None,
            existing_tags,
            request_tags: &[],
            prefix: None,
            delimiter: None,
            max_keys: None,
            secure_transport: self.secure_transport,
            source_ip: self.source_ip,
            referer: self.referer,
            now_epoch_secs: self.now_epoch_secs,
            source_arn: None,
            source_account: None,
        }
    }
}

/// Result of centralized anonymous `s3:GetObject` access evaluation for `--website-listen` (#904).
pub(crate) enum WebsiteKeyAccess {
    AllowedExists,
    AllowedMissing,
    Denied { exists: bool },
}

/// Strictly authorizes anonymous `s3:GetObject` on `key` via the central `authz::authorize`
/// pipeline (NO `--allow-anonymous` bypass, enforcing Public Access Block, ACLs, and bucket policy).
pub(crate) fn check_website_key_access(
    state: &S3ServiceState,
    b_id: u32,
    bucket_cfg: &BucketConfig,
    bucket: &str,
    key: &str,
    pmeta: &WebsitePolicyMeta<'_>,
) -> Result<WebsiteKeyAccess, crate::volume::VolumeError> {
    let meta = resolve_object_meta(state, b_id, key, None)?;
    let pctx = pmeta.to_context(&meta.tags);
    let bucket_acl_grants = bucket_cfg
        .acl()
        .map(|a| a.to_authz_grants())
        .unwrap_or_default();
    let pol_dec = evaluate_bucket_policy_decision(
        Some(bucket_cfg),
        &Principal::Anonymous,
        Operation::GetObject,
        bucket,
        Some(key),
        false,
        &pctx,
    );
    let b_target = bucket_target_for(
        bucket,
        Some(bucket_cfg),
        state.default_bucket_ownership,
        pol_dec,
        &bucket_acl_grants,
    );
    let empty_acl = AclGrants::default();
    let obj_acl = meta.acl.as_ref().unwrap_or(&empty_acl);
    let ownership = bucket_cfg.ownership_or(state.default_bucket_ownership);
    let obj_owner = if ownership != BucketOwnership::BucketOwnerEnforced {
        meta.owner.as_deref()
    } else {
        None
    };
    let obj_target = if meta.exists {
        Some(ObjectTarget {
            key,
            owner_account: obj_owner.unwrap_or(b_target.owner_account),
            acl: obj_acl,
        })
    } else {
        None
    };
    let authz_ctx = AuthzContext {
        identity_policy: PolicyMatch::NoOpinion,
        _marker: PhantomData,
    };
    let decision = crate::authz::authorize(
        &Principal::Anonymous,
        Operation::GetObject,
        Some(&b_target),
        obj_target.as_ref(),
        &authz_ctx,
    );
    record_authz_reason(decision.reason().as_str());
    match decision {
        Decision::Allow(_) if meta.exists => Ok(WebsiteKeyAccess::AllowedExists),
        Decision::Allow(_) => Ok(WebsiteKeyAccess::AllowedMissing),
        Decision::Deny { .. } => Ok(WebsiteKeyAccess::Denied { exists: meta.exists }),
    }
}

/// Checks whether an unconditional prefix `<RoutingRule>` may fire for an anonymous website
/// request, strictly enforcing bucket policy `Action`/`Resource`/`Condition`/tags and ACL/PAB
/// rules via `check_website_key_access` (#904).
pub(crate) fn check_website_pre_route_access(
    state: &S3ServiceState,
    b_id: u32,
    bucket_cfg: &BucketConfig,
    bucket: &str,
    key: &str,
    pmeta: &WebsitePolicyMeta<'_>,
) -> bool {
    matches!(
        check_website_key_access(state, b_id, bucket_cfg, bucket, key, pmeta),
        Ok(WebsiteKeyAccess::AllowedExists | WebsiteKeyAccess::AllowedMissing)
    )
}

pub async fn execute(state: Arc<S3ServiceState>, v: Validated) -> Result<Response<ResponseBody>, hyper::Error> {
    let bypass_governance = v.authorized.bypass_governance;
    let resolved = v.authorized.resolved;
    let b_id = resolved.b_id;
    let bucket_cfg = resolved.bucket_cfg;
    let bucket_owner = bucket_cfg
        .as_deref()
        .map(|cfg| cfg.effective_owner().to_string())
        .unwrap_or_else(|| ROOT_ACCOUNT.to_string());
    let auth = resolved.auth;
    let principal = auth.principal;
    let iam = auth.iam;
    let c = auth.classified;
    let path = c.parts.uri.path().to_string();
    let _strict_audit_guard = if is_mutating_op(c.op) {
        let slots = if c.op == Operation::PutObjectRetention && bypass_governance {
            2
        } else {
            1
        };
        match state.reserve_security_audit_strict(&path, slots) {
            Ok(guard) => guard,
            Err(strict_resp) => return Ok(strict_resp),
        }
    } else {
        None
    };
    let audit_ctx = if state.has_security_audit() {
        let mut req_secrets = crate::security_audit::RequestSecrets::from_request(&c.parts.headers, &c.query);
        if let Some(form) = c.form.as_deref() {
            for field in [
                "x-amz-signature",
                "signature",
                "x-amz-security-token",
                crate::sse::HDR_SSE_C_KEY,
                crate::sse::HDR_SSE_C_KEY_MD5,
            ] {
                if let Some(v) = form.fields.get(field) {
                    req_secrets.push_extra(v);
                }
            }
        }
        let create_bucket_object_lock = c.op == Operation::CreateBucket
            && c.parts
                .headers
                .get("x-amz-bucket-object-lock-enabled")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("true"));
        Some((
            Arc::clone(&state),
            Box::new(ExecAuditMeta {
                op: c.op,
                method: c.parts.method.as_str().to_string(),
                bucket: c.bucket.clone(),
                key: c.key.clone(),
                query_version_id: c.query_map.get("versionId").cloned(),
                principal: principal_audit_label(&principal),
                source_ip: source_ip_of(&c.parts),
                auth_type: detect_auth_type(&c.parts, &c.query, c.op),
                bypass_governance,
                has_ssec: has_ssec_header(&c.parts.headers, c.form.as_deref()),
                create_bucket_object_lock,
                req_secrets,
            }),
        ))
    } else {
        None
    };
    let bucket = c.bucket.as_deref().unwrap_or("");
    let key = c.key.as_deref().unwrap_or("");
    let writer_account = principal.account().unwrap_or("");
    // `resolve_bucket` sets `b_id` for every operation whose spec requires an existing bucket,
    // so a None here is a bug in `OPS`; it is answered with a 500, not a panic (#534).
    macro_rules! bucket_id {
        () => {
            match b_id {
                Some(id) => id,
                None => return Ok(internal_error("the operation reached its handler without a bucket id")),
            }
        };
    }

    let resp = match c.op {
        Operation::ListBuckets => {
            let list_all = state.auth.allow_anonymous
                && matches!(principal, Principal::Anonymous)
                && iam.as_deref().is_none_or(|i| i.is_empty());
            service::list_buckets(state, &c.query_map, principal.account(), list_all, iam.as_deref()).await
        }
        Operation::CreateBucket => bucket::create_bucket(state, bucket, &path, &c.parts.headers, writer_account, iam.as_deref(), c.body).await,
        Operation::DeleteBucket => bucket::delete_bucket(state, bucket_id!(), bucket).await,
        Operation::HeadBucket => bucket::head_bucket(state, bucket_id!()).await,
        Operation::GetBucketDurability => bucket::get_bucket_durability(state, bucket_id!()).await,
        Operation::PutBucketDurability => bucket::put_bucket_durability(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketDurability => bucket::delete_bucket_durability(state, bucket_id!(), bucket).await,
        Operation::GetBucketWebsite => bucket::get_bucket_website(state, bucket_id!(), bucket).await,
        Operation::PutBucketWebsite => bucket::put_bucket_website(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketWebsite => bucket::delete_bucket_website(state, bucket_id!(), bucket).await,
        Operation::ListObjects => bucket::list_objects(state, bucket_id!(), bucket, &c.query_map, false, iam.as_deref()).await,
        Operation::ListObjectsV2 => bucket::list_objects(state, bucket_id!(), bucket, &c.query_map, true, iam.as_deref()).await,
        Operation::ListObjectVersions => bucket::list_object_versions(state, bucket_id!(), bucket, &c.query_map, iam.as_deref()).await,
        Operation::GetBucketLocation => bucket::get_bucket_location(state).await,
        Operation::GetBucketVersioning => bucket::get_bucket_versioning(state, bucket_id!()).await,
        Operation::PutBucketVersioning => bucket::put_bucket_versioning(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::GetBucketLifecycle => lifecycle::get_bucket_lifecycle(state, bucket_id!(), bucket).await,
        Operation::PutBucketLifecycle => lifecycle::put_bucket_lifecycle(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketLifecycle => lifecycle::delete_bucket_lifecycle(state, bucket_id!(), bucket).await,
        Operation::GetBucketCors => cors::get_bucket_cors(state, bucket_id!(), bucket).await,
        Operation::PutBucketCors => cors::put_bucket_cors(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketCors => cors::delete_bucket_cors(state, bucket_id!(), bucket).await,
        Operation::GetBucketTagging => tagging::get_bucket_tagging(state, bucket_id!(), bucket).await,
        Operation::PutBucketTagging => tagging::put_bucket_tagging(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketTagging => tagging::delete_bucket_tagging(state, bucket_id!(), bucket).await,
        Operation::CorsPreflight => cors::preflight(state, bucket_id!(), &path, &c.parts.headers).await,
        Operation::ListMultipartUploads => multipart::list_multipart_uploads(state, bucket, &c.query_map, iam.as_deref()).await,
        Operation::DeleteObjects => {
            let bid = bucket_id!();
            let st_for_del = Arc::clone(&state);
            let p_for_del = principal.clone();
            let iam_for_del = iam.clone();
            let cfg_for_del = bucket_cfg.clone();
            let b_name = bucket.to_string();
            let wants_bypass = crate::object_lock::parse_bypass_governance_header(&c.parts.headers);
            let st_for_byp = Arc::clone(&state);
            let p_for_byp = principal.clone();
            let iam_for_byp = iam.clone();
            let cfg_for_byp = bucket_cfg.clone();
            let b_name_byp = bucket.to_string();
            let src_ip_del = c
                .parts
                .extensions
                .get::<crate::s3_api::RemoteAddr>()
                .map(|ra| ra.0.ip().to_string());
            let referer_del = c
                .parts
                .headers
                .get("referer")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let src_ip_byp = src_ip_del.clone();
            let referer_byp = referer_del.clone();
            let secure_transport = c
                .parts
                .extensions
                .get::<crate::reactor::ConnectionInfo>()
                .is_some_and(|ci| ci.tls);
            bucket::delete_objects(
                state,
                bid,
                bucket,
                &path,
                &c.parts.headers,
                move |k, vid| {
                    authorize_delete_key(
                        &st_for_del,
                        &p_for_del,
                        iam_for_del.as_deref(),
                        bid,
                        cfg_for_del.as_deref(),
                        &b_name,
                        k,
                        vid,
                        src_ip_del.as_deref(),
                        referer_del.as_deref(),
                        secure_transport,
                    )
                },
                move |k, vid| {
                    wants_bypass
                        && authorize_bypass_key(
                            &st_for_byp,
                            &p_for_byp,
                            iam_for_byp.as_deref(),
                            bid,
                            cfg_for_byp.as_deref(),
                            &b_name_byp,
                            k,
                            vid,
                            src_ip_byp.as_deref(),
                            referer_byp.as_deref(),
                            secure_transport,
                        )
                },
                c.body,
            )
            .await
        }
        Operation::PutObject => {
            let verifier = crate::auth::ChunkVerifier::for_request_with(&state.auth, iam.as_deref(), &c.parts.headers);
            if crate::auth::requires_chunk_verifier(&c.parts.headers) && verifier.is_none() {
                Ok(crate::s3_api::bad_request(
                    "AuthorizationHeaderMalformed",
                    "Signed streaming payload requires SigV4 Authorization header.",
                    &path,
                ))
            } else {
                object::put_object(state, bucket_id!(), bucket, key, &path, &c.parts.headers, writer_account, &bucket_owner, iam.as_deref(), verifier, c.body).await
            }
        }
        Operation::PostObject => {
            post_object::execute(state, bucket_id!(), bucket, key, &path, &c.parts.headers, writer_account, &bucket_owner, iam.as_deref(), c.form, c.body).await
        }
        Operation::CopyObject => object::copy_object(state, bucket_id!(), bucket, key, &c.parts.headers, writer_account, &bucket_owner, iam.as_deref()).await,
        Operation::GetObject => {
            if has_exact_subresource(&c.query, "notary-receipt") {
                lock::get_object_notary_receipt(state, bucket_id!(), key, &c.query_map).await
            } else {
                let auth_enabled = state.auth.credentials.is_some() || iam.as_deref().is_some_and(|i| !i.is_empty());
                let is_anon_with_auth = auth_enabled && matches!(principal, Principal::Anonymous);
                let allow_sendfile = c.parts.version == hyper::Version::HTTP_11
                    && c.parts
                        .extensions
                        .get::<crate::reactor::ConnectionInfo>()
                        .is_some_and(|ci| ci.sendfile_capable);
                object::get_or_head_object(state, bucket_id!(), bucket, key, &c.query_map, &c.parts.headers, false, is_anon_with_auth, allow_sendfile).await
            }
        }
        Operation::GetObjectAttributes => {
            object::get_object_attributes(state, bucket_id!(), bucket, key, &c.query_map, &c.parts.headers).await
        }
        Operation::HeadObject => {
            let auth_enabled = state.auth.credentials.is_some() || iam.as_deref().is_some_and(|i| !i.is_empty());
            let is_anon_with_auth = auth_enabled && matches!(principal, Principal::Anonymous);
            object::get_or_head_object(state, bucket_id!(), bucket, key, &c.query_map, &c.parts.headers, true, is_anon_with_auth, false).await
        }
        Operation::DeleteObject => object::delete_object(state, bucket_id!(), key, &c.query_map, &c.parts.headers, bypass_governance).await,
        Operation::CreateMultipartUpload => {
            multipart::create_multipart_upload(state, bucket_id!(), bucket, key, &c.parts.headers, writer_account, &bucket_owner, iam.as_deref()).await
        }
        Operation::UploadPart => {
            let verifier = crate::auth::ChunkVerifier::for_request_with(&state.auth, iam.as_deref(), &c.parts.headers);
            if crate::auth::requires_chunk_verifier(&c.parts.headers) && verifier.is_none() {
                Ok(crate::s3_api::bad_request(
                    "AuthorizationHeaderMalformed",
                    "Signed streaming payload requires SigV4 Authorization header.",
                    &path,
                ))
            } else {
                multipart::upload_part(state, bucket, key, &path, &c.query_map, &c.parts.headers, verifier, c.body).await
            }
        }
        Operation::UploadPartCopy => {
            multipart::upload_part_copy(state, bucket, key, &c.query_map, &c.parts.headers).await
        }
        Operation::CompleteMultipartUpload => {
            multipart::complete_multipart_upload(state, bucket_id!(), bucket, key, &path, &c.query_map, &c.parts.headers, c.body).await
        }
        Operation::AbortMultipartUpload => multipart::abort_multipart_upload(state, bucket_id!(), bucket, key, &c.query_map).await,
        Operation::ListParts => multipart::list_parts(state, bucket, key, &c.query_map, iam.as_deref()).await,
        Operation::GetObjectTagging => tagging::get_object_tagging(state, bucket_id!(), key, &c.query_map).await,
        Operation::PutObjectTagging => tagging::put_object_tagging(state, bucket_id!(), key, &path, &c.query_map, &c.parts.headers, c.body).await,
        Operation::DeleteObjectTagging => tagging::delete_object_tagging(state, bucket_id!(), key, &c.query_map).await,
        Operation::GetObjectLockConfiguration => lock::get_object_lock_configuration(state, bucket_id!(), bucket).await,
        Operation::PutObjectLockConfiguration => lock::put_object_lock_configuration(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::GetObjectRetention => lock::get_object_retention(state, bucket_id!(), key, &c.query_map).await,
        Operation::PutObjectRetention => lock::put_object_retention(state, bucket_id!(), key, &path, &c.query_map, bypass_governance, &c.parts.headers, c.body).await,
        Operation::GetObjectLegalHold => lock::get_object_legal_hold(state, bucket_id!(), key, &c.query_map).await,
        Operation::PutObjectLegalHold => lock::put_object_legal_hold(state, bucket_id!(), key, &path, &c.query_map, &c.parts.headers, c.body).await,
        Operation::GetBucketPolicy => policy::get_bucket_policy(state, bucket_id!(), bucket).await,
        Operation::PutBucketPolicy => policy::put_bucket_policy(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketPolicy => policy::delete_bucket_policy(state, bucket_id!(), bucket).await,
        Operation::GetBucketPolicyStatus => policy::get_bucket_policy_status(state, bucket_id!(), bucket).await,
        Operation::GetBucketAcl => acl::get_bucket_acl(state, bucket_id!(), iam.as_deref()).await,
        Operation::PutBucketAcl => acl::put_bucket_acl(state, bucket_id!(), bucket, &path, &c.parts.headers, iam.as_deref(), c.body).await,
        Operation::GetObjectAcl => acl::get_object_acl(state, bucket_id!(), bucket, key, &c.query_map, iam.as_deref()).await,
        Operation::PutObjectAcl => acl::put_object_acl(state, bucket_id!(), bucket, key, &path, &c.query_map, &c.parts.headers, iam.as_deref(), c.body).await,
        Operation::GetBucketOwnershipControls => policy::get_bucket_ownership_controls(state, bucket_id!(), bucket).await,
        Operation::PutBucketOwnershipControls => policy::put_bucket_ownership_controls(state, bucket_id!(), bucket, &path, iam.as_deref(), &c.parts.headers, c.body).await,
        Operation::DeleteBucketOwnershipControls => policy::delete_bucket_ownership_controls(state, bucket_id!(), bucket).await,
        Operation::GetPublicAccessBlock => policy::get_public_access_block(state, bucket_id!(), bucket).await,
        Operation::PutPublicAccessBlock => policy::put_public_access_block(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeletePublicAccessBlock => policy::delete_public_access_block(state, bucket_id!(), bucket).await,
        Operation::GetBucketEncryption => encryption::get_bucket_encryption(state, bucket_id!(), bucket).await,
        Operation::PutBucketEncryption => encryption::put_bucket_encryption(state, bucket_id!(), bucket, &path, &c.parts.headers, c.body).await,
        Operation::DeleteBucketEncryption => encryption::delete_bucket_encryption(state, bucket_id!(), bucket).await,
        Operation::GetBucketLogging => logging::get_bucket_logging(state, bucket_id!()).await,
        Operation::PutBucketLogging => {
            logging::put_bucket_logging(state, bucket_id!(), bucket, &bucket_owner, principal.account(), &path, &c.parts.headers, c.body).await
        }
    }?;
    if let Some((audit_state, meta)) = audit_ctx {
        audit_executed_operation(&audit_state, &meta, &resp);
    }
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    type TableCase = (Operation, Method, Option<&'static str>, Option<&'static str>, &'static str, Option<&'static str>);

    fn table_cases() -> Vec<TableCase> {
        vec![
            (Operation::ListBuckets, Method::GET, None, None, "", None),
            (Operation::CreateBucket, Method::PUT, Some("bkt"), None, "", None),
            (Operation::DeleteBucket, Method::DELETE, Some("bkt"), None, "", None),
            (Operation::HeadBucket, Method::HEAD, Some("bkt"), None, "", None),
            (Operation::ListObjects, Method::GET, Some("bkt"), None, "", None),
            (Operation::ListObjectsV2, Method::GET, Some("bkt"), None, "list-type=2", None),
            (Operation::ListObjectVersions, Method::GET, Some("bkt"), None, "versions", None),
            (Operation::GetBucketLocation, Method::GET, Some("bkt"), None, "location", None),
            (Operation::GetBucketVersioning, Method::GET, Some("bkt"), None, "versioning", None),
            (Operation::PutBucketVersioning, Method::PUT, Some("bkt"), None, "versioning", None),
            (Operation::GetBucketLifecycle, Method::GET, Some("bkt"), None, "lifecycle", None),
            (Operation::PutBucketLifecycle, Method::PUT, Some("bkt"), None, "lifecycle", None),
            (Operation::DeleteBucketLifecycle, Method::DELETE, Some("bkt"), None, "lifecycle", None),
            (Operation::GetBucketCors, Method::GET, Some("bkt"), None, "cors", None),
            (Operation::PutBucketCors, Method::PUT, Some("bkt"), None, "cors", None),
            (Operation::DeleteBucketCors, Method::DELETE, Some("bkt"), None, "cors", None),
            (Operation::GetBucketTagging, Method::GET, Some("bkt"), None, "tagging", None),
            (Operation::PutBucketTagging, Method::PUT, Some("bkt"), None, "tagging", None),
            (Operation::DeleteBucketTagging, Method::DELETE, Some("bkt"), None, "tagging", None),
            (Operation::CorsPreflight, Method::OPTIONS, Some("bkt"), None, "", None),
            (Operation::ListMultipartUploads, Method::GET, Some("bkt"), None, "uploads", None),
            (Operation::DeleteObjects, Method::POST, Some("bkt"), None, "delete", None),
            (Operation::PutObject, Method::PUT, Some("bkt"), Some("obj"), "", None),
            (Operation::PostObject, Method::POST, Some("bkt"), None, "", None),
            (Operation::CopyObject, Method::PUT, Some("bkt"), Some("obj"), "", Some("/src/key")),
            (Operation::GetObject, Method::GET, Some("bkt"), Some("obj"), "", None),
            (Operation::GetObjectAttributes, Method::GET, Some("bkt"), Some("obj"), "attributes", None),
            (Operation::HeadObject, Method::HEAD, Some("bkt"), Some("obj"), "", None),
            (Operation::DeleteObject, Method::DELETE, Some("bkt"), Some("obj"), "", None),
            (Operation::CreateMultipartUpload, Method::POST, Some("bkt"), Some("obj"), "uploads", None),
            (Operation::UploadPart, Method::PUT, Some("bkt"), Some("obj"), "partNumber=1&uploadId=u1", None),
            (Operation::UploadPartCopy, Method::PUT, Some("bkt"), Some("obj"), "partNumber=1&uploadId=u1", Some("/src/key")),
            (Operation::CompleteMultipartUpload, Method::POST, Some("bkt"), Some("obj"), "uploadId=u1", None),
            (Operation::AbortMultipartUpload, Method::DELETE, Some("bkt"), Some("obj"), "uploadId=u1", None),
            (Operation::ListParts, Method::GET, Some("bkt"), Some("obj"), "uploadId=u1", None),
            (Operation::GetObjectTagging, Method::GET, Some("bkt"), Some("obj"), "tagging", None),
            (Operation::PutObjectTagging, Method::PUT, Some("bkt"), Some("obj"), "tagging", None),
            (Operation::DeleteObjectTagging, Method::DELETE, Some("bkt"), Some("obj"), "tagging", None),
            (Operation::GetObjectLockConfiguration, Method::GET, Some("bkt"), None, "object-lock", None),
            (Operation::PutObjectLockConfiguration, Method::PUT, Some("bkt"), None, "object-lock", None),
            (Operation::GetObjectRetention, Method::GET, Some("bkt"), Some("obj"), "retention", None),
            (Operation::PutObjectRetention, Method::PUT, Some("bkt"), Some("obj"), "retention", None),
            (Operation::GetObjectLegalHold, Method::GET, Some("bkt"), Some("obj"), "legal-hold", None),
            (Operation::PutObjectLegalHold, Method::PUT, Some("bkt"), Some("obj"), "legal-hold", None),
            (Operation::GetBucketPolicy, Method::GET, Some("bkt"), None, "policy", None),
            (Operation::PutBucketPolicy, Method::PUT, Some("bkt"), None, "policy", None),
            (Operation::DeleteBucketPolicy, Method::DELETE, Some("bkt"), None, "policy", None),
            (Operation::GetBucketPolicyStatus, Method::GET, Some("bkt"), None, "policyStatus", None),
            (Operation::GetBucketAcl, Method::GET, Some("bkt"), None, "acl", None),
            (Operation::PutBucketAcl, Method::PUT, Some("bkt"), None, "acl", None),
            (Operation::GetObjectAcl, Method::GET, Some("bkt"), Some("obj"), "acl", None),
            (Operation::PutObjectAcl, Method::PUT, Some("bkt"), Some("obj"), "acl", None),
            (Operation::GetBucketOwnershipControls, Method::GET, Some("bkt"), None, "ownershipControls", None),
            (Operation::PutBucketOwnershipControls, Method::PUT, Some("bkt"), None, "ownershipControls", None),
            (Operation::DeleteBucketOwnershipControls, Method::DELETE, Some("bkt"), None, "ownershipControls", None),
            (Operation::GetPublicAccessBlock, Method::GET, Some("bkt"), None, "publicAccessBlock", None),
            (Operation::PutPublicAccessBlock, Method::PUT, Some("bkt"), None, "publicAccessBlock", None),
            (Operation::DeletePublicAccessBlock, Method::DELETE, Some("bkt"), None, "publicAccessBlock", None),
            (Operation::GetBucketEncryption, Method::GET, Some("bkt"), None, "encryption", None),
            (Operation::PutBucketEncryption, Method::PUT, Some("bkt"), None, "encryption", None),
            (Operation::GetBucketLogging, Method::GET, Some("bkt"), None, "logging", None),
            (Operation::PutBucketLogging, Method::PUT, Some("bkt"), None, "logging", None),
            (Operation::DeleteBucketEncryption, Method::DELETE, Some("bkt"), None, "encryption", None),
            (Operation::GetBucketDurability, Method::GET, Some("bkt"), None, "durability", None),
            (Operation::PutBucketDurability, Method::PUT, Some("bkt"), None, "durability", None),
            (Operation::DeleteBucketDurability, Method::DELETE, Some("bkt"), None, "durability", None),
            (Operation::GetBucketWebsite, Method::GET, Some("bkt"), None, "website", None),
            (Operation::PutBucketWebsite, Method::PUT, Some("bkt"), None, "website", None),
            (Operation::DeleteBucketWebsite, Method::DELETE, Some("bkt"), None, "website", None),
        ]
    }

    #[test]
    fn classification_table_covers_every_operation() {
        let cases = table_cases();
        let mut seen = HashSet::new();
        for (expected, method, b, k, q, copy) in &cases {
            let mut hdrs = HeaderMap::new();
            if let Some(c) = copy {
                hdrs.insert("x-amz-copy-source", c.parse().unwrap());
            }
            if *expected == Operation::PostObject {
                hdrs.insert(CONTENT_TYPE, "multipart/form-data; boundary=x".parse().unwrap());
            }
            let got = classify(method, *b, *k, q, &hdrs).unwrap();
            assert_eq!(got, *expected, "for {:?} {:?} {:?} ?{}", method, b, k, q);
            seen.insert(got);
        }
        assert_eq!(seen.len(), OPS.len(), "every OpSpec row must be covered by the table test");
        for s in OPS {
            assert!(seen.contains(&s.op), "missing {:?}", s.op);
        }
    }

    #[test]
    fn unknown_and_unbuilt_subresources_return_not_implemented() {
        let hdrs = HeaderMap::new();
        for (method, b, k, q) in [
            (Method::GET, None, None, "fooBar"),
            (Method::GET, Some("bkt"), None, "fooBar"),
            (Method::PUT, Some("bkt"), None, "fooBar"),
            (Method::GET, Some("bkt"), Some("obj"), "fooBar"),
            (Method::PUT, Some("bkt"), Some("obj"), "fooBar"),
            (Method::GET, Some("bkt"), None, "notification"),
            (Method::GET, Some("bkt"), None, "replication"),
            (Method::GET, Some("bkt"), None, "accelerate"),
            (Method::GET, Some("bkt"), None, "requestPayment"),
            (Method::GET, Some("bkt"), None, "inventory"),
            (Method::GET, Some("bkt"), None, "analytics"),
            (Method::GET, Some("bkt"), None, "metrics"),
            (Method::GET, Some("bkt"), None, "intelligent-tiering"),
            (Method::POST, Some("bkt"), Some("obj"), "select"),
            (Method::POST, Some("bkt"), Some("obj"), "restore"),
            (Method::GET, Some("bkt"), Some("obj"), "torrent"),
            (Method::PUT, Some("bkt"), Some("obj"), "uploadId=u1"),
            (Method::PUT, Some("bkt"), Some("obj"), "partNumber=1"),
            (Method::PUT, Some("bkt"), Some("obj"), "versionId=123"),
        ] {
            let res = classify(&method, b, k, q, &hdrs);
            assert!(
                matches!(res, Err(ClassifyRefusal::NotImplemented(_))),
                "expected 501 for {} {:?}/{:?}?{}, got {:?}",
                method,
                b,
                k,
                q,
                res
            );
        }

        // UploadPartCopy
        let mut copy_hdrs = HeaderMap::new();
        copy_hdrs.insert("x-amz-copy-source", "/b/s".parse().unwrap());
        assert_eq!(
            classify(&Method::PUT, Some("bkt"), Some("obj"), "partNumber=1&uploadId=u1", &copy_hdrs).unwrap(),
            Operation::UploadPartCopy
        );
    }

    #[test]
    fn classify_never_panics_on_arbitrary_inputs() {
        let methods = [Method::GET, Method::PUT, Method::POST, Method::DELETE, Method::HEAD, Method::PATCH, Method::OPTIONS];
        let buckets = [None, Some(""), Some("bkt"), Some("a/b")];
        let keys = [None, Some(""), Some("k"), Some("a/b/c")];
        let queries = ["", "fooBar", "&&=", "=%ZZ", "uploadId=1&partNumber=2", "list-type=2&prefix=a%20b", "acl&versioning"];
        for m in &methods {
            for b in &buckets {
                for k in &keys {
                    for q in &queries {
                        let _ = classify(m, *b, *k, q, &HeaderMap::new());
                    }
                }
            }
        }
    }
}
