//! Auto-discovering OPS completeness gate and Unit 3 authorization, policy, and
//! production-profile negative controls (issue #882).

use s3_server::authz::{
    authorize, authorize_bypass_governance, AclGrant, AclGrants, AuthzContext, BucketOwnership,
    BucketPolicyDecision, BucketTarget, Decision, Grantee, ObjectTarget, PolicyMatch,
    PublicAccessBlock,
};
use s3_server::iam::Principal;
use s3_server::ops::{spec, AclPermission, Operation, OPS};
use s3_server::policy::{parse_bucket_policy, PolicyRequestContext};
use s3_server::profile::KNOWN_DEFAULT_SECRETS;
use std::marker::PhantomData;
use std::path::Path;

#[test]
fn c4_object_lock_and_bucket_metadata_ops_forbid_acl_authorization() {
    let must_have_no_acl = [
        Operation::GetBucketVersioning,
        Operation::GetBucketLifecycle,
        Operation::GetBucketCors,
        Operation::GetBucketTagging,
        Operation::GetBucketDurability,
        Operation::GetObjectLockConfiguration,
        Operation::PutObjectLockConfiguration,
        Operation::GetObjectRetention,
        Operation::PutObjectRetention,
        Operation::GetObjectLegalHold,
        Operation::PutObjectLegalHold,
    ];
    for op in must_have_no_acl {
        let s = spec(op);
        assert!(
            s.acl_permission.is_none(),
            "Operation {:?} must have acl_permission = None, got {:?}",
            op,
            s.acl_permission
        );
    }

    // authorize_bypass_governance must NEVER allow via ACL even with public-write ACL.
    let acl = AclGrants {
        grants: vec![AclGrant {
            grantee: Grantee::AllUsers,
            permission: AclPermission::Write,
        }],
    };
    let bucket = BucketTarget {
        name: "worm-bkt",
        owner_account: "root",
        ownership: BucketOwnership::ObjectWriter,
        public_access_block: PublicAccessBlock::default(),
        policy: BucketPolicyDecision::none(),
        acl: &acl,
    };
    let obj = ObjectTarget {
        key: "locked.txt",
        owner_account: "root",
        acl: &acl,
    };
    let ctx = AuthzContext {
        identity_policy: PolicyMatch::NoOpinion,
        _marker: PhantomData,
    };
    let dec = authorize_bypass_governance(&Principal::Anonymous, Some(&bucket), Some(&obj), &ctx);
    assert!(
        matches!(dec, Decision::Deny { .. }),
        "authorize_bypass_governance must deny ACL-only caller, got {dec:?}"
    );
}

#[test]
fn h3_and_m12_object_writer_ownership_and_root_recovery_enforced() {
    // 1. H3: Under ObjectWriter, the bucket owner's bucket policy cannot grant access
    // to an object owned by a different account.
    let empty_acl = AclGrants::default();
    let bucket = BucketTarget {
        name: "owner-bkt",
        owner_account: "root",
        ownership: BucketOwnership::ObjectWriter,
        public_access_block: PublicAccessBlock::default(),
        policy: BucketPolicyDecision {
            allow: true,
            explicit_deny: false,
            is_public: false,
            conditions_hold: true,
        },
        acl: &empty_acl,
    };
    let obj_other = ObjectTarget {
        key: "foreign.txt",
        owner_account: "other-acct",
        acl: &empty_acl,
    };
    let third_user = Principal::User {
        account: "third-acct".to_string(),
        name: "charlie".to_string(),
        id: "charlie-id".to_string(),
    };
    let ctx_allow = AuthzContext {
        identity_policy: PolicyMatch::Allow,
        _marker: PhantomData,
    };
    let dec = authorize(
        &third_user,
        Operation::GetObject,
        Some(&bucket),
        Some(&obj_other),
        &ctx_allow,
    );
    assert!(
        matches!(dec, Decision::Deny { .. }),
        "H3: ObjectWriter bucket policy must not grant access to another account's object, got {dec:?}"
    );

    // 2. M12: Principal::Root must NOT bypass ExplicitDeny on a bucket owned by ANOTHER account.
    let other_bucket = BucketTarget {
        name: "tenant-bkt",
        owner_account: "tenant-acct",
        ownership: BucketOwnership::BucketOwnerEnforced,
        public_access_block: PublicAccessBlock::default(),
        policy: BucketPolicyDecision {
            allow: false,
            explicit_deny: true,
            is_public: false,
            conditions_hold: true,
        },
        acl: &empty_acl,
    };
    let ctx_no_id = AuthzContext {
        identity_policy: PolicyMatch::NoOpinion,
        _marker: PhantomData,
    };
    let dec = authorize(
        &Principal::Root,
        Operation::DeleteBucketPolicy,
        Some(&other_bucket),
        None,
        &ctx_no_id,
    );
    assert!(
        matches!(dec, Decision::Deny { .. }),
        "M12: Principal::Root must not bypass ExplicitDeny on another account's bucket, got {dec:?}"
    );
}

#[test]
fn h4_pab_detects_four_slash2_cidrs_covering_entire_internet() {
    let json = r#"{
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": "arn:aws:s3:::bkt/*",
            "Condition": {
                "IpAddress": {
                    "aws:SourceIp": ["0.0.0.0/2", "64.0.0.0/2", "128.0.0.0/2", "192.0.0.0/2"]
                }
            }
        }]
    }"#;
    let pol = parse_bucket_policy(json).expect("valid policy");
    assert!(
        pol.is_public,
        "H4: 4x /2 IPv4 CIDRs cover 100% of IPv4 space and must be classified as public"
    );
}

#[test]
fn h5_and_l4_policy_conditions_ipv4_mapped_tz_tag_case_and_nan() {
    // 1. IPv4-mapped IPv6 `::ffff:10.1.2.3` must match `10.0.0.0/8` (so Deny + IpAddress blocks it!).
    let ip_pol = parse_bucket_policy(
        r#"{
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": "arn:aws:s3:::bkt/*",
                "Condition": {"IpAddress": {"aws:SourceIp": "10.0.0.0/8"}}
            }]
        }"#,
    )
    .unwrap();
    let ctx = PolicyRequestContext {
        source_ip: Some("::ffff:10.1.2.3"),
        ..Default::default()
    };
    let res = ip_pol.evaluate(&Principal::Anonymous, &["s3:GetObject"], "arn:aws:s3:::bkt/k", &ctx);
    assert!(
        res.explicit_deny,
        "H5: ::ffff:10.1.2.3 must match Deny IpAddress 10.0.0.0/8"
    );

    // 2. Tag key case sensitivity: `s3:ExistingObjectTag/Env` must NOT match tag `env=prod`.
    let tag_pol = parse_bucket_policy(
        r#"{
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:GetObject",
                "Resource": "arn:aws:s3:::bkt/*",
                "Condition": {"StringEquals": {"s3:ExistingObjectTag/Env": "prod"}}
            }]
        }"#,
    )
    .unwrap();
    let lower_tags = vec![("env".to_string(), "prod".to_string())];
    let ctx_lower = PolicyRequestContext {
        existing_tags: &lower_tags,
        ..Default::default()
    };
    let res_lower = tag_pol.evaluate(&Principal::Anonymous, &["s3:GetObject"], "arn:aws:s3:::bkt/k", &ctx_lower);
    assert!(
        !res_lower.allow,
        "H5: s3:ExistingObjectTag/Env must be case-sensitive and not match 'env'"
    );

    // 3. L4: NaN must not satisfy NumericNotEquals.
    let num_pol = parse_bucket_policy(
        r#"{
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:ListBucket",
                "Resource": "arn:aws:s3:::bkt",
                "Condition": {"NumericNotEquals": {"s3:max-keys": "10"}}
            }]
        }"#,
    )
    .unwrap();
    let ctx_nan = PolicyRequestContext {
        max_keys: Some("NaN"),
        ..Default::default()
    };
    let res_nan = num_pol.evaluate(&Principal::Anonymous, &["s3:ListBucket"], "arn:aws:s3:::bkt", &ctx_nan);
    assert!(!res_nan.allow, "L4: NaN must not satisfy NumericNotEquals");
}

#[test]
fn f46_all_published_repo_secrets_are_blocked_in_production() {
    // Spot-check newly added published repo secrets from deploy/awanfs.example.toml and docs.
    let must_block = [
        "change-me-admin-secret-at-least-32-bytes-long",
        "change-me-backup-secret-at-least-32-bytes-long",
        "change-me-readonly-secret-at-least-32-bytes-long",
    ];
    for s in must_block {
        assert!(
            KNOWN_DEFAULT_SECRETS.contains(&s),
            "F46: published example secret {s:?} must be in KNOWN_DEFAULT_SECRETS"
        );
    }
}

#[test]
fn auto_discover_no_control_plane_op_uses_unverified_read_body_admitted() {
    let ops_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src").join("ops");
    let mut violations = Vec::new();
    for entry in std::fs::read_dir(&ops_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|s| s.to_str()) != Some("rs") {
            continue;
        }
        let name = path.file_name().unwrap().to_str().unwrap().to_string();
        // Only data-plane object.rs (PutObject) and multipart.rs (UploadPart) may call read_body_admitted
        // directly (they verify payload_hash_ok / aws-chunked themselves).
        if name == "object.rs" || name == "multipart.rs" {
            continue;
        }
        let text = std::fs::read_to_string(&path).unwrap();
        if text.contains("read_body_admitted") {
            violations.push(name);
        }
    }
    assert!(
        violations.is_empty(),
        "Control-plane ops must use read_body_verified(), not read_body_admitted(): {violations:?}"
    );
    // Also sanity-check OPS table isn't empty.
    assert!(!OPS.is_empty());
}
