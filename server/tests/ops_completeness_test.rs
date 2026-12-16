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

#[test]
fn c6_effective_iam_action_dispatches_versioned_actions() {
    use s3_server::iam::Iam;
    use s3_server::ops::effective_iam_action;

    assert_eq!(effective_iam_action(Operation::GetObject, false), Some("s3:GetObject"));
    assert_eq!(effective_iam_action(Operation::GetObject, true), Some("s3:GetObjectVersion"));
    assert_eq!(effective_iam_action(Operation::HeadObject, true), Some("s3:GetObjectVersion"));
    assert_eq!(effective_iam_action(Operation::DeleteObject, false), Some("s3:DeleteObject"));
    assert_eq!(effective_iam_action(Operation::DeleteObject, true), Some("s3:DeleteObjectVersion"));
    assert_eq!(effective_iam_action(Operation::GetObjectAcl, true), Some("s3:GetObjectVersionAcl"));
    assert_eq!(effective_iam_action(Operation::PutObjectAcl, true), Some("s3:PutObjectVersionAcl"));
    assert_eq!(effective_iam_action(Operation::GetObjectTagging, true), Some("s3:GetObjectVersionTagging"));
    assert_eq!(effective_iam_action(Operation::PutObjectTagging, true), Some("s3:PutObjectVersionTagging"));
    assert_eq!(effective_iam_action(Operation::DeleteObjectTagging, true), Some("s3:DeleteObjectVersionTagging"));
    assert_eq!(effective_iam_action(Operation::GetObjectAttributes, true), Some("s3:GetObjectVersionAttributes"));

    // DeleteObjects precheck allows a user who only has s3:DeleteObjectVersion (per-key enforces exact action).
    let iam = Iam::parse(
        r#"
[[users]]
name = "verdel"
account = "root"
access_key = "AKVERDEL000000000001"
secret_key = "verdel-secret-key-0123456789abcdefgh"
policy = '{"Statement":[{"Effect":"Allow","Action":"s3:DeleteObjectVersion","Resource":"arn:aws:s3:::bkt/*"},{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::bkt/*"}]}'
"#,
    )
    .expect("parse iam");
    assert_eq!(
        iam.may_delete_in_bucket("verdel", "bkt"),
        PolicyMatch::Allow,
        "C6: DeleteObjects precheck must not blanket-deny a user allowed s3:DeleteObjectVersion"
    );
}

#[tokio::test]
async fn c5_and_c6_authorize_blocks_worm_downgrade_and_versioned_explicit_deny() {
    use reqwest::{Method, StatusCode};
    use s3_server::request_log::clf_time;
    use s3_server::{
        compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
        SigV4KeyCache,
    };
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    let tmp_cfg = std::env::temp_dir().join(format!("awanfs_c5_c6_iam_{}.toml", std::process::id()));
    std::fs::write(
        &tmp_cfg,
        r#"
[[users]]
name = "putonly"
account = "root"
access_key = "AKPUTONLY00000000001"
secret_key = "putonly-secret-key-0123456789abcdefg"
policy = '{"Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:GetObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::c5bkt/*"},{"Effect":"Deny","Action":["s3:GetObjectVersion","s3:DeleteObjectVersion"],"Resource":"arn:aws:s3:::c5bkt/*"}]}'
"#,
    )
    .expect("write temp iam");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp_cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let mut state = S3ServiceState::new();
    state.auth = AuthConfig {
        credentials: Some(("ROOTAK".to_string(), "ROOTSK0123456789abcdef0123456789".to_string())),
        allow_anonymous: false,
    };
    *state.iam.write() = Some(s3_server::iam::ReloadingIam::open(&tmp_cfg).expect("open iam"));
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::new(state))
        .await
        .expect("start_s3_reactor");
    let host = handle.local_addr.to_string();
    let client = reqwest::Client::new();

    let send_signed = |method: Method, path: &str, query: &str, extra_hdrs: &[(&str, &str)], ak: &str, sk: &str| {
        let secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
        let t = clf_time(secs);
        let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
        let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
        let amz_date = format!("{}{:02}{}T{}{}{}Z", &t[7..11], m, &t[0..2], &t[12..14], &t[15..17], &t[18..20]);
        let date8 = &amz_date[..8];
        let payload_hash = sha256_hex(b"");
        let mut hdrs: Vec<(String, String)> = vec![
            ("host".to_string(), host.clone()),
            ("x-amz-content-sha256".to_string(), payload_hash.clone()),
            ("x-amz-date".to_string(), amz_date.clone()),
        ];
        for (k, v) in extra_hdrs {
            hdrs.push((k.to_ascii_lowercase(), (*v).to_string()));
        }
        hdrs.sort_by(|a, b| a.0.cmp(&b.0));
        let signed_headers: String = hdrs.iter().map(|(k, _)| k.as_str()).collect::<Vec<_>>().join(";");
        let mut canon_hdrs = String::new();
        for (k, v) in &hdrs {
            canon_hdrs.push_str(k);
            canon_hdrs.push(':');
            canon_hdrs.push_str(v.trim());
            canon_hdrs.push('\n');
        }
        let canon_req = format!("{}\n{path}\n{query}\n{canon_hdrs}\n{signed_headers}\n{payload_hash}", method.as_str());
        let cr_hash = sha256_hex(canon_req.as_bytes());
        let sts = format!("AWS4-HMAC-SHA256\n{amz_date}\n{date8}/us-east-1/s3/aws4_request\n{cr_hash}");
        let cache = SigV4KeyCache::new();
        let sig = compute_sigv4_signature(&cache, sk, date8, "us-east-1", "s3", &sts);
        let auth_hdr = format!(
            "AWS4-HMAC-SHA256 Credential={ak}/{date8}/us-east-1/s3/aws4_request, SignedHeaders={signed_headers}, Signature={sig}"
        );
        let url = if query.is_empty() {
            format!("http://{host}{path}")
        } else {
            format!("http://{host}{path}?{query}")
        };
        let is_put = method == Method::PUT;
        let mut rb = client.request(method, url);
        for (k, v) in &hdrs {
            if k != "host" {
                rb = rb.header(k.as_str(), v.as_str());
            }
        }
        if is_put {
            rb = rb.header("content-length", "0");
        }
        rb.header("authorization", auth_hdr).body(Vec::new())
    };

    // Root creates bucket c5bkt.
    let create_resp = send_signed(Method::PUT, "/c5bkt", "", &[], "ROOTAK", "ROOTSK0123456789abcdef0123456789")
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), StatusCode::OK);

    // 1. Plain PutObject by putonly user succeeds.
    let ok_resp = send_signed(Method::PUT, "/c5bkt/plain", "", &[], "AKPUTONLY00000000001", "putonly-secret-key-0123456789abcdefg")
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK, "plain PutObject must succeed");

    // 2. C5: PutObject with x-amz-object-lock-mode (WORM downgrade attempt) must be 403 AccessDenied.
    let worm_resp = send_signed(
        Method::PUT,
        "/c5bkt/worm",
        "",
        &[
            ("x-amz-object-lock-mode", "GOVERNANCE"),
            ("x-amz-object-lock-retain-until-date", "2099-01-01T00:00:00Z"),
        ],
        "AKPUTONLY00000000001",
        "putonly-secret-key-0123456789abcdefg",
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        worm_resp.status(),
        StatusCode::FORBIDDEN,
        "C5: PutObject-only user must not set x-amz-object-lock-mode"
    );

    // 3. C5: PutObject with x-amz-acl must be 403 AccessDenied without s3:PutObjectAcl.
    let acl_resp = send_signed(
        Method::PUT,
        "/c5bkt/acl",
        "",
        &[("x-amz-acl", "public-read")],
        "AKPUTONLY00000000001",
        "putonly-secret-key-0123456789abcdefg",
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        acl_resp.status(),
        StatusCode::FORBIDDEN,
        "C5: PutObject-only user must not set x-amz-acl"
    );

    // 4. C5: PutObject with x-amz-tagging must be 403 AccessDenied without s3:PutObjectTagging.
    let tag_resp = send_signed(
        Method::PUT,
        "/c5bkt/tag",
        "",
        &[("x-amz-tagging", "env=prod")],
        "AKPUTONLY00000000001",
        "putonly-secret-key-0123456789abcdefg",
    )
    .send()
    .await
    .unwrap();
    assert_eq!(
        tag_resp.status(),
        StatusCode::FORBIDDEN,
        "C5: PutObject-only user must not set x-amz-tagging"
    );

    // 5. C6: Unversioned GET succeeds, but versioned GET (?versionId=null) hits ExplicitDeny on s3:GetObjectVersion.
    let get_unver = send_signed(Method::GET, "/c5bkt/plain", "", &[], "AKPUTONLY00000000001", "putonly-secret-key-0123456789abcdefg")
        .send()
        .await
        .unwrap();
    assert_eq!(get_unver.status(), StatusCode::OK);

    let get_ver = send_signed(Method::GET, "/c5bkt/plain", "versionId=null", &[], "AKPUTONLY00000000001", "putonly-secret-key-0123456789abcdefg")
        .send()
        .await
        .unwrap();
    assert_eq!(
        get_ver.status(),
        StatusCode::FORBIDDEN,
        "C6: versioned GET must enforce ExplicitDeny on s3:GetObjectVersion"
    );

    let del_ver = send_signed(Method::DELETE, "/c5bkt/plain", "versionId=null", &[], "AKPUTONLY00000000001", "putonly-secret-key-0123456789abcdefg")
        .send()
        .await
        .unwrap();
    assert_eq!(
        del_ver.status(),
        StatusCode::FORBIDDEN,
        "C6: versioned DELETE must enforce ExplicitDeny on s3:DeleteObjectVersion"
    );

    handle.shutdown();
    let _ = std::fs::remove_file(&tmp_cfg);
}
