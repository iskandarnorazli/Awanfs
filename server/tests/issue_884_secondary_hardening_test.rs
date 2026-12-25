//! Issue #884 secondary hardening tests & exact-reason negative controls:
//! - F51: TLS `--key` Unix `0o077` permission enforcement, open-once fstat TOCTOU closure,
//!   and `(mtime, len, ino, ctime)` `FileStamp` reload detection across `ReloadingCert`,
//!   `ReloadingClientCa`, and `ReloadingIam`.
//! - F56: Fail closed when `object_view_for` fails on unreadable/corrupt object attributes
//!   (never returning empty tags/owner/attrs to bypass `s3:ExistingObjectTag/*` Deny or SSE auth).
//! - F69 & F71: Streaming EC GET / Range GET, streaming SSE `FULL_OBJECT` multipart checksums,
//!   and streaming compressed `CopyObject` within tight `BodyBudget` limits.
//! - M3: OS boot-ID detection on Linux, Windows, and macOS (`SystemClock::os_boot_id`).
//! - H3.1: Step 5 cross-account ACL evaluation requires caller's identity policy `Allow`.

use reqwest::StatusCode;
use s3_server::authz::{
    authorize, AclGrant, AclGrants, AuthzContext, BucketOwnership, BucketPolicyDecision,
    BucketTarget, Decision, Grantee, ObjectTarget, PolicyMatch, PublicAccessBlock, Reason,
};
use s3_server::clock::{Clock, SystemClock};
use s3_server::iam::{Principal, ReloadingIam};
use s3_server::memory::BodyBudget;
use s3_server::ops::{AclPermission, Operation};
use s3_server::pool::PoolConfig;
use s3_server::s3_api::OpenLimits;
use s3_server::sse::SseMasterKey;
use s3_server::tls::{ClientCertMode, Reloadable, ReloadingCert, ReloadingClientCa};
use s3_server::{start_s3_reactor, S3ServiceState};
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("awanfs_884_{}_{}_{}", name, std::process::id(), seq));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn tls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

fn mtls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mtls")
        .join(name)
}

fn copy_key_0600(src: &Path, dst: &Path) {
    std::fs::copy(src, dst).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn write_secret_0600(dst: &Path, content: &[u8]) {
    std::fs::write(dst, content).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

// ---------------------------------------------------------------------------
// F51: TLS --key permissions & FileStamp reload across same-second mtime
// ---------------------------------------------------------------------------

#[test]
fn f51_tls_key_permissions_and_same_mtime_file_stamp_reload() {
    let dir = temp_dir("f51");

    // 1. On Unix, world/group-readable TLS private key must be rejected with chmod 600 message.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let bad_key = dir.join("world_readable.key");
        std::fs::copy(tls_fixture("key.pem"), &bad_key).unwrap();
        std::fs::set_permissions(&bad_key, std::fs::Permissions::from_mode(0o644)).unwrap();
        let err = match s3_server::tls::load_certified_key(&tls_fixture("cert.pem"), &bad_key) {
            Ok(_) => panic!("0644 TLS private key must be rejected"),
            Err(e) => e,
        };
        assert!(
            err.contains("readable by others") && err.contains("chmod 600"),
            "unexpected TLS key permission error: {err}"
        );
    }

    // 2. ReloadingCert detects same-second replacement (same mtime, different len/inode).
    let cert_p = dir.join("cert.pem");
    let key_p = dir.join("key.pem");
    std::fs::copy(tls_fixture("cert.pem"), &cert_p).unwrap();
    copy_key_0600(&tls_fixture("key.pem"), &key_p);
    let fixed_mtime = SystemTime::UNIX_EPOCH + Duration::from_secs(1_730_000_000);
    std::fs::File::options().write(true).open(&cert_p).unwrap().set_modified(fixed_mtime).unwrap();
    std::fs::File::options().write(true).open(&key_p).unwrap().set_modified(fixed_mtime).unwrap();

    let reloading_cert = ReloadingCert::open(&cert_p, &key_p).unwrap();
    assert!(!reloading_cert.reload_if_changed().unwrap());

    // Replace cert+key with cert2/key2 padded with a trailing newline so len differs while mtime stays identical.
    let mut cert2_bytes = std::fs::read(tls_fixture("cert2.pem")).unwrap();
    cert2_bytes.extend_from_slice(b"\n# rotated\n");
    let mut key2_bytes = std::fs::read(tls_fixture("key2.pem")).unwrap();
    key2_bytes.extend_from_slice(b"\n# rotated\n");
    std::fs::write(&cert_p, &cert2_bytes).unwrap();
    write_secret_0600(&key_p, &key2_bytes);
    std::fs::File::options().write(true).open(&cert_p).unwrap().set_modified(fixed_mtime).unwrap();
    std::fs::File::options().write(true).open(&key_p).unwrap().set_modified(fixed_mtime).unwrap();

    assert!(
        reloading_cert.reload_if_changed().unwrap(),
        "ReloadingCert must detect same-mtime content/length/inode update via FileStamp"
    );

    // 3. ReloadingClientCa detects same-mtime replacement.
    let ca_p = dir.join("ca.pem");
    let ca1 = std::fs::read(mtls_fixture("ca.pem")).unwrap();
    std::fs::write(&ca_p, &ca1).unwrap();
    std::fs::File::options().write(true).open(&ca_p).unwrap().set_modified(fixed_mtime).unwrap();
    let reloading_ca = ReloadingClientCa::open(&ca_p, ClientCertMode::Optional).unwrap();
    assert!(!reloading_ca.reload_if_changed().unwrap());

    let mut ca2 = ca1.clone();
    ca2.extend_from_slice(b"\n# rotated ca\n");
    std::fs::write(&ca_p, &ca2).unwrap();
    std::fs::File::options().write(true).open(&ca_p).unwrap().set_modified(fixed_mtime).unwrap();
    assert!(
        reloading_ca.reload_if_changed().unwrap(),
        "ReloadingClientCa must detect same-mtime update via FileStamp"
    );

    // 4. ReloadingIam detects same-mtime replacement via FileStamp.
    let iam_p = dir.join("iam.toml");
    let iam1 = br#"[[users]]
name = "alice"
access_key = "ALICEKEY0001"
secret_key = "alice-secret-key-000000000000000000001"
policy = '{"Statement": []}'
"#;
    write_secret_0600(&iam_p, iam1);
    std::fs::File::options().write(true).open(&iam_p).unwrap().set_modified(fixed_mtime).unwrap();
    let reloading_iam = ReloadingIam::open(&iam_p).unwrap();
    let gen1 = reloading_iam.generation();
    assert!(!reloading_iam.reload_if_changed().unwrap());

    let iam2 = br#"[[users]]
name = "alice"
access_key = "ALICEKEY0001"
secret_key = "alice-secret-key-000000000000000000001"
policy = '{"Statement": []}'

[[users]]
name = "bob"
access_key = "BOBKEY000002"
secret_key = "bob-secret-key-00000000000000000000002"
policy = '{"Statement": []}'
"#;
    write_secret_0600(&iam_p, iam2);
    std::fs::File::options().write(true).open(&iam_p).unwrap().set_modified(fixed_mtime).unwrap();
    assert!(
        reloading_iam.reload_if_changed().unwrap(),
        "ReloadingIam must detect same-mtime update via FileStamp"
    );
    assert!(reloading_iam.generation() > gen1);
    assert!(reloading_iam.current().user("BOBKEY000002").is_some());

    // 5. SseMasterKey::from_file opens once + fstats cleanly.
    let sse_p = dir.join("master.key");
    write_secret_0600(&sse_p, b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef");
    assert_eq!(SseMasterKey::from_file(&sse_p).unwrap().len(), 1);

    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// M3: OS boot-ID detection on Linux, Windows, and macOS
// ---------------------------------------------------------------------------

#[test]
fn m3_system_clock_reports_deterministic_os_boot_id() {
    #[cfg(any(target_os = "linux", target_os = "windows", target_os = "macos"))]
    {
        let clk = SystemClock;
        let b1 = clk
            .os_boot_id()
            .expect("SystemClock::os_boot_id must return Some on Linux/Windows/macOS");
        let b2 = clk
            .os_boot_id()
            .expect("SystemClock::os_boot_id must be deterministic within one boot");
        assert!(!b1.is_empty(), "boot id must be non-empty");
        assert_eq!(b1, b2, "boot id must remain identical during the same boot");
        #[cfg(target_os = "windows")]
        assert!(
            b1.starts_with("win:"),
            "Windows boot id must carry win: prefix, got: {b1}"
        );
    }
}

// ---------------------------------------------------------------------------
// H3.1: Step 5 cross-account ACL requires caller identity policy Allow
// ---------------------------------------------------------------------------

#[test]
fn h31_cross_account_acl_requires_identity_policy_allow() {
    let bob = Principal::User {
        name: "bob".to_string(),
        account: "acct-b".to_string(),
        id: "id-bob".to_string(),
    };
    let alice = Principal::User {
        name: "alice".to_string(),
        account: "acct-a".to_string(),
        id: "id-alice".to_string(),
    };
    let acl = AclGrants {
        grants: vec![
            AclGrant {
                grantee: Grantee::CanonicalUser("id-bob".to_string()),
                permission: AclPermission::Read,
            },
            AclGrant {
                grantee: Grantee::CanonicalUser("id-alice".to_string()),
                permission: AclPermission::Read,
            },
        ],
    };
    let bucket = BucketTarget {
        name: "shared-bkt",
        owner_account: "acct-a",
        ownership: BucketOwnership::ObjectWriter,
        public_access_block: PublicAccessBlock::default(),
        policy: BucketPolicyDecision::none(),
        acl: &acl,
    };
    let object = ObjectTarget {
        key: "obj",
        owner_account: "acct-a",
        acl: &acl,
    };

    // Negative control (H3.1): cross-account user with ACL grant but identity_policy = NoOpinion MUST be denied.
    assert_eq!(
        authorize(
            &bob,
            Operation::GetObject,
            Some(&bucket),
            Some(&object),
            &AuthzContext {
                identity_policy: PolicyMatch::NoOpinion,
                _marker: PhantomData,
            },
        ),
        Decision::Deny {
            code: "AccessDenied",
            reason: Reason::DefaultDeny,
        }
    );

    // Positive control: cross-account user with BOTH ACL grant AND identity_policy = Allow is allowed.
    assert_eq!(
        authorize(
            &bob,
            Operation::GetObject,
            Some(&bucket),
            Some(&object),
            &AuthzContext {
                identity_policy: PolicyMatch::Allow,
                _marker: PhantomData,
            },
        ),
        Decision::Allow(Reason::Acl)
    );

    // Same-account user with ACL grant and NoOpinion remains allowed via Step 5 ACL.
    assert_eq!(
        authorize(
            &alice,
            Operation::GetObject,
            Some(&bucket),
            Some(&object),
            &AuthzContext {
                identity_policy: PolicyMatch::NoOpinion,
                _marker: PhantomData,
            },
        ),
        Decision::Allow(Reason::Acl)
    );
}

// ---------------------------------------------------------------------------
// F56: Fail closed when object_view_for fails on unreadable EC / volume attrs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn f56_unreadable_ec_object_attrs_fail_closed_instead_of_empty_tags_or_attrs() {
    let dir = temp_dir("f56");
    let drives: Vec<PathBuf> = (0..4).map(|i| dir.join(format!("d{}", i))).collect();
    for d in &drives {
        std::fs::create_dir_all(d).unwrap();
    }
    let mut cfg = PoolConfig::new(drives).unwrap();
    cfg.erasure_threshold = 1024 * 1024;
    let state = Arc::new(
        S3ServiceState::try_with_pool_config(cfg, Arc::new(SystemClock), OpenLimits::default())
            .unwrap(),
    );
    let pool = Arc::clone(state.pool.as_ref().unwrap());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/bkt-f56", url)).send().await.unwrap().status(), StatusCode::OK);
    // Enable versioning so both unversioned resolve_object_meta and version_get_response paths exercise EC attrs.
    let ver_xml = "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>";
    assert_eq!(
        c.put(format!("{}/bkt-f56?versioning", url)).body(ver_xml).send().await.unwrap().status(),
        StatusCode::OK
    );

    // Attach a bucket policy denying GetObject when tag secret=yes.
    let policy = r#"{
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": "arn:aws:s3:::bkt-f56/*",
            "Condition": {"StringEquals": {"s3:ExistingObjectTag/secret": "yes"}}
        }]
    }"#;
    assert_eq!(
        c.put(format!("{}/bkt-f56?policy", url)).body(policy).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );

    // Put an EC-sized object (2 MiB >= 1 MiB threshold) WITH x-amz-tagging: secret=yes (sets FLAG_ATTRS).
    let payload = vec![b'X'; 2 * 1024 * 1024];
    let put_resp = c
        .put(format!("{}/bkt-f56/tagged-ec.bin", url))
        .header("x-amz-tagging", "secret=yes")
        .body(payload)
        .send()
        .await
        .unwrap();
    assert_eq!(put_resp.status(), StatusCode::OK);
    let vid = put_resp
        .headers()
        .get("x-amz-version-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();

    // Baseline: while all drives are online, the Deny policy blocks GET with 403 AccessDenied.
    let denied = c.get(format!("{}/bkt-f56/tagged-ec.bin", url)).send().await.unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    // Take the drive and volume hosting the object's attrs/tags needle offline (simulating
    // a drive missing/unreadable at boot while 3/4 EC shards remain online).
    // An unsafe fallback would serve 200 OK with empty tags/attrs and bypass ExplicitDeny!
    // F56 MUST fail closed with 500 InternalError (empty body on HEAD), NEVER 200.
    let b_id = state.engine.read().lookup_bucket("bkt-f56").unwrap();
    let (vol_id, _) = s3_server::volume::split_offset(
        state
            .engine
            .read()
            .get_object(b_id, b"tagged-ec.bin")
            .unwrap()
            .vol_offset,
    );
    let needle_drive = pool.drive_index_for_active_volume(vol_id).unwrap_or(0);
    pool.set_drive_offline(needle_drive, true);
    let removed_vm = state.volumes.write().remove(&vol_id);
    assert!(removed_vm.is_some(), "expected vol_id {} to exist in state.volumes", vol_id);
    let saved_primary = {
        let mut vm_guard = state.volume_manager.write();
        if vm_guard.as_ref().is_some_and(|v| v.id() == vol_id) {
            vm_guard.take()
        } else {
            None
        }
    };
    state.payload_cache.clear();

    let resp_cur = c.get(format!("{}/bkt-f56/tagged-ec.bin", url)).send().await.unwrap();
    assert_eq!(
        resp_cur.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "F56: offline attr volume MUST fail closed with 500, got {}",
        resp_cur.status()
    );
    let cur_body = resp_cur.text().await.unwrap();
    assert!(cur_body.contains("InternalError"), "expected InternalError XML, got: {cur_body}");

    let resp_head = c.head(format!("{}/bkt-f56/tagged-ec.bin", url)).send().await.unwrap();
    assert_eq!(resp_head.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(resp_head.bytes().await.unwrap().is_empty(), "HEAD 500 must carry empty body");

    let resp_ver = c
        .get(format!("{}/bkt-f56/tagged-ec.bin?versionId={}", url, vid))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp_ver.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "F56: version_get_response with unreadable EC attrs MUST fail closed with 500, got {}",
        resp_ver.status()
    );

    let resp_ver_head = c
        .head(format!("{}/bkt-f56/tagged-ec.bin?versionId={}", url, vid))
        .send()
        .await
        .unwrap();
    assert_eq!(resp_ver_head.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(resp_ver_head.bytes().await.unwrap().is_empty(), "versioned HEAD 500 must carry empty body");

    let resp_acl = c
        .get(format!("{}/bkt-f56/tagged-ec.bin?acl", url))
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp_acl.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "F56: GetObjectAcl with unreadable attrs must fail closed with 500, got {}",
        resp_acl.status()
    );

    // Restore volume/drive so shutdown cleans up cleanly and verify Deny policy still fires.
    if let Some(vm) = removed_vm {
        state.volumes.write().insert(vol_id, vm);
    }
    if let Some(vm) = saved_primary {
        *state.volume_manager.write() = Some(vm);
    }
    pool.set_drive_offline(needle_drive, false);
    let denied_again = c.get(format!("{}/bkt-f56/tagged-ec.bin", url)).send().await.unwrap();
    assert_eq!(denied_again.status(), StatusCode::FORBIDDEN);

    handle.shutdown_gracefully(Duration::from_secs(2)).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// F69 & F71: Streaming EC GET/Range GET, SSE FULL_OBJECT multipart checksum,
//            and compressed CopyObject under tight BodyBudget
// ---------------------------------------------------------------------------

#[tokio::test]
async fn f69_f71_ec_get_streams_within_body_budget_and_fails_closed_under_quorum() {
    let dir = temp_dir("f69_ec");
    let drives: Vec<PathBuf> = (0..4).map(|i| dir.join(format!("d{}", i))).collect();
    for d in &drives {
        std::fs::create_dir_all(d).unwrap();
    }
    let mut cfg = PoolConfig::new(drives).unwrap();
    cfg.erasure_threshold = 1024 * 1024;
    let mut state_inner =
        S3ServiceState::try_with_pool_config(cfg, Arc::new(SystemClock), OpenLimits::default())
            .unwrap();
    // Tight 5 MiB BodyBudget (< 9 MiB object size!) proves EC GET/Range GET streams per stripe.
    state_inner.body_budget = Arc::new(BodyBudget::new(5 * 1024 * 1024));
    let state = Arc::new(state_inner);
    let pool = Arc::clone(state.pool.as_ref().unwrap());
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/bkt-ec-stream", url)).send().await.unwrap().status(), StatusCode::OK);
    // 9 MiB object -> 3 EC stripes (4 MiB + 4 MiB + 1 MiB).
    let payload: Vec<u8> = (0..(9 * 1024 * 1024)).map(|i| ((i * 31 + 17) & 0xFF) as u8).collect();
    let put = c
        .put(format!("{}/bkt-ec-stream/big.bin", url))
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put.status(), StatusCode::OK);

    // 1. Healthy full GET streams all 9 MiB within 5 MiB BodyBudget (assert admission fired & bounded).
    state.body_budget.reset_peak();
    let get_ok = c.get(format!("{}/bkt-ec-stream/big.bin", url)).send().await.unwrap();
    assert_eq!(get_ok.status(), StatusCode::OK);
    assert_eq!(get_ok.bytes().await.unwrap().as_ref(), payload.as_slice());
    assert!(
        state.body_budget.total_acquired() > 0 && state.body_budget.peak_in_use() <= 5 * 1024 * 1024,
        "EC GET must acquire BodyBudget per stripe within 5 MiB limit (total={}, peak={})",
        state.body_budget.total_acquired(),
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0, "EC GET must release all BodyBudget permits on completion");

    // 2. Degraded (1 drive offline) multi-stripe Range GET crossing stripe boundaries (3 MiB..7 MiB).
    pool.set_drive_offline(2, true);
    state.body_budget.reset_peak();
    let range_start = 3 * 1024 * 1024usize;
    let range_end = 7 * 1024 * 1024 - 1usize;
    let get_range = c
        .get(format!("{}/bkt-ec-stream/big.bin", url))
        .header("range", format!("bytes={}-{}", range_start, range_end))
        .send()
        .await
        .unwrap();
    assert_eq!(get_range.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        get_range.bytes().await.unwrap().as_ref(),
        &payload[range_start..=range_end]
    );
    assert!(
        state.body_budget.total_acquired() > 0 && state.body_budget.peak_in_use() <= 5 * 1024 * 1024,
        "Degraded EC Range GET must stream within BodyBudget (total={}, peak={})",
        state.body_budget.total_acquired(),
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0);

    // 2b. F-07 regression: 1-byte Range GET still charges full stripe_data_size (4 MiB), not 1 byte.
    state.body_budget.reset_peak();
    let get_one = c
        .get(format!("{}/bkt-ec-stream/big.bin", url))
        .header("range", "bytes=0-0")
        .send()
        .await
        .unwrap();
    assert_eq!(get_one.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(get_one.bytes().await.unwrap().as_ref(), &payload[..1]);
    assert!(
        state.body_budget.peak_in_use() >= 4 * 1024 * 1024,
        "F-07: 1-byte EC Range GET must charge full 4 MiB stripe_data_size (peak={})",
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0);

    // 3. Negative control: 2 drives offline (< K=3) must fail closed upfront with 503 ServiceUnavailable.
    pool.set_drive_offline(3, true);
    let get_fail = c.get(format!("{}/bkt-ec-stream/big.bin", url)).send().await.unwrap();
    assert_eq!(get_fail.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = get_fail.text().await.unwrap();
    assert!(body.contains("ServiceUnavailable"), "expected ServiceUnavailable XML, got: {body}");

    handle.shutdown_gracefully(Duration::from_secs(2)).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn f71_sse_full_object_multipart_checksum_and_compressed_copy_stream_within_budget() {
    let dir = temp_dir("f71_stream");
    let iam_p = dir.join("iam.toml");
    write_secret_0600(
        &iam_p,
        br#"[[buckets]]
name = "bkt-zstd"
compression = "zstd"

[[buckets]]
name = "bkt-zstd2"
compression = "zstd"
"#,
    );
    let iam = ReloadingIam::open(&iam_p).unwrap();

    let mut state_inner = S3ServiceState::with_data_dir(&dir);
    state_inner.sse_master_key = Some(Arc::new(
        SseMasterKey::parse(b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
            .unwrap(),
    ));
    *state_inner.iam.write() = Some(iam);
    // 3 MiB BodyBudget (< 5 MiB compressible copy payload and < 2 x 5 MiB SSE multipart object!)
    state_inner.body_budget = Arc::new(BodyBudget::new(3 * 1024 * 1024));
    let state = Arc::new(state_inner);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    for b in ["bkt-zstd", "bkt-zstd2", "bkt-raw", "bkt-sse"] {
        assert_eq!(c.put(format!("{}/{}", url, b)).send().await.unwrap().status(), StatusCode::OK);
    }

    // --- Part A: Streaming compressed CopyObject (5 MiB compressible payload under 3 MiB BodyBudget) ---
    let mut big_text = Vec::with_capacity(5 * 1024 * 1024);
    let line = b"AwanFS streaming compressed copy verification line 0123456789abcdef\n";
    while big_text.len() < 5 * 1024 * 1024 {
        let take = line.len().min(5 * 1024 * 1024 - big_text.len());
        big_text.extend_from_slice(&line[..take]);
    }

    // Put 5 MiB uncompressed source (> STREAM_PUT_MIN = 4 MiB) into bkt-raw.
    let put_raw = c
        .put(format!("{}/bkt-raw/src.txt", url))
        .body(big_text.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_raw.status(), StatusCode::OK);
    let src_etag = put_raw.headers().get("etag").unwrap().to_str().unwrap().to_string();

    // 1. Uncompressed -> Compressed streaming copy (must set FLAG_COMPRESSED on destination!).
    state.body_budget.reset_peak();
    let cp_rz = c
        .put(format!("{}/bkt-zstd/dst-z.txt", url))
        .header("x-amz-copy-source", "/bkt-raw/src.txt")
        .send()
        .await
        .unwrap();
    assert_eq!(cp_rz.status(), StatusCode::OK);
    assert!(
        state.body_budget.total_acquired() > 0 && state.body_budget.peak_in_use() <= 3 * 1024 * 1024,
        "Uncompressed->Compressed copy must acquire bounded BodyBudget (total={}, peak={})",
        state.body_budget.total_acquired(),
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0);
    let zstd_bid = state.engine.read().lookup_bucket("bkt-zstd").unwrap();
    let zstd_flags = s3_server::meta_index::unpack_flags(
        state.engine.read().get_object(zstd_bid, b"dst-z.txt").unwrap().bucket_flags,
    );
    assert_ne!(
        zstd_flags & s3_server::meta_index::FLAG_COMPRESSED,
        0,
        "Uncompressed->Compressed streaming copy must store destination with FLAG_COMPRESSED"
    );
    let get_rz = c.get(format!("{}/bkt-zstd/dst-z.txt", url)).send().await.unwrap();
    assert_eq!(get_rz.status(), StatusCode::OK);
    assert_eq!(get_rz.headers().get("etag").unwrap().to_str().unwrap(), src_etag);
    assert_eq!(get_rz.bytes().await.unwrap().as_ref(), big_text.as_slice());

    // 2. Compressed -> Compressed streaming copy (raw verified AWZ1 copy without full buffering).
    state.body_budget.reset_peak();
    let cp_zz = c
        .put(format!("{}/bkt-zstd2/dst-z2.txt", url))
        .header("x-amz-copy-source", "/bkt-zstd/dst-z.txt")
        .send()
        .await
        .unwrap();
    assert_eq!(cp_zz.status(), StatusCode::OK);
    assert!(
        state.body_budget.total_acquired() > 0 && state.body_budget.peak_in_use() <= 3 * 1024 * 1024,
        "Compressed->Compressed copy must acquire bounded BodyBudget (total={}, peak={})",
        state.body_budget.total_acquired(),
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0);
    let zstd2_bid = state.engine.read().lookup_bucket("bkt-zstd2").unwrap();
    let zstd2_flags = s3_server::meta_index::unpack_flags(
        state.engine.read().get_object(zstd2_bid, b"dst-z2.txt").unwrap().bucket_flags,
    );
    assert_ne!(
        zstd2_flags & s3_server::meta_index::FLAG_COMPRESSED,
        0,
        "Compressed->Compressed streaming copy must preserve FLAG_COMPRESSED"
    );
    let get_zz = c.get(format!("{}/bkt-zstd2/dst-z2.txt", url)).send().await.unwrap();
    assert_eq!(get_zz.status(), StatusCode::OK);
    assert_eq!(get_zz.headers().get("etag").unwrap().to_str().unwrap(), src_etag);
    assert_eq!(get_zz.bytes().await.unwrap().as_ref(), big_text.as_slice());

    // 3. Compressed -> Uncompressed streaming copy (streaming 64 KiB AWZ1 block decode).
    state.body_budget.reset_peak();
    let cp_zr = c
        .put(format!("{}/bkt-raw/dst-raw.txt", url))
        .header("x-amz-copy-source", "/bkt-zstd/dst-z.txt")
        .send()
        .await
        .unwrap();
    assert_eq!(cp_zr.status(), StatusCode::OK);
    assert!(
        state.body_budget.total_acquired() > 0 && state.body_budget.peak_in_use() <= 3 * 1024 * 1024,
        "Compressed->Uncompressed copy must acquire bounded BodyBudget (total={}, peak={})",
        state.body_budget.total_acquired(),
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0);
    let raw_bid = state.engine.read().lookup_bucket("bkt-raw").unwrap();
    let raw_flags = s3_server::meta_index::unpack_flags(
        state.engine.read().get_object(raw_bid, b"dst-raw.txt").unwrap().bucket_flags,
    );
    assert_eq!(
        raw_flags & s3_server::meta_index::FLAG_COMPRESSED,
        0,
        "Compressed->Uncompressed streaming copy must clear FLAG_COMPRESSED"
    );
    let get_zr = c.get(format!("{}/bkt-raw/dst-raw.txt", url)).send().await.unwrap();
    assert_eq!(get_zr.status(), StatusCode::OK);
    assert_eq!(get_zr.bytes().await.unwrap().as_ref(), big_text.as_slice());

    // --- Part B: Streaming SSE-S3 FULL_OBJECT multipart checksum ---
    let create = c
        .post(format!("{}/bkt-sse/mp-full.bin?uploads", url))
        .header("x-amz-server-side-encryption", "AES256")
        .header("x-amz-checksum-algorithm", "CRC32C")
        .header("x-amz-checksum-type", "FULL_OBJECT")
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let create_xml = create.text().await.unwrap();
    let uid = create_xml
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();

    let p1 = vec![b'A'; 5 * 1024 * 1024];
    let p2 = vec![b'B'; 1024 * 1024];
    let mut full_hasher = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Crc32c);
    full_hasher.update(&p1);
    full_hasher.update(&p2);
    let want_full_crc32c = full_hasher.finish_base64();

    let up1 = c
        .put(format!("{}/bkt-sse/mp-full.bin?partNumber=1&uploadId={}", url, uid))
        .body(p1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(up1.status(), StatusCode::OK);
    let et1 = up1.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let ck1 = up1.headers().get("x-amz-checksum-crc32c").unwrap().to_str().unwrap().to_string();

    let up2 = c
        .put(format!("{}/bkt-sse/mp-full.bin?partNumber=2&uploadId={}", url, uid))
        .body(p2.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(up2.status(), StatusCode::OK);
    let et2 = up2.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let ck2 = up2.headers().get("x-amz-checksum-crc32c").unwrap().to_str().unwrap().to_string();

    let complete_xml = format!(
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>{et1}</ETag><ChecksumCRC32C>{ck1}</ChecksumCRC32C></Part>\
         <Part><PartNumber>2</PartNumber><ETag>{et2}</ETag><ChecksumCRC32C>{ck2}</ChecksumCRC32C></Part>\
         </CompleteMultipartUpload>"
    );

    // Negative control: mismatched full-object checksum -> 400 BadDigest.
    let bad_complete = c
        .post(format!("{}/bkt-sse/mp-full.bin?uploadId={}", url, uid))
        .header("x-amz-checksum-type", "FULL_OBJECT")
        .header("x-amz-checksum-crc32c", "AAAAAA==")
        .body(complete_xml.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_complete.status(), StatusCode::BAD_REQUEST);
    let bad_body = bad_complete.text().await.unwrap();
    assert!(bad_body.contains("BadDigest"), "expected BadDigest, got: {bad_body}");

    // Positive control + F-02 regression: send CompleteMultipartUpload with Transfer-Encoding: chunked
    // (no Content-Length -> read_body_admitted initially charges up to 100% of the 3 MiB BodyBudget).
    // Releasing `_body_guard` right after XML parsing prevents self-deadlock during FULL_OBJECT hashing!
    state.body_budget.reset_peak();
    let chunked_resp = tokio::time::timeout(Duration::from_secs(10), async {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let mut sock = tokio::net::TcpStream::connect(handle.local_addr).await.unwrap();
        let req_head = format!(
            "POST /bkt-sse/mp-full.bin?uploadId={uid} HTTP/1.1\r\n\
             Host: localhost\r\n\
             Transfer-Encoding: chunked\r\n\
             x-amz-checksum-type: FULL_OBJECT\r\n\
             x-amz-checksum-crc32c: {want_full_crc32c}\r\n\
             Connection: close\r\n\r\n\
             {:x}\r\n{complete_xml}\r\n0\r\n\r\n",
            complete_xml.len()
        );
        sock.write_all(req_head.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        sock.read_to_end(&mut raw).await.unwrap();
        String::from_utf8_lossy(&raw).into_owned()
    })
    .await
    .expect("F-02: chunked CompleteMultipartUpload deadlocked on nested BodyBudget acquisition");
    assert!(
        chunked_resp.starts_with("HTTP/1.1 200 OK"),
        "expected 200 OK on chunked CompleteMultipartUpload, got: {chunked_resp}"
    );
    assert!(
        chunked_resp.contains(&format!("<ChecksumCRC32C>{want_full_crc32c}</ChecksumCRC32C>")),
        "expected full-object ChecksumCRC32C in complete XML, got: {chunked_resp}"
    );
    assert!(
        state.body_budget.total_acquired() > 0 && state.body_budget.peak_in_use() <= 3 * 1024 * 1024,
        "SSE FULL_OBJECT multipart checksum must stream within BodyBudget (total={}, peak={})",
        state.body_budget.total_acquired(),
        state.body_budget.peak_in_use()
    );
    assert_eq!(state.body_budget.in_use(), 0);

    // --- Part C (F-06): Tampered 0-byte encrypted multipart part GCM tag MUST fail CompleteMultipartUpload ---
    let create_zero = c
        .post(format!("{}/bkt-sse/mp-zero-tamper.bin?uploads", url))
        .header("x-amz-server-side-encryption", "AES256")
        .header("x-amz-checksum-algorithm", "CRC32C")
        .header("x-amz-checksum-type", "FULL_OBJECT")
        .send()
        .await
        .unwrap();
    assert_eq!(create_zero.status(), StatusCode::OK);
    let cz_xml = create_zero.text().await.unwrap();
    let uid_zero = cz_xml
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();
    let up_zero = c
        .put(format!("{}/bkt-sse/mp-zero-tamper.bin?partNumber=1&uploadId={}", url, uid_zero))
        .header("content-length", "0")
        .body(Vec::new())
        .send()
        .await
        .unwrap();
    assert_eq!(up_zero.status(), StatusCode::OK);
    let et_zero = up_zero.headers().get("etag").unwrap().to_str().unwrap().to_string();
    let ck_zero = up_zero.headers().get("x-amz-checksum-crc32c").unwrap().to_str().unwrap().to_string();
    // Flip a byte inside the 16-byte AES-256-GCM tag (bytes 16..32) of the staged 0-byte part file.
    let mut flipped = false;
    let mut stack = vec![state.multipart.staging_dir.clone()];
    while let Some(cur) = stack.pop() {
        for entry in std::fs::read_dir(&cur).unwrap().flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.to_string_lossy().contains(&uid_zero) {
                let mut raw = std::fs::read(&p).unwrap();
                assert_eq!(raw.len(), 36, "0-byte AWE2 part must be 20B header + 16B GCM tag");
                raw[24] ^= 0xFF;
                std::fs::write(&p, &raw).unwrap();
                flipped = true;
            }
        }
    }
    assert!(flipped, "expected staged 0-byte encrypted part file for upload {}", uid_zero);
    let zero_complete_xml = format!(
        "<CompleteMultipartUpload>\
         <Part><PartNumber>1</PartNumber><ETag>{et_zero}</ETag><ChecksumCRC32C>{ck_zero}</ChecksumCRC32C></Part>\
         </CompleteMultipartUpload>"
    );
    let tamper_resp = c
        .post(format!("{}/bkt-sse/mp-zero-tamper.bin?uploadId={}", url, uid_zero))
        .header("x-amz-checksum-type", "FULL_OBJECT")
        .body(zero_complete_xml)
        .send()
        .await
        .unwrap();
    assert_eq!(
        tamper_resp.status(),
        StatusCode::INTERNAL_SERVER_ERROR,
        "F-06: tampered 0-byte encrypted part GCM tag must fail CompleteMultipartUpload with 500"
    );

    handle.shutdown_gracefully(Duration::from_secs(2)).await;
    let _ = std::fs::remove_dir_all(&dir);
}

// ---------------------------------------------------------------------------
// F65 & F66: Container digest pins, workflow least-privilege & GPG verification,
//            systemd static user, Helm secret/token/mode hardening, Compose limits
// ---------------------------------------------------------------------------

#[test]
fn f65_f66_container_ci_systemd_helm_compose_hardening() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();

    // 1. Dockerfile pins every FROM image to a 64-hex-char @sha256 digest.
    let dockerfile = std::fs::read_to_string(root.join("Dockerfile")).unwrap();
    let from_lines: Vec<&str> = dockerfile
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with("FROM "))
        .collect();
    assert!(from_lines.len() >= 2, "expected multi-stage Dockerfile");
    for line in from_lines {
        let img = line.split_whitespace().nth(1).unwrap_or("");
        let digest = img
            .split_once("@sha256:")
            .map(|(_, d)| d)
            .unwrap_or_else(|| panic!("Dockerfile FROM must be pinned by @sha256: {}", line));
        assert!(
            digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid sha256 digest in Dockerfile FROM: {}",
            line
        );
    }

    // 2. release.yml pins rust:1-bookworm@sha256 and restricts top-level permissions to read.
    let release_yml = std::fs::read_to_string(root.join(".github/workflows/release.yml")).unwrap();
    assert!(
        release_yml.contains("rust:1-bookworm@sha256:"),
        "release.yml must pin rust:1-bookworm by @sha256 digest"
    );
    assert!(
        !release_yml.contains("rust:1-bookworm "),
        "release.yml must not reference unpinned rust:1-bookworm"
    );
    let rel_top = release_yml.split("\njobs:").next().unwrap();
    assert!(
        !rel_top.contains("contents: write"),
        "release.yml top-level permissions must not grant contents: write"
    );

    // 3. docker.yml scopes packages: write away from top-level/image and PGP-verifies AWS CLI.
    let docker_yml = std::fs::read_to_string(root.join(".github/workflows/docker.yml")).unwrap();
    let docker_top = docker_yml.split("\njobs:").next().unwrap();
    assert!(
        !docker_top.contains("packages: write"),
        "docker.yml top-level permissions must not grant packages: write"
    );
    assert!(
        docker_yml.contains("FB5DB77FD5C118B80511ADA8A6310ACC4672475C")
            && docker_yml.contains("VALIDSIG")
            && docker_yml.contains("awscli-exe-linux-${arch}.zip.sig"),
        "docker.yml must verify downloaded AWS CLI zip against pinned PGP fingerprint"
    );

    // 4. systemd unit uses static User=awanfs / Group=awanfs instead of DynamicUser=yes.
    let unit = std::fs::read_to_string(root.join("deploy/systemd/awanfs.service")).unwrap();
    assert!(!unit.contains("DynamicUser=yes"), "awanfs.service must not use DynamicUser=yes");
    assert!(unit.contains("User=awanfs") && unit.contains("Group=awanfs"));

    // 5. Helm StatefulSet disables SA token automount & sets TLS secret defaultMode: 288 (0440);
    //    Helm Secret fails closed via `required` instead of `default ""`.
    let sts = std::fs::read_to_string(root.join("deploy/helm/awanfs/templates/statefulset.yaml")).unwrap();
    assert!(sts.contains("automountServiceAccountToken: false"));
    assert!(sts.contains("defaultMode: 288"));
    let helm_yml = std::fs::read_to_string(root.join(".github/workflows/helm.yml")).unwrap();
    assert!(
        helm_yml.contains("kubectl create secret tls awanfs-tls") && helm_yml.contains("tls.enabled=true"),
        "helm.yml must test tls.enabled=true live in kind"
    );
    let secret = std::fs::read_to_string(root.join("deploy/helm/awanfs/templates/secret.yaml")).unwrap();
    assert!(secret.contains("required "));
    assert!(!secret.contains("default \"\""));

    // 6. Compose binds ports to 127.0.0.1 and enforces read_only + pids_limit on all 3 services.
    let compose = std::fs::read_to_string(root.join("deploy/compose/docker-compose.yml")).unwrap();
    assert_eq!(compose.matches("read_only: true").count(), 3);
    assert_eq!(compose.matches("pids_limit: 256").count(), 3);
    assert!(compose.contains("127.0.0.1:${AWANFS_PORT:-9000}:9000"));
    assert!(compose.contains("127.0.0.1:${PROMETHEUS_PORT:-9090}:9090"));
    assert!(compose.contains("127.0.0.1:${GRAFANA_PORT:-3000}:3000"));
}
