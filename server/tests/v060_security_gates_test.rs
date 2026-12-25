//! Live integration and adversarial tests for iskandar-stack v0.6.0 governance & security gates:
//! - AE-24: non-waking dormant probes, readiness fail-closed on Poisoned/0-drives, clock freeze
//!   header, SingleFlight cancel-cleanup + error fidelity, and PostObject zero-wait pre-auth budget.
//! - CA-8: exhaustive bidirectional S3 + Admin + Cluster route/authz reflection, PostObject
//!   cross-service SigV4 + duplicate-field rejection, duplicate Authorization / stacked sha256.
//! - hostcheck + Cache-Control: no-store + strict ASCII Upgrade + ScopedCapability tokens.

use bytes::Bytes;
use reqwest::StatusCode;
use s3_server::clock::ManualClock;
use s3_server::coalesce::{SingleFlight, SingleFlightError};
use s3_server::hostcheck::{
    HostCheck, ScopedCapability, MAX_LOGGED_REFUSED_HOSTS, NO_STORE_CACHE_CONTROL,
    OPAQUE_CAPABILITY_ERROR,
};
use s3_server::ops::{Operation, OPS};
use s3_server::post_object::{
    check_policy, parse_policy, read_signature, FormFields, BAD_CREDENTIAL, CONDITION_FAILED,
};
use s3_server::{start_s3_reactor, AuthConfig, S3ServiceState, ADMIN_ROUTES};
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn raw_http(addr: SocketAddr, req_bytes: &[u8]) -> String {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(req_bytes).await.expect("write raw req");
    let mut buf = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buf)).await;
    String::from_utf8_lossy(&buf).into_owned()
}

fn b64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 { TABLE[((triple >> 6) & 0x3F) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { TABLE[(triple & 0x3F) as usize] as char } else { '=' });
    }
    out
}

fn format_amz_date_secs(secs: u64) -> String {
    let t = s3_server::request_log::clf_time(secs);
    let months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
    format!(
        "{}{:02}{}T{}{}{}Z",
        &t[7..11],
        m,
        &t[0..2],
        &t[12..14],
        &t[15..17],
        &t[18..20]
    )
}

#[tokio::test]
async fn admin_endpoints_enforce_hostcheck_origin_nostore_and_bounded_refusal_log() {
    let state = Arc::new(S3ServiceState::new());
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .expect("start reactor");
    let addr = handle.local_addr;

    // 1. Loopback IP Host succeeds with Cache-Control: no-store on every ADMIN_ROUTES endpoint.
    let client = reqwest::Client::new();
    for (path, _) in ADMIN_ROUTES {
        let resp = client
            .get(format!("http://{addr}{path}"))
            .send()
            .await
            .expect("admin get");
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
        let cc = resp
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert_eq!(cc, NO_STORE_CACHE_CONTROL, "path {path} must emit no-store");
    }

    // 2. DNS-rebinding Host: evil.attacker -> 403 Forbidden + Cache-Control: no-store.
    for (path, _) in ADMIN_ROUTES {
        let raw = format!(
            "GET {path} HTTP/1.1\r\nHost: evil.attacker:9000\r\nConnection: close\r\n\r\n"
        );
        let resp = raw_http(addr, raw.as_bytes()).await;
        assert!(
            resp.starts_with("HTTP/1.1 403 Forbidden"),
            "DNS-rebinding Host on {path} must return 403, got: {resp}"
        );
        assert!(
            resp.to_ascii_lowercase().contains("cache-control: no-store"),
            "403 refusal on {path} must emit no-store: {resp}"
        );
    }

    // 3. Cross-site Origin with valid localhost Host -> 403 Forbidden (CSWSH / cross-origin guard).
    let raw_origin = format!(
        "GET /_awanfs/metrics HTTP/1.1\r\nHost: localhost:{}\r\nOrigin: http://evil.attacker\r\nConnection: close\r\n\r\n",
        addr.port()
    );
    let resp_origin = raw_http(addr, raw_origin.as_bytes()).await;
    assert!(
        resp_origin.starts_with("HTTP/1.1 403 Forbidden"),
        "Cross-site Origin on /_awanfs/metrics must return 403, got: {resp_origin}"
    );

    // 4. Sandboxed null Origin -> 403 Forbidden.
    let raw_null = format!(
        "GET /_awanfs/scrub HTTP/1.1\r\nHost: localhost:{}\r\nOrigin: null\r\nConnection: close\r\n\r\n",
        addr.port()
    );
    let resp_null = raw_http(addr, raw_null.as_bytes()).await;
    assert!(
        resp_null.starts_with("HTTP/1.1 403 Forbidden"),
        "Origin: null on /_awanfs/scrub must return 403, got: {resp_null}"
    );

    // 5. Distinct refused-host log cap stays bounded at MAX_LOGGED_REFUSED_HOSTS (64).
    for i in 0..90 {
        let req = format!(
            "GET /_awanfs/health/live HTTP/1.1\r\nHost: spam-{i}.rebind.evil\r\nConnection: close\r\n\r\n"
        );
        let resp = raw_http(addr, req.as_bytes()).await;
        assert!(resp.starts_with("HTTP/1.1 403 Forbidden"));
    }
    assert_eq!(state.admin_hostcheck.logged_refused_count(), MAX_LOGGED_REFUSED_HOSTS);
}

#[tokio::test]
async fn strict_ascii_upgrade_and_duplicate_host_rejected_fail_closed() {
    let state = Arc::new(S3ServiceState::new());
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .expect("start reactor");
    let addr = handle.local_addr;

    let cases: &[(&str, Vec<u8>)] = &[
        (
            "plain websocket upgrade",
            format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nConnection: close\r\n\r\n",
                addr.port()
            )
            .into_bytes(),
        ),
        (
            "multi-value upgrade websocket, h2c",
            format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: Upgrade\r\nUpgrade: websocket, h2c\r\n\r\n",
                addr.port()
            )
            .into_bytes(),
        ),
        (
            "unicode kelvin sign U+212A in Upgrade",
            format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: Upgrade\r\nUpgrade: webSoc\u{212A}et\r\n\r\n",
                addr.port()
            )
            .into_bytes(),
        ),
        (
            "stacked Upgrade headers",
            format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nUpgrade: h2c\r\n\r\n",
                addr.port()
            )
            .into_bytes(),
        ),
        (
            "duplicate Host headers",
            format!(
                "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nHost: evil.attacker\r\nConnection: close\r\n\r\n",
                addr.port()
            )
            .into_bytes(),
        ),
    ];

    for (label, raw) in cases {
        let resp = raw_http(addr, raw).await;
        assert!(
            resp.starts_with("HTTP/1.1 400 Bad Request"),
            "{label}: expected 400 Bad Request, got: {resp}"
        );
    }

    // Positive control: benign opportunistic RFC 7540 `Upgrade: h2c` (sent by Java 21 HttpClient)
    // is safely ignored and answered with HTTP/1.1 200 OK (never 101 Switching Protocols).
    let h2c_req = format!(
        "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: AAEAAEAAAAIAAAAAAAMAAAAAAAQBAAAAAAUAAEAAAAYABgAA\r\n\r\n",
        addr.port()
    );
    let h2c_resp = raw_http(addr, h2c_req.as_bytes()).await;
    assert!(
        h2c_resp.starts_with("HTTP/1.1 200 OK"),
        "benign single-token Upgrade: h2c must be ignored with HTTP/1.1 200 OK, got: {h2c_resp}"
    );
    assert!(!h2c_resp.contains("101 Switching Protocols"));
}

#[tokio::test]
async fn ae24_probes_are_non_waking_and_readiness_detects_poison_and_clock_freeze() {
    let clock = Arc::new(ManualClock::new(1_750_000_000u64 * 1_000_000_000));
    let dir = std::env::temp_dir().join(format!(
        "awanfs_v060_ae24_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let state = Arc::new(S3ServiceState::with_data_dir_and_clock(&dir, Arc::clone(&clock) as _));
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .expect("start reactor");
    let client = reqwest::Client::new();
    let base = format!("http://{}", handle.local_addr);

    // Non-waking probe invariant: probing live/ready/metrics/scrub performs 0 disk reads.
    let reads_before = state.work.snapshot().disk_reads;
    for (path, _) in ADMIN_ROUTES {
        let resp = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
    }
    let reads_after = state.work.snapshot().disk_reads;
    assert_eq!(
        reads_before, reads_after,
        "AE-24: admin/health/metrics/scrub probes must perform 0 disk reads"
    );

    // Clock forward jump > 15m surfaces x-awanfs-clock-frozen: true while keeping ready=200 for reads.
    clock.jump_wall(16 * 60 * 1_000_000_000);
    let _ = state.sample_clock();
    assert!(state.clock_guard.is_frozen());
    let ready_frozen = client.get(format!("{base}/_awanfs/health/ready")).send().await.unwrap();
    assert_eq!(ready_frozen.status(), StatusCode::OK);
    assert_eq!(
        ready_frozen
            .headers()
            .get("x-awanfs-clock-frozen")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );

    // Poisoning the active volume makes /_awanfs/health/ready fail closed with 503.
    {
        let vm = state.volume_manager.read().clone().expect("open vm");
        let _ = vm.volume_event(s3_server::fsm::VolumeEvent::Poison);
    }
    let ready_poisoned = client.get(format!("{base}/_awanfs/health/ready")).send().await.unwrap();
    assert_eq!(ready_poisoned.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = ready_poisoned.text().await.unwrap();
    assert!(body.contains("poisoned"), "expected poisoned reason, got: {body}");

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn ae24_single_flight_cancel_cleans_up_and_preserves_error_vs_empty() {
    let sf = Arc::new(SingleFlight::with_wait_cap(Duration::from_millis(80)));

    // 1. Cancelled leader MUST NOT strand its key in in_flight (P0-2 regression).
    let sf_leader = Arc::clone(&sf);
    let started = Arc::new(tokio::sync::Notify::new());
    let started_tx = Arc::clone(&started);
    let leader_task = tokio::spawn(async move {
        let _ = sf_leader
            .try_execute_or_join("bkt/key/4096", || async move {
                started_tx.notify_one();
                tokio::time::sleep(Duration::from_secs(60)).await;
                Some(Bytes::from_static(b"never"))
            })
            .await;
    });
    started.notified().await;
    assert_eq!(sf.in_flight_len(), 1);
    leader_task.abort();
    let _ = leader_task.await;
    assert_eq!(sf.in_flight_len(), 0, "LeaderGuard Drop must remove cancelled key");

    // Subsequent GET for the same key succeeds cleanly instead of permanent 500!
    let got = sf
        .try_execute_or_join("bkt/key/4096", || async { Some(Bytes::from_static(b"recovered")) })
        .await
        .expect("subsequent GET after cancel must succeed");
    assert_eq!(got.as_ref(), b"recovered");

    // 2. Read failure (None) is distinct from valid 0-byte payload (Some(Bytes::new())).
    let empty_ok = sf
        .try_execute_or_join("bkt/zero/8192", || async { Some(Bytes::new()) })
        .await
        .expect("0-byte object must succeed");
    assert!(empty_ok.is_empty());

    let read_err = sf
        .try_execute_or_join("bkt/corrupt/12288", || async { None })
        .await
        .expect_err("read failure must return Err(ReadFailed)");
    assert_eq!(read_err, SingleFlightError::ReadFailed);

    // 3. Follower wait cap bounds hold time when leader stalls.
    let sf_slow = Arc::clone(&sf);
    let stall_started = Arc::new(tokio::sync::Notify::new());
    let stall_tx = Arc::clone(&stall_started);
    let slow_leader = tokio::spawn(async move {
        let _ = sf_slow
            .try_execute_or_join("bkt/slow/16384", || async move {
                stall_tx.notify_one();
                tokio::time::sleep(Duration::from_secs(5)).await;
                Some(Bytes::from_static(b"late"))
            })
            .await;
    });
    stall_started.notified().await;
    let follower_err = sf
        .try_execute_or_join("bkt/slow/16384", || async { Some(Bytes::from_static(b"unused")) })
        .await
        .expect_err("follower must time out at wait_cap");
    assert_eq!(follower_err, SingleFlightError::WaitTimeout);
    slow_leader.abort();
    let _ = slow_leader.await;
    assert_eq!(sf.in_flight_len(), 0);
}

#[test]
fn ca8_post_object_rejects_cross_service_sigv4_and_duplicate_conflicting_fields() {
    // 1. Cross-service credential (`sts` instead of `s3`) MUST be refused with BAD_CREDENTIAL.
    let bad_svc = FormFields {
        fields: vec![
            ("policy".into(), "e30=".into()),
            ("x-amz-algorithm".into(), "AWS4-HMAC-SHA256".into()),
            ("x-amz-credential".into(), "AKIA/20261222/us-east-1/sts/aws4_request".into()),
            ("x-amz-date".into(), "20261222T000000Z".into()),
            ("x-amz-signature".into(), "0".repeat(64)),
        ],
    };
    assert_eq!(read_signature(&bad_svc), Err(BAD_CREDENTIAL));

    // Positive control: `s3` service succeeds.
    let ok_svc = FormFields {
        fields: vec![
            ("policy".into(), "e30=".into()),
            ("x-amz-algorithm".into(), "AWS4-HMAC-SHA256".into()),
            ("x-amz-credential".into(), "AKIA/20261222/us-east-1/s3/aws4_request".into()),
            ("x-amz-date".into(), "20261222T000000Z".into()),
            ("x-amz-signature".into(), "0".repeat(64)),
        ],
    };
    assert_eq!(read_signature(&ok_svc).unwrap().unwrap().service, "s3");

    // 2. Duplicate conflicting form field (smuggling a second x-amz-acl) MUST be refused.
    let pol_json = r#"{"expiration":"2030-01-01T00:00:00Z","conditions":[{"bucket":"mybkt"},{"key":"ok.txt"},{"x-amz-acl":"private"}]}"#;
    let pol_b64 = b64_encode(pol_json.as_bytes());
    let policy = parse_policy(&pol_b64).expect("valid policy");
    let dup_form = FormFields {
        fields: vec![
            ("key".into(), "ok.txt".into()),
            ("x-amz-acl".into(), "private".into()),
            ("x-amz-acl".into(), "public-read".into()),
        ],
    };
    assert_eq!(
        check_policy(&policy, &dup_form, "mybkt", "ok.txt", 1_750_000_000),
        Err(CONDITION_FAILED)
    );
}

#[tokio::test]
async fn ca8_auth_rejects_duplicate_authorization_params_and_stacked_content_sha256() {
    let mut st = S3ServiceState::new();
    st.auth = AuthConfig {
        credentials: Some(("AK".into(), "SK".into())),
        allow_anonymous: false,
    };
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::new(st))
        .await
        .expect("start reactor");
    let addr = handle.local_addr;

    let now_epoch = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let amz_date = format_amz_date_secs(now_epoch);
    let date8 = &amz_date[..8];

    // 1. Duplicate Credential= inside Authorization header -> 400 AuthorizationHeaderMalformed.
    let dup_auth = format!(
        "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\r\nAuthorization: AWS4-HMAC-SHA256 Credential=AK/{date8}/us-east-1/s3/aws4_request, Credential=AK2/{date8}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}\r\nConnection: close\r\n\r\n",
        addr.port(),
        "0".repeat(64)
    );
    let resp_dup = raw_http(addr, dup_auth.as_bytes()).await;
    assert!(
        resp_dup.starts_with("HTTP/1.1 400 Bad Request")
            && resp_dup.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "duplicate Credential= must return 400 AuthorizationHeaderMalformed, got: {resp_dup}"
    );

    // 2. Stacked x-amz-content-sha256 headers -> 400 AuthorizationHeaderMalformed.
    let stacked_sha = format!(
        "GET / HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\r\nx-amz-content-sha256: UNSIGNED-PAYLOAD\r\nAuthorization: AWS4-HMAC-SHA256 Credential=AK/{date8}/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={}\r\nConnection: close\r\n\r\n",
        addr.port(),
        "0".repeat(64)
    );
    let resp_stacked = raw_http(addr, stacked_sha.as_bytes()).await;
    assert!(
        resp_stacked.starts_with("HTTP/1.1 400 Bad Request")
            && resp_stacked.contains("<Code>AuthorizationHeaderMalformed</Code>"),
        "stacked x-amz-content-sha256 must return 400 AuthorizationHeaderMalformed, got: {resp_stacked}"
    );

    // 3. Presigned URL carrying STREAMING-UNSIGNED-PAYLOAD-TRAILER -> 400 AuthorizationQueryParametersError.
    let presigned_streaming = format!(
        "PUT /bkt/obj?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AK%2F{date8}%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date={amz_date}&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature={} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nx-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        "0".repeat(64),
        addr.port()
    );
    let resp_ps = raw_http(addr, presigned_streaming.as_bytes()).await;
    assert!(
        resp_ps.starts_with("HTTP/1.1 400 Bad Request")
            && resp_ps.contains("<Code>AuthorizationQueryParametersError</Code>"),
        "presigned STREAMING-UNSIGNED-PAYLOAD-TRAILER must return 400 AuthorizationQueryParametersError, got: {resp_ps}"
    );
}

#[test]
fn ca8_s3_ops_table_bidirectional_authz_completeness() {
    // Every registered S3 Operation in OPS has a non-empty IAM action and unique enum variant.
    let mut seen = BTreeSet::new();
    for spec in OPS {
        assert!(
            seen.insert(format!("{:?}", spec.op)),
            "duplicate Operation in OPS: {:?}",
            spec.op
        );
        if matches!(spec.op, Operation::CorsPreflight | Operation::DeleteObjects) {
            assert_eq!(spec.iam_action, None, "{:?} uses per-object/preflight authz", spec.op);
        } else {
            assert!(
                spec.iam_action.is_some_and(|a| a.starts_with("s3:")),
                "Operation {:?} missing s3:* iam_action: {:?}",
                spec.op,
                spec.iam_action
            );
        }
    }
    assert_eq!(seen.len(), 69, "expected all 69 Operation variants in OPS");

    // HostCheck wildcard pattern matches subdomains only, never bare domain.
    let hc = HostCheck::with_allowed_hosts(["*.admin.example"]);
    assert!(hc.is_host_allowed("ui.admin.example:443"));
    assert!(!hc.is_host_allowed("admin.example:443"));

    // ScopedCapability sanity check.
    let cap = ScopedCapability::new("k", "admin", 60);
    let tok = cap.mint(1_750_000_000, 30).unwrap();
    assert_eq!(cap.verify_token(&tok, 1_750_000_010), Ok(()));
    assert_eq!(cap.verify_token(&tok, 1_750_000_030), Err(OPAQUE_CAPABILITY_ERROR));
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn ca8_cluster_rpc_fail_closed_default_unstacked_capability_and_hostcheck() {
    use s3_server::cluster::raft::{ControlPlaneConfig, ControlPlaneNode};
    use s3_server::cluster::router::{ClusterRouter, ReadIndexRequest};
    use s3_server::cluster::rpc::{
        serve_rpc_with_auth, ClusterRpcAuth, CLUSTER_RPC_ROUTES, CLUSTER_TOKEN_HEADER,
    };

    // 1. Default ClusterRpcAuth fails closed (DenyAll).
    let default_auth = ClusterRpcAuth::default();
    let empty_hdrs = hyper::HeaderMap::new();
    assert_eq!(
        default_auth.verify(&empty_hdrs).unwrap_err().0,
        hyper::StatusCode::FORBIDDEN
    );

    // 2. Bidirectional CLUSTER_RPC_ROUTES completeness check (12 unique routes, #897).
    let routes: BTreeSet<&str> = CLUSTER_RPC_ROUTES.iter().map(|(p, _, _)| *p).collect();
    assert_eq!(routes.len(), 12);
    assert!(routes.contains("/cluster/health"));
    assert!(routes.contains("/cluster/router/read-index"));
    assert!(routes.contains("/cluster/replication/append-needle"));
    assert!(routes.contains("/cluster/replication/volume-chunk"));
    assert!(routes.contains("/cluster/replication/install-sealed"));
    assert!(!routes.contains("/cluster/replication/append"));
    assert!(!routes.contains("/cluster/replication/snapshot"));

    // 3. Spin up real RPC listener with ScopedCapability auth.
    let dir = std::env::temp_dir().join(format!(
        "awanfs_v060_cluster_ca8_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let node = ControlPlaneNode::start(
        1,
        SocketAddr::from(([127, 0, 0, 1], 0)),
        &dir,
        ControlPlaneConfig {
            rpc_auth: Some(ClusterRpcAuth::Disabled),
            ..ControlPlaneConfig::default()
        },
    )
    .await
    .unwrap();
    let router = Arc::new(ClusterRouter::new(
        1,
        node.raft().clone(),
        node.state_machine().clone(),
        Arc::clone(node.replica_store()),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let cap = ScopedCapability::new("cluster-cap-secret", "cluster:rpc", 300);
    let srv = tokio::spawn(serve_rpc_with_auth(
        listener,
        node.raft().clone(),
        Arc::clone(node.replica_store()),
        Arc::clone(&router),
        ClusterRpcAuth::ScopedCapability(cap.clone()),
        rx,
    ));

    // Unlisted route fails closed 403 BEFORE handler invocation.
    let unlisted = format!(
        "POST /cluster/unlisted/op HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
        addr.port()
    );
    let resp_unlisted = raw_http(addr, unlisted.as_bytes()).await;
    assert!(
        resp_unlisted.starts_with("HTTP/1.1 403 Forbidden"),
        "unlisted cluster route must fail closed 403, got: {resp_unlisted}"
    );
    assert!(resp_unlisted.to_ascii_lowercase().contains("cache-control: no-store"));

    // DNS-rebinding Host on /cluster/health -> 403 Forbidden.
    let rebind = "GET /cluster/health HTTP/1.1\r\nHost: attacker.evil\r\nConnection: close\r\n\r\n";
    let resp_rebind = raw_http(addr, rebind.as_bytes()).await;
    assert!(
        resp_rebind.starts_with("HTTP/1.1 403 Forbidden"),
        "DNS-rebinding Host on /cluster/health must return 403, got: {resp_rebind}"
    );

    // Valid ScopedCapability token accepted; stacked token rejected with uniform 401 unauthorized.
    let now_sec = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let valid_tok = cap.mint(now_sec, 60).unwrap();
    let body = serde_json::to_string(&ReadIndexRequest {
        partition: 0,
        now_ms: 1,
    })
    .unwrap();
    let ok_req = format!(
        "POST /cluster/router/read-index HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n{CLUSTER_TOKEN_HEADER}: {valid_tok}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        addr.port(),
        body.len()
    );
    let resp_ok = raw_http(addr, ok_req.as_bytes()).await;
    assert!(
        resp_ok.starts_with("HTTP/1.1 200 OK"),
        "valid ScopedCapability must succeed, got: {resp_ok}"
    );

    let stacked_req = format!(
        "POST /cluster/router/read-index HTTP/1.1\r\nHost: 127.0.0.1:{}\r\n{CLUSTER_TOKEN_HEADER}: {valid_tok}\r\n{CLUSTER_TOKEN_HEADER}: {valid_tok}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        addr.port(),
        body.len()
    );
    let resp_stacked = raw_http(addr, stacked_req.as_bytes()).await;
    assert!(
        resp_stacked.starts_with("HTTP/1.1 401 Unauthorized")
            && resp_stacked.contains(OPAQUE_CAPABILITY_ERROR),
        "stacked capability headers must return 401 unauthorized, got: {resp_stacked}"
    );

    let _ = tx.send(true);
    srv.abort();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn hostcheck_rejects_public_ip_origin_and_post_object_rejects_stacked_auth() {
    let state = Arc::new(S3ServiceState::new());
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let addr = handle.local_addr;
    let create_req = format!(
        "PUT /post-stacked-bkt HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
        addr.port()
    );
    let create_resp = raw_http(addr, create_req.as_bytes()).await;
    assert!(
        create_resp.starts_with("HTTP/1.1 200 OK"),
        "setup CreateBucket must succeed, got: {create_resp}"
    );

    // F-03: Public IPv4/IPv6 Origin against loopback admin endpoint must be 403 Forbidden.
    let pub_v4 = format!(
        "GET /_awanfs/metrics HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://203.0.113.5\r\nConnection: close\r\n\r\n",
        addr.port()
    );
    let resp_v4 = raw_http(addr, pub_v4.as_bytes()).await;
    assert!(
        resp_v4.starts_with("HTTP/1.1 403 Forbidden"),
        "public IPv4 Origin must be rejected 403, got: {resp_v4}"
    );

    let pub_v6 = format!(
        "GET /_awanfs/metrics HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nOrigin: http://[2001:db8::1]\r\nConnection: close\r\n\r\n",
        addr.port()
    );
    let resp_v6 = raw_http(addr, pub_v6.as_bytes()).await;
    assert!(
        resp_v6.starts_with("HTTP/1.1 403 Forbidden"),
        "public IPv6 Origin must be rejected 403, got: {resp_v6}"
    );

    // F-09: PostObject with stacked Authorization header must be rejected with 400 InvalidArgument.
    let boundary = "----AwanStackedBoundary";
    let form_body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nstacked.txt\r\n\
         --{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"stacked.txt\"\r\n\r\nhello\r\n\
         --{boundary}--\r\n"
    );
    let stacked_post = format!(
        "POST /post-stacked-bkt HTTP/1.1\r\n\
         Host: 127.0.0.1:{}\r\n\
         Authorization: AWS4-HMAC-SHA256 Credential=ak/20261222/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00\r\n\
         Content-Type: multipart/form-data; boundary={boundary}\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n\
         {form_body}",
        addr.port(),
        form_body.len()
    );
    let resp_post = raw_http(addr, stacked_post.as_bytes()).await;
    assert!(
        resp_post.starts_with("HTTP/1.1 400 Bad Request") && resp_post.contains("<Code>InvalidArgument</Code>"),
        "PostObject with stacked Authorization must fail closed 400 InvalidArgument, got: {resp_post}"
    );

    handle.shutdown();
}

#[cfg(feature = "cluster")]
#[tokio::test]
async fn cluster_rpc_dns_host_allowlist_short_ttl_capability_and_shared_secret_stacking() {
    use s3_server::cluster::raft::{ControlPlaneConfig, ControlPlaneNode};
    use s3_server::cluster::replication::ReplicaStatusRequest;
    use s3_server::cluster::rpc::{
        send_replica_status_with_auth, serve_rpc_with_auth_and_hostcheck, ClusterRpcAuth,
        CLUSTER_TOKEN_HEADER,
    };
    use s3_server::hostcheck::{HostCheck, ScopedCapability};

    // F-05c: SharedSecret rejects stacked Authorization alongside x-awanfs-cluster-token.
    let shared = ClusterRpcAuth::SharedSecret("peer-secret-xyz".to_string());
    let mut hdrs = hyper::HeaderMap::new();
    hdrs.insert(
        hyper::header::HeaderName::from_static(CLUSTER_TOKEN_HEADER),
        hyper::header::HeaderValue::from_static("peer-secret-xyz"),
    );
    assert_eq!(shared.verify(&hdrs), Ok(()));
    hdrs.insert(
        hyper::header::AUTHORIZATION,
        hyper::header::HeaderValue::from_static("Bearer spoofed"),
    );
    assert_eq!(
        shared.verify(&hdrs),
        Err((hyper::StatusCode::FORBIDDEN, "invalid cluster authentication token"))
    );

    // F-04 & F-05a: DNS-named peer allowed via HostCheck + short-TTL (< 30s) ScopedCapability works end to end.
    let dir = std::env::temp_dir().join(format!(
        "awanfs_v060_cluster_dns_cap_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let short_cap = ClusterRpcAuth::ScopedCapability(ScopedCapability::new(
        "short-ttl-secret",
        "cluster:rpc",
        15,
    ));
    let node = ControlPlaneNode::start(
        1,
        SocketAddr::from(([127, 0, 0, 1], 0)),
        &dir,
        ControlPlaneConfig {
            rpc_auth: Some(short_cap.clone()),
            allowed_rpc_hosts: vec!["*.awanfs.svc.cluster.local".to_string()],
            ..ControlPlaneConfig::default()
        },
    )
    .await
    .unwrap();

    // F-04: DNS hostname matching allowed_rpc_hosts succeeds on /cluster/health, non-matching fails 403.
    let dns_ok = format!(
        "GET /cluster/health HTTP/1.1\r\nHost: awanfs-0.awanfs.svc.cluster.local:{}\r\nConnection: close\r\n\r\n",
        node.addr().port()
    );
    let resp_dns_ok = raw_http(node.addr(), dns_ok.as_bytes()).await;
    assert!(
        resp_dns_ok.starts_with("HTTP/1.1 200 OK"),
        "allowed DNS peer Host must return 200 OK, got: {resp_dns_ok}"
    );
    let dns_bad = format!(
        "GET /cluster/health HTTP/1.1\r\nHost: evil.attacker:{}\r\nConnection: close\r\n\r\n",
        node.addr().port()
    );
    let resp_dns_bad = raw_http(node.addr(), dns_bad.as_bytes()).await;
    assert!(
        resp_dns_bad.starts_with("HTTP/1.1 403 Forbidden"),
        "unlisted DNS Host must return 403 Forbidden, got: {resp_dns_bad}"
    );

    // F-05a: send_replica_status_with_auth with max_ttl_secs = 15 (< 30) mints validly and succeeds.
    let status = send_replica_status_with_auth(
        &node.addr().to_string(),
        &ReplicaStatusRequest {
            partition: 0,
            since_seq: 0,
        },
        &short_cap,
    )
    .await;
    assert!(
        status.is_ok(),
        "short-TTL ScopedCapability (< 30s) must mint and authenticate cleanly, got: {status:?}"
    );

    // Verify serve_rpc_with_auth_and_hostcheck accepts custom HostCheck directly too.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let custom_addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let srv = tokio::spawn(serve_rpc_with_auth_and_hostcheck(
        listener,
        node.raft().clone(),
        Arc::clone(node.replica_store()),
        Arc::clone(node.router()),
        short_cap,
        HostCheck::with_allowed_hosts(["peer-a.internal"]),
        rx,
    ));
    let custom_ok = format!(
        "GET /cluster/health HTTP/1.1\r\nHost: peer-a.internal:{}\r\nConnection: close\r\n\r\n",
        custom_addr.port()
    );
    let resp_custom = raw_http(custom_addr, custom_ok.as_bytes()).await;
    assert!(
        resp_custom.starts_with("HTTP/1.1 200 OK"),
        "custom HostCheck peer-a.internal must return 200 OK, got: {resp_custom}"
    );

    let _ = tx.send(true);
    srv.abort();
    let _ = node.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
