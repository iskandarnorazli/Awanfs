//! #871: Wave C3 hygiene, authz symmetry, CLI UX, error-catalog, CommitEvent,
//! tombstone_bytes accounting, inspect_data_dir_read_only, and clock injection tests.

use reqwest::StatusCode;
use s3_server::clock::{Clock, ManualClock};
use s3_server::events::CommitKind;
use s3_server::ops::{spec as op_spec, Operation};
use s3_server::request_log::{s3_access_log_line_at, RequestRecord};
use s3_server::volume::inspect_data_dir_read_only;
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_wave_c3_{}_{}_{}",
        name,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn allow_anonymous_enforces_explicit_bucket_policy_deny_and_pab() {
    let dir = temp_dir("anon_policy_pab");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&state))
        .await
        .unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    // Create bucket and upload object while anonymous with no policy/PAB.
    assert_eq!(
        client.put(format!("{base_url}/anon-sec-bkt")).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .put(format!("{base_url}/anon-sec-bkt/secret.txt"))
            .body("classified")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Attach explicit Deny for Principal "*" on secret.txt.
    let policy = r#"{
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "DenySecret",
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": "arn:aws:s3:::anon-sec-bkt/secret.txt"
        }]
    }"#;
    assert_eq!(
        client
            .put(format!("{base_url}/anon-sec-bkt?policy"))
            .body(policy)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );

    // Anonymous GET must be denied by explicit Deny even when zero credentials are configured.
    let res = client
        .get(format!("{base_url}/anon-sec-bkt/secret.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::FORBIDDEN);
    let body = res.text().await.unwrap();
    assert!(body.contains("<Code>AccessDenied</Code>"), "unexpected body: {body}");

    // Delete bucket policy, then enable RestrictPublicBuckets via PublicAccessBlock.
    assert_eq!(
        client
            .delete(format!("{base_url}/anon-sec-bkt?policy"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let pab_xml = r#"<PublicAccessBlockConfiguration><BlockPublicAcls>false</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#;
    assert_eq!(
        client
            .put(format!("{base_url}/anon-sec-bkt?publicAccessBlock"))
            .body(pab_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Anonymous GET must also be denied when RestrictPublicBuckets is enabled.
    let res_pab = client
        .get(format!("{base_url}/anon-sec-bkt/secret.txt"))
        .send()
        .await
        .unwrap();
    assert_eq!(res_pab.status(), StatusCode::FORBIDDEN);
    let body_pab = res_pab.text().await.unwrap();
    assert!(body_pab.contains("<Code>AccessDenied</Code>"), "unexpected body: {body_pab}");

    drop(handle);
    drop(state);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cli_check_config_and_init_config_help_and_unknown_flags() {
    let bin = env!("CARGO_BIN_EXE_awanfs");

    let cc_help = Command::new(bin)
        .args(["check-config", "--help"])
        .output()
        .expect("spawn awanfs check-config --help");
    assert!(
        cc_help.status.success(),
        "check-config --help must exit 0, stderr: {}",
        String::from_utf8_lossy(&cc_help.stderr)
    );
    let cc_out = String::from_utf8_lossy(&cc_help.stdout);
    assert!(cc_out.contains("check-config"), "missing help text: {cc_out}");

    let ic_help = Command::new(bin)
        .args(["init-config", "--help"])
        .output()
        .expect("spawn awanfs init-config --help");
    assert!(
        ic_help.status.success(),
        "init-config --help must exit 0, stderr: {}",
        String::from_utf8_lossy(&ic_help.stderr)
    );
    let ic_out = String::from_utf8_lossy(&ic_help.stdout);
    assert!(ic_out.contains("init-config"), "missing help text: {ic_out}");

    let ic_bad = Command::new(bin)
        .args(["init-config", "--not-a-real-flag"])
        .output()
        .expect("spawn awanfs init-config --not-a-real-flag");
    assert!(!ic_bad.status.success(), "init-config must reject unknown flags");
    let ic_err = String::from_utf8_lossy(&ic_bad.stderr);
    assert!(
        ic_err.contains("unknown") || ic_err.contains("--not-a-real-flag"),
        "expected unknown flag diagnostic, got: {ic_err}"
    );

    #[cfg(not(target_os = "linux"))]
    {
        let cc_sb = Command::new(bin)
            .args(["check-config", "--allow-anonymous", "--sandbox"])
            .output()
            .expect("spawn awanfs check-config --sandbox");
        assert!(
            !cc_sb.status.success(),
            "check-config --sandbox must fail off Linux"
        );
        let cc_sb_out = format!(
            "{}{}",
            String::from_utf8_lossy(&cc_sb.stdout),
            String::from_utf8_lossy(&cc_sb.stderr)
        );
        assert!(
            cc_sb_out.contains("sandbox") || cc_sb_out.contains("Linux"),
            "expected sandbox diagnostic, got: {cc_sb_out}"
        );
    }
}

#[test]
fn opspec_names_are_accurate() {
    assert_eq!(op_spec(Operation::GetBucketLocation).name, "GetBucketLocation");
    assert_eq!(
        op_spec(Operation::DeleteBucketLifecycle).name,
        "DeleteBucketLifecycle"
    );
    assert_eq!(
        op_spec(Operation::ListMultipartUploads).name,
        "ListMultipartUploads"
    );
    assert_eq!(op_spec(Operation::ListParts).name, "ListParts");
}

#[tokio::test]
async fn commit_events_emit_accurate_keys_for_ownership_pab_durability_and_logging_disable() {
    let dir = temp_dir("commit_events");
    let mut raw_state = S3ServiceState::with_data_dir(&dir);
    raw_state.auth = s3_server::AuthConfig {
        credentials: Some(("ROOTKEY".to_string(), "ROOTSECRET".to_string())),
        allow_anonymous: false,
    };
    let state = Arc::new(raw_state);
    let rx = state.events.subscribe("wave_c3");
    let handle = start_s3_reactor(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&state))
        .await
        .unwrap();
    let host = handle.local_addr.to_string();
    let base_url = format!("http://{host}");
    let client = reqwest::Client::new();

    let send_signed = |method: reqwest::Method, path_and_query: &str, body: Vec<u8>, extra_hdr: Option<(&str, &str)>| {
        let client = client.clone();
        let base_url = base_url.clone();
        let host = host.clone();
        let pq = path_and_query.to_string();
        let extra = extra_hdr.map(|(k, v)| (k.to_string(), v.to_string()));
        async move {
            let now_secs = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
            let (date8, amz_date) = {
                // Convert unix secs to YYYYMMDD and YYYYMMDDTHHMMSSZ
                let days = (now_secs / 86_400) as i64;
                let rem = now_secs % 86_400;
                let z = days + 719_468;
                let era = z.div_euclid(146_097);
                let doe = z - era * 146_097;
                let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
                let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
                let mp = (5 * doy + 2) / 153;
                let d = doy - (153 * mp + 2) / 5 + 1;
                let m = if mp < 10 { mp + 3 } else { mp - 9 };
                let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
                (
                    format!("{y:04}{m:02}{d:02}"),
                    format!("{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z", rem / 3600, rem / 60 % 60, rem % 60),
                )
            };
            let (path, query) = pq.split_once('?').unwrap_or((&pq, ""));
            let canonical_query = if query.is_empty() {
                String::new()
            } else if query.contains('=') {
                query.to_string()
            } else {
                format!("{query}=")
            };
            let payload_hash = s3_server::sha256_hex(&body);
            let (canonical_headers, signed_headers) = if let Some((ref k, ref v)) = extra {
                let mut pairs = vec![
                    ("host".to_string(), host.clone()),
                    ("x-amz-content-sha256".to_string(), payload_hash.clone()),
                    ("x-amz-date".to_string(), amz_date.clone()),
                    (k.to_ascii_lowercase(), v.to_string()),
                ];
                pairs.sort_by(|a, b| a.0.cmp(&b.0));
                let ch = pairs.iter().map(|(hk, hv)| format!("{hk}:{hv}\n")).collect::<String>();
                let sh = pairs.iter().map(|(hk, _)| hk.as_str()).collect::<Vec<_>>().join(";");
                (ch, sh)
            } else {
                (
                    format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n"),
                    "host;x-amz-content-sha256;x-amz-date".to_string(),
                )
            };
            let canonical_req = format!(
                "{}\n{}\n{}\n{}\n{}\n{}",
                method.as_str(),
                path,
                canonical_query,
                canonical_headers,
                signed_headers,
                payload_hash
            );
            let scope = format!("{date8}/us-east-1/s3/aws4_request");
            let sts = format!(
                "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
                s3_server::sha256_hex(canonical_req.as_bytes())
            );
            let cache = s3_server::SigV4KeyCache::new();
            let sig = s3_server::compute_sigv4_signature(&cache, "ROOTSECRET", &date8, "us-east-1", "s3", &sts);
            let auth_hdr = format!(
                "AWS4-HMAC-SHA256 Credential=ROOTKEY/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
            );
            let mut req = client
                .request(method, format!("{base_url}{pq}"))
                .header("host", &host)
                .header("x-amz-date", &amz_date)
                .header("x-amz-content-sha256", &payload_hash)
                .header("authorization", auth_hdr)
                .body(body);
            if let Some((k, v)) = extra {
                req = req.header(k, v);
            }
            req.send().await.unwrap()
        }
    };

    assert_eq!(send_signed(reqwest::Method::PUT, "/evt-bkt", Vec::new(), None).await.status(), StatusCode::OK);
    assert_eq!(send_signed(reqwest::Method::PUT, "/evt-log-target", Vec::new(), None).await.status(), StatusCode::OK);

    let own_xml = r#"<OwnershipControls><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>"#;
    assert_eq!(
        send_signed(reqwest::Method::PUT, "/evt-bkt?ownershipControls", own_xml.as_bytes().to_vec(), None).await.status(),
        StatusCode::OK
    );
    let pab_xml = r#"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>false</IgnorePublicAcls><BlockPublicPolicy>false</BlockPublicPolicy><RestrictPublicBuckets>false</RestrictPublicBuckets></PublicAccessBlockConfiguration>"#;
    assert_eq!(
        send_signed(reqwest::Method::PUT, "/evt-bkt?publicAccessBlock", pab_xml.as_bytes().to_vec(), None).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        send_signed(reqwest::Method::PUT, "/evt-bkt?durability", Vec::new(), Some(("x-awanfs-durability", "fast"))).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        send_signed(reqwest::Method::DELETE, "/evt-bkt?durability", Vec::new(), None).await.status(),
        StatusCode::NO_CONTENT
    );

    // Enable then disable logging on evt-bkt.
    let target_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"logging.s3.amazonaws.com"},"Action":["s3:PutObject"],"Resource":"arn:aws:s3:::evt-log-target/logs/*","Condition":{"ArnLike":{"aws:SourceArn":"arn:aws:s3:::evt-bkt"},"StringEquals":{"aws:SourceAccount":"root"}}}]}"#;
    assert_eq!(
        send_signed(reqwest::Method::PUT, "/evt-log-target?policy", target_policy.as_bytes().to_vec(), None).await.status(),
        StatusCode::NO_CONTENT
    );
    let log_on = r#"<BucketLoggingStatus><LoggingEnabled><TargetBucket>evt-log-target</TargetBucket><TargetPrefix>logs/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>"#;
    assert_eq!(
        send_signed(reqwest::Method::PUT, "/evt-bkt?logging", log_on.as_bytes().to_vec(), None).await.status(),
        StatusCode::OK
    );
    let log_off = r#"<BucketLoggingStatus/>"#;
    assert_eq!(
        send_signed(reqwest::Method::PUT, "/evt-bkt?logging", log_off.as_bytes().to_vec(), None).await.status(),
        StatusCode::OK
    );

    let mut cfg_keys = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        if ev.kind == CommitKind::BucketConfig && ev.bucket == "evt-bkt" {
            cfg_keys.push(ev.key);
        }
    }
    assert!(
        cfg_keys.iter().any(|k| k == "ownership_controls"),
        "missing ownership_controls event: {:?}",
        cfg_keys
    );
    assert!(
        cfg_keys.iter().any(|k| k == "public_access_block"),
        "missing public_access_block event: {:?}",
        cfg_keys
    );
    assert!(
        cfg_keys.iter().filter(|k| *k == "durability").count() >= 2,
        "missing put/delete durability events: {:?}",
        cfg_keys
    );
    assert!(
        cfg_keys.iter().filter(|k| *k == "logging").count() >= 2,
        "missing enable+disable logging events: {:?}",
        cfg_keys
    );

    drop(handle);
    drop(state);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn request_log_uses_injected_clock_timestamp() {
    let clock = ManualClock::new(1_700_000_123 * 1_000_000_000);
    let now_sec = clock.now_ns() / 1_000_000_000;
    let line = s3_access_log_line_at(
        "bkt",
        "127.0.0.1",
        "anon",
        "req1",
        "REST.GET.OBJECT",
        "k",
        "GET /bkt/k HTTP/1.1",
        200,
        None,
        5,
        1,
        "agent",
        "localhost",
        "SigV4",
        "AuthHeader",
        now_sec,
    );
    assert!(line.contains("[14/Nov/2023:22:15:23 +0000]"), "unexpected log line: {line}");

    let rec = RequestRecord {
        request_id: "req1",
        method: "GET",
        operation: "GetObject",
        bucket: "bkt",
        key: "k",
        status: 200,
        bytes_in: 0,
        bytes_out: 5,
        duration_us: 10,
        authz_reason: None,
    };
    let json = rec.to_json_at(1_700_000_123_000);
    assert!(json.contains("\"ts_ms\":1700000123000"), "unexpected json: {json}");
}

#[tokio::test]
async fn inspect_data_dir_read_only_preserves_null_version_size_not_timestamp() {
    let dir = temp_dir("inspect_null_size");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&state))
        .await
        .unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(
        client.put(format!("{base_url}/insp-ver-bkt")).send().await.unwrap().status(),
        StatusCode::OK
    );
    // Write 17-byte object before enabling versioning (creates null version).
    assert_eq!(
        client
            .put(format!("{base_url}/insp-ver-bkt/doc.txt"))
            .body("0123456789abcdef!")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    // Enable versioning and write a second 5-byte version so the null version enters VersionStore.
    let ver_xml = r#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#;
    assert_eq!(
        client
            .put(format!("{base_url}/insp-ver-bkt?versioning"))
            .body(ver_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .put(format!("{base_url}/insp-ver-bkt/doc.txt"))
            .body("hello")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    drop(handle);
    drop(state);

    let report = inspect_data_dir_read_only(&dir).expect("inspect data dir");
    // Both the promoted null version (17B) and the new current version (5B) are live needles,
    // and current live payload is 5B (never a nanosecond timestamp).
    assert_eq!(report.totals.live_needles, 2);
    assert_eq!(report.totals.live_payload_bytes, 5);
    let _ = std::fs::remove_dir_all(&dir);
}
