//! #855: Fail-closed security regression tests:
//! - P0-13: `aws:SecureTransport` evaluates per-connection `conn.tls` (blocked on `--http-port` even when TLS is enabled)
//! - P0-14a: Unknown/malformed CLI flags and single-dir `--pool-dirs` fail closed (exit 2) in binary
//! - P0-14b: `ReloadingIam::reload` rejects weak or published-default secrets under `--profile production`

use reqwest::StatusCode;
use s3_server::auth::AuthConfig;
use s3_server::iam::ReloadingIam;
use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig};
use s3_server::tls::ReloadingCert;
use s3_server::S3ServiceState;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const STRONG_SECRET: &str = "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo";

fn temp_dir(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let d = std::env::temp_dir().join(format!(
        "awanfs_sec_fc_{}_{}_{}",
        name,
        std::process::id(),
        n
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn tls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

fn write_restricted_file(path: &Path, content: &str) {
    std::fs::write(path, content).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
}

/// P0-13: With both HTTPS (`tls: Some(...)`) and plaintext `--http-port` (`tls: None`) listeners
/// sharing one `S3ServiceState` (`state.is_https = true`), a bucket policy denying
/// `aws:SecureTransport == false` must allow HTTPS requests and deny plaintext HTTP requests
/// (both single-object GET/PUT and batch `DeleteObjects`).
#[tokio::test]
async fn secure_transport_policy_uses_per_connection_tls_not_global_is_https() {
    let dir = temp_dir("secure_transport");
    let tls_dir = temp_dir("secure_transport_tls");
    let cert_path = tls_fixture("cert.pem");
    let key_path = tls_dir.join("key.pem");
    std::fs::copy(tls_fixture("key.pem"), &key_path).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let cert = ReloadingCert::open(&cert_path, &key_path).unwrap();

    // Configure an IAM user (non-root) so bucket-policy Deny applies cleanly and deterministically.
    let iam_path = dir.join("awanfs.toml");
    write_restricted_file(
        &iam_path,
        &format!(
            "[[users]]\nname = \"app\"\naccess_key = \"AKAPP123\"\nsecret_key = \"{}\"\npolicy = '{{\"Statement\":[{{\"Effect\":\"Allow\",\"Action\":[\"s3:*\"],\"Resource\":[\"*\"]}}]}}'\n",
            STRONG_SECRET
        ),
    );
    let iam = ReloadingIam::open(&iam_path).unwrap();

    let mut st = S3ServiceState::with_data_dir(&dir);
    st.is_https = true;
    st.auth = AuthConfig {
        credentials: Some(("AKROOT".into(), STRONG_SECRET.into())),
        allow_anonymous: true,
    };
    *st.iam.write() = Some(iam);

    // Pre-create bucket, seed object, and attach TLS-only bucket policy denying aws:SecureTransport == false.
    let b_id = st.engine.write().create_bucket("tls-only-bkt").unwrap();
    let now_ns = st.clock.now_ns();
    st.bucket_configs
        .lock()
        .apply_bucket_create(b_id, "tls-only-bkt", now_ns, "root", "")
        .unwrap();
    let policy = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "AllowAll",
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": ["arn:aws:s3:::tls-only-bkt", "arn:aws:s3:::tls-only-bkt/*"]
            },
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": ["arn:aws:s3:::tls-only-bkt", "arn:aws:s3:::tls-only-bkt/*"],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}}
            }
        ]
    }"#;
    st.bucket_configs
        .lock()
        .put_config(b_id, s3_server::bucket_config::ConfigKind::Policy, policy.as_bytes())
        .unwrap();
    // 3. Object-only Deny policy (no bucket ARN in Deny) forces `DeleteObjects` through per-key
    // `authorize_delete_key` -> `authorize_key_action` (not short-circuited at bucket level).
    let b_obj_id = st.engine.write().create_bucket("tls-obj-only-bkt").unwrap();
    st.bucket_configs
        .lock()
        .apply_bucket_create(b_obj_id, "tls-obj-only-bkt", now_ns, "root", "")
        .unwrap();
    let obj_only_policy = r#"{
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "AllowAll",
                "Effect": "Allow",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": ["arn:aws:s3:::tls-obj-only-bkt", "arn:aws:s3:::tls-obj-only-bkt/*"]
            },
            {
                "Sid": "DenyInsecureObjectsOnly",
                "Effect": "Deny",
                "Principal": "*",
                "Action": ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:BypassGovernanceRetention"],
                "Resource": "arn:aws:s3:::tls-obj-only-bkt/*",
                "Condition": {"Bool": {"aws:SecureTransport": "false"}}
            }
        ]
    }"#;
    st.bucket_configs
        .lock()
        .put_config(
            b_obj_id,
            s3_server::bucket_config::ConfigKind::Policy,
            obj_only_policy.as_bytes(),
        )
        .unwrap();
    let state = Arc::new(st);

    let https_handle = start_s3_reactor_with_config(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        Arc::clone(&state),
        ReactorConfig {
            tls: Some(s3_server::tls::server_config(cert)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let http_handle = start_s3_reactor_with_config(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        Arc::clone(&state),
        ReactorConfig {
            tls: None,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let pem = std::fs::read(&cert_path).unwrap();
    let tls_client = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(&pem).unwrap())
        .build()
        .unwrap();
    let plain_client = reqwest::Client::new();

    let https_url = format!("https://localhost:{}", https_handle.local_addr.port());
    let http_url = format!("http://127.0.0.1:{}", http_handle.local_addr.port());

    assert_eq!(
        tls_client
            .put(format!("{}/tls-only-bkt/secret.txt", https_url))
            .body("classified")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // 1. HTTPS GET succeeds (aws:SecureTransport == true).
    let ok_get = tls_client
        .get(format!("{}/tls-only-bkt/secret.txt", https_url))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_get.status(), StatusCode::OK);
    assert_eq!(ok_get.text().await.unwrap(), "classified");

    // 2. Plaintext HTTP GET on --http-port MUST be denied with 403 AccessDenied!
    let bad_get = plain_client
        .get(format!("{}/tls-only-bkt/secret.txt", http_url))
        .send()
        .await
        .unwrap();
    assert_eq!(
        bad_get.status(),
        StatusCode::FORBIDDEN,
        "plaintext --http-port GET bypassed aws:SecureTransport == false Deny policy!"
    );
    let body = bad_get.text().await.unwrap();
    assert!(body.contains("AccessDenied"), "expected AccessDenied XML, got: {}", body);

    // 3. Plaintext HTTP batch DeleteObjects against object-only Deny policy exercises per-key
    // `authorize_delete_key`: HTTP 200 with per-key <Code>AccessDenied</Code> in <DeleteResult>.
    assert_eq!(
        tls_client
            .put(format!("{}/tls-obj-only-bkt/keep.txt", https_url))
            .body("stay-put")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let del_xml = "<Delete><Object><Key>keep.txt</Key></Object></Delete>";
    let bad_del = plain_client
        .post(format!("{}/tls-obj-only-bkt?delete", http_url))
        .body(del_xml)
        .send()
        .await
        .unwrap();
    assert_eq!(
        bad_del.status(),
        StatusCode::OK,
        "object-only Deny should defer DeleteObjects to per-key authorization"
    );
    let del_body = bad_del.text().await.unwrap();
    assert!(
        del_body.contains("<Code>AccessDenied</Code>") && !del_body.contains("<Deleted>"),
        "plaintext DeleteObjects bypassed per-key authorize_delete_key aws:SecureTransport Deny! body={}",
        del_body
    );

    // Confirm keep.txt still exists over HTTPS.
    let still_there = tls_client
        .get(format!("{}/tls-obj-only-bkt/keep.txt", https_url))
        .send()
        .await
        .unwrap();
    assert_eq!(still_there.status(), StatusCode::OK);
    assert_eq!(still_there.text().await.unwrap(), "stay-put");

    // 4. Plaintext HTTP batch DeleteObjects on bucket-level Deny policy returns 403 AccessDenied.
    let bad_del_bkt = plain_client
        .post(format!("{}/tls-only-bkt?delete", http_url))
        .body("<Delete><Object><Key>secret.txt</Key></Object></Delete>")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_del_bkt.status(), StatusCode::FORBIDDEN);
    assert!(bad_del_bkt.text().await.unwrap().contains("AccessDenied"));

    https_handle.shutdown();
    http_handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

fn run_binary_check_config_env(args: &[&str], extra_env: &[(&str, &str)]) -> (Option<i32>, String, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    cmd.arg("check-config").args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("AWANFS_") || k.starts_with("S3_") || k.starts_with("AWAN_S3_") {
            cmd.env_remove(k);
        }
    }
    cmd.env("AWANFS_ACCESS_KEY", "ak")
        .env("AWANFS_SECRET_KEY", STRONG_SECRET);
    for (k, v) in extra_env {
        cmd.env(k, v);
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let out = cmd.output().expect("run awanfs check-config");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

fn run_binary_check_config(args: &[&str]) -> (Option<i32>, String, String) {
    run_binary_check_config_env(args, &[])
}

/// P0-14a: Unknown CLI flags (e.g. typoed `--data_dir`), malformed numeric flags, and
/// single-directory `--pool-dirs` must fail closed with exit code 2 and exact error messages.
#[test]
fn cli_rejects_unknown_flags_malformed_values_and_single_dir_pool() {
    // 1. Typoed --data_dir (previously silently ignored -> volatile RAM!).
    let (code, stdout, _) = run_binary_check_config(&["--data_dir", "/tmp/typo"]);
    assert_eq!(code, Some(2), "unknown flag --data_dir must exit 2, stdout={}", stdout);
    assert!(
        stdout.contains("unknown argument") && stdout.contains("--data_dir"),
        "expected exact unknown argument message naming --data_dir, got: {}",
        stdout
    );

    // 2. Malformed --port value.
    let (code, stdout, _) = run_binary_check_config(&["--port", "notaport"]);
    assert_eq!(code, Some(2), "invalid --port must exit 2, stdout={}", stdout);
    assert!(
        stdout.contains("--port") && stdout.contains("notaport"),
        "expected exact --port parse error, got: {}",
        stdout
    );

    // 3. Single-directory --pool-dirs (previously silently ignored -> volatile RAM!).
    let (code, stdout, _) = run_binary_check_config(&["--pool-dirs", "/tmp/onlyone"]);
    assert_eq!(code, Some(2), "single-dir --pool-dirs must exit 2, stdout={}", stdout);
    assert!(
        stdout.contains("--pool-dirs") && stdout.contains("at least 2"),
        "expected exact --pool-dirs error, got: {}",
        stdout
    );

    // 4. Single-directory AWANFS_POOL_DIRS env var must also fail closed.
    let (code, stdout, _) = run_binary_check_config_env(&[], &[("AWANFS_POOL_DIRS", "/tmp/onlyone")]);
    assert_eq!(code, Some(2), "single-dir AWANFS_POOL_DIRS must exit 2, stdout={}", stdout);
    assert!(
        stdout.contains("AWANFS_POOL_DIRS") && stdout.contains("at least 2"),
        "expected exact AWANFS_POOL_DIRS error, got: {}",
        stdout
    );

    // 5. Missing value before another flag (--data-dir --verify-payloads-at-boot) must not swallow the flag.
    let (code, stdout, _) = run_binary_check_config(&["--data-dir", "--verify-payloads-at-boot"]);
    assert_eq!(code, Some(2), "flag swallowing must exit 2, stdout={}", stdout);
    assert!(
        stdout.contains("--data-dir requires a directory path"),
        "expected exact missing-value error for --data-dir, got: {}",
        stdout
    );

    // 6. Malformed S3_PORT env var and duplicate invalid --worker-threads must fail closed.
    let (code, stdout, _) = run_binary_check_config_env(&[], &[("S3_PORT", "notaport")]);
    assert_eq!(code, Some(2), "malformed S3_PORT must exit 2, stdout={}", stdout);
    assert!(stdout.contains("S3_PORT"), "expected S3_PORT error, got: {}", stdout);

    let (code, stdout, _) = run_binary_check_config(&["--worker-threads", "2", "--worker-threads", "garbage"]);
    assert_eq!(code, Some(2), "duplicate invalid --worker-threads must exit 2, stdout={}", stdout);
    assert!(stdout.contains("worker-threads"), "expected worker-threads error, got: {}", stdout);

    // 7. check-config --help --bogus must not hide --bogus behind --help.
    let (code, stdout, _) = run_binary_check_config(&["--help", "--bogus"]);
    assert_eq!(code, Some(2), "check-config --help --bogus must exit 2, stdout={}", stdout);
    assert!(stdout.contains("--bogus"), "expected --bogus error, got: {}", stdout);
}

/// P0-14b: Under `--profile production`, `ReloadingIam::reload` must refuse weak (< 32 B) or
/// published-default secrets and preserve the previously loaded valid IAM snapshot.
#[test]
fn production_reloading_iam_rejects_weak_and_default_secrets_on_reload() {
    let dir = temp_dir("iam_reload_prod");
    let cfg = dir.join("awanfs.toml");
    write_restricted_file(
        &cfg,
        &format!(
            "[[users]]\nname = \"svc\"\naccess_key = \"AKSVC1\"\nsecret_key = \"{}\"\npolicy = '{{\"Statement\":[]}}'\n",
            STRONG_SECRET
        ),
    );

    let iam = ReloadingIam::open(&cfg).unwrap();
    iam.set_production_profile(true);

    // 1. Overwrite config with a short secret (< 32 bytes) -> reload must fail & keep STRONG_SECRET.
    write_restricted_file(
        &cfg,
        "[[users]]\nname = \"svc\"\naccess_key = \"AKSVC1\"\nsecret_key = \"too-short\"\npolicy = '{\"Statement\":[]}'\n",
    );
    let err = iam.reload().expect_err("production reload must reject < 32 byte secret");
    assert!(
        err.contains("production needs at least 32"),
        "expected exact production secret length error, got: {}",
        err
    );
    assert_eq!(
        iam.current().user("AKSVC1").map(|u| u.secret.as_str()),
        Some(STRONG_SECRET),
        "failed reload must preserve previous valid IAM secret"
    );

    // 2. Overwrite config with a published default secret -> reload must fail & keep STRONG_SECRET.
    write_restricted_file(
        &cfg,
        "[[users]]\nname = \"svc\"\naccess_key = \"AKSVC1\"\nsecret_key = \"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY\"\npolicy = '{\"Statement\":[]}'\n",
    );
    let err2 = iam.reload().expect_err("production reload must reject published default secret");
    assert!(
        err2.contains("published default"),
        "expected exact published-default error, got: {}",
        err2
    );
    assert_eq!(
        iam.current().user("AKSVC1").map(|u| u.secret.as_str()),
        Some(STRONG_SECRET),
        "failed reload must preserve previous valid IAM secret"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
