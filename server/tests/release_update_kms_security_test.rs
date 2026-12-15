//! Security regression tests for #860 (P1-14):
//! - P1-14a: Global fault-injection switches are gated behind `any(test, debug_assertions, feature = "fault-injection")`
//! - P1-14b: `update.rs` pins HTTPS redirect `(host, port)`, rejects userinfo/scheme-relative URLs,
//!   requires asset filename binding in `.sha256`, and parses `AWANFS_UPDATE_REQUIRE_SIG` fail-closed
//! - P1-14c: `SseKmsStore` supports multi-key rotation arrays, fail-closed `reload()`, and live HTTP `watch()` hot-reload

use s3_server::sse::{decrypt_full, encrypt_full, SseDek, SseKmsStore};
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_sec860_{}_{}_{}",
        name,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn update_redirect_pins_host_port_and_rejects_smuggling() {
    // 1. Arbitrary third-party HTTPS redirect from github.com must be refused.
    let err = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs-x86_64-unknown-linux-musl",
        "https://evil.example.com/backdoor",
    )
    .expect_err("redirect from github.com to arbitrary third-party host must be refused");
    assert!(err.contains("untrusted target"), "got: {}", err);

    // 2. Official GitHub release CDN redirects on port 443 from github.com are permitted.
    let ok_cdn = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs-x86_64-unknown-linux-musl",
        "https://objects.githubusercontent.com/github-production-release-asset-123/bin",
    )
    .expect("github.com -> objects.githubusercontent.com redirect should be allowed");
    assert!(ok_cdn.starts_with("https://objects.githubusercontent.com/"));

    let ok_cdn2 = s3_server::update::resolve_redirect_url_for_origin(
        "github.com",
        443,
        "https://release-assets.githubusercontent.com/step1",
        "https://objects.githubusercontent.com/step2",
    )
    .expect("chained GitHub CDN redirect should be allowed");
    assert!(ok_cdn2.starts_with("https://objects.githubusercontent.com/"));

    // 3. Cross-port redirects on both same-host and GitHub CDN must be refused.
    let err_cdn_port = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs",
        "https://objects.githubusercontent.com:8443/bin",
    )
    .expect_err("GitHub CDN redirect to non-443 port must be refused");
    assert!(err_cdn_port.contains("untrusted target"), "got: {}", err_cdn_port);

    let err_local_port = s3_server::update::resolve_redirect_url(
        "https://127.0.0.1:8443/releases/download/v0.2.0/awanfs",
        "https://127.0.0.1:9999/other-service",
    )
    .expect_err("same-host cross-port redirect must be refused");
    assert!(err_local_port.contains("untrusted target"), "got: {}", err_local_port);

    // 4. Userinfo smuggling (`https://evil:pass@github.com/...`) must be refused.
    let err_userinfo = match s3_server::update::parse_https_url("https://evil:pass@github.com/bin") {
        Err(e) => e,
        Ok(_) => panic!("URL with userinfo must be refused"),
    };
    assert!(err_userinfo.contains("userinfo"), "got: {}", err_userinfo);

    let err_redir_userinfo = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs",
        "https://attacker@objects.githubusercontent.com/bin",
    )
    .expect_err("redirect target with userinfo must be refused");
    assert!(err_redir_userinfo.contains("userinfo"), "got: {}", err_redir_userinfo);

    // 5. Scheme-relative `//evil.com/bin` redirect must be refused.
    let err_scheme_rel = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs",
        "//evil.com/bin",
    )
    .expect_err("scheme-relative redirect must be refused");
    assert!(err_scheme_rel.contains("scheme-relative"), "got: {}", err_scheme_rel);

    // 6. Lookalike host suffix attack must be refused.
    let lookalike = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs",
        "https://objects.githubusercontent.com.evil.test/bin",
    )
    .expect_err("lookalike CDN host must be refused");
    assert!(lookalike.contains("untrusted target"), "got: {}", lookalike);

    // 7. Custom origin allows same-origin relative redirect but refuses GitHub CDN or third-party hosts.
    let ok_same = s3_server::update::resolve_redirect_url(
        "https://127.0.0.1:8443/releases/download/v0.2.0/awanfs",
        "/cdn/v0.2.0/awanfs",
    )
    .expect("same-origin relative redirect should be allowed");
    assert_eq!(ok_same, "https://127.0.0.1:8443/cdn/v0.2.0/awanfs");

    let err_cross = s3_server::update::resolve_redirect_url(
        "https://127.0.0.1:8443/releases/download/v0.2.0/awanfs",
        "https://objects.githubusercontent.com/hijack",
    )
    .expect_err("non-github origin must not redirect to github CDN");
    assert!(err_cross.contains("untrusted target"), "got: {}", err_cross);

    // 8. Downgrade to http:// remains refused.
    let err_http = s3_server::update::resolve_redirect_url(
        "https://github.com/iskandarnorazli/Awanfs/releases/download/v0.2.0/awanfs",
        "http://github.com/downgrade",
    )
    .expect_err("http:// redirect must be refused");
    assert!(err_http.contains("insecure"), "got: {}", err_http);
}

#[test]
fn update_sha256_file_requires_matching_asset_filename() {
    let hex_a = "aa".repeat(32);
    let hex_b = "bb".repeat(32);
    let asset = "awanfs-x86_64-unknown-linux-musl";

    // Matching standard sha256sum, binary-mode '*', and './' formats succeed.
    assert_eq!(
        s3_server::update::parse_sha256_file_for_asset(
            format!("{}  {}\n", hex_a, asset).as_bytes(),
            asset
        )
        .unwrap(),
        hex_a
    );
    assert_eq!(
        s3_server::update::parse_sha256_file_for_asset(
            format!("{} *{}\n", hex_a, asset).as_bytes(),
            asset
        )
        .unwrap(),
        hex_a
    );
    assert_eq!(
        s3_server::update::parse_sha256_file_for_asset(
            format!("{}  ./{}\n", hex_a, asset).as_bytes(),
            asset
        )
        .unwrap(),
        hex_a
    );

    // Bare hex without a filename column must be refused (prevents cross-asset .sha256 substitution).
    let err_bare = s3_server::update::parse_sha256_file_for_asset(
        format!("{}\n", hex_a).as_bytes(),
        asset,
    )
    .expect_err("filename-less .sha256 must be refused");
    assert!(err_bare.contains("missing filename column"), "got: {}", err_bare);

    // Multi-line SHA256SUMS selects the unique matching asset line.
    let multi = format!(
        "{}  awanfs-aarch64-unknown-linux-musl\n{}  {}\n",
        hex_b, hex_a, asset
    );
    assert_eq!(
        s3_server::update::parse_sha256_file_for_asset(multi.as_bytes(), asset).unwrap(),
        hex_a
    );

    // Swapped asset filename must be rejected.
    let err_wrong = s3_server::update::parse_sha256_file_for_asset(
        format!("{}  awanfs-x86_64-pc-windows-msvc.exe\n", hex_a).as_bytes(),
        asset,
    )
    .expect_err("mismatched .sha256 filename must fail");
    assert!(err_wrong.contains("filename mismatch"), "got: {}", err_wrong);

    // Path traversal in filename must be rejected.
    let err_path = s3_server::update::parse_sha256_file_for_asset(
        format!("{}  ../{}\n", hex_a, asset).as_bytes(),
        asset,
    )
    .expect_err("path-qualified filename must fail");
    assert!(err_path.contains("filename mismatch"), "got: {}", err_path);

    // Duplicate entries in multi-line checksum file must be rejected.
    let dup = format!("{}  {}\n{}  {}\n", hex_a, asset, hex_b, asset);
    let err_dup = s3_server::update::parse_sha256_file_for_asset(dup.as_bytes(), asset)
        .expect_err("duplicate entries for same asset must fail");
    assert!(err_dup.contains("duplicate"), "got: {}", err_dup);
}

#[test]
fn update_require_sig_env_fails_closed_in_cli_and_parser() {
    // Unit checks for case-insensitive / whitespace / invalid values (including PowerShell `$true` -> `"True"`).
    assert_eq!(s3_server::update::parse_require_sig_env(None).unwrap(), false);
    assert_eq!(s3_server::update::parse_require_sig_env(Some("")).unwrap(), false);
    assert_eq!(s3_server::update::parse_require_sig_env(Some("0")).unwrap(), false);
    assert_eq!(s3_server::update::parse_require_sig_env(Some("False")).unwrap(), false);
    assert_eq!(s3_server::update::parse_require_sig_env(Some(" 1 ")).unwrap(), true);
    assert_eq!(s3_server::update::parse_require_sig_env(Some("True")).unwrap(), true);
    assert_eq!(s3_server::update::parse_require_sig_env(Some("YES")).unwrap(), true);
    let bad = s3_server::update::parse_require_sig_env(Some("maybe"))
        .expect_err("unrecognized AWANFS_UPDATE_REQUIRE_SIG must fail closed");
    assert!(bad.contains("invalid AWANFS_UPDATE_REQUIRE_SIG"), "got: {}", bad);

    // Black-box binary check: `awanfs update --check` with AWANFS_UPDATE_REQUIRE_SIG=True (or =1 or =maybe)
    // and no AWANFS_UPDATE_PUBKEY must fail closed BEFORE making any network call.
    for (val, expected_err) in [
        ("1", "AWANFS_UPDATE_REQUIRE_SIG=1 requires AWANFS_UPDATE_PUBKEY"),
        ("True", "AWANFS_UPDATE_REQUIRE_SIG=1 requires AWANFS_UPDATE_PUBKEY"),
        ("maybe", "invalid AWANFS_UPDATE_REQUIRE_SIG"),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args(["update", "--check"])
            .env("AWANFS_UPDATE_BASE_URL", "https://127.0.0.1:1/releases")
            .env("AWANFS_UPDATE_REQUIRE_SIG", val)
            .env_remove("AWANFS_UPDATE_PUBKEY")
            .output()
            .unwrap();
        assert!(
            !out.status.success(),
            "expected awanfs update --check to fail closed for AWANFS_UPDATE_REQUIRE_SIG={}",
            val
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected_err),
            "expected stderr containing {:?} for val={:?}, got: {}",
            expected_err,
            val,
            stderr
        );
    }
}

#[tokio::test]
async fn sse_kms_store_rotation_ring_reload_and_live_http_watch() {
    let k_v1 = "11".repeat(32);
    let k_v2 = "22".repeat(32);
    let dir = temp_dir("kms_rotate");
    let data_dir = temp_dir("kms_rotate_data");
    let keys_path = dir.join("kms-keys.toml");

    // 1. Initial file with v1 only.
    std::fs::write(&keys_path, format!("[keys]\n\"rot-key\" = \"{}\"\n", k_v1)).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&keys_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let store = Arc::new(SseKmsStore::from_file(&keys_path).unwrap());
    assert_eq!(store.len(), 1);
    let dek_v1 = SseDek::from_raw([0xA1; 32]);
    let (nonce_v1, wrapped_v1) = store.wrap_dek("rot-key", "{}", &dek_v1).unwrap();
    let (ct_v1, _) = encrypt_full(&dek_v1, [1, 2, 3, 4], 0, b"payload-v1").unwrap();

    // Start a live S3 server using this store with fast polling `watch(25ms)` and PUT an object under v1.
    let mut st = S3ServiceState::with_data_dir(&data_dir);
    st.auth.allow_anonymous = true;
    st.sse_kms_store = Some(Arc::clone(&store));
    let st = Arc::new(st);
    store.watch(Duration::from_millis(25));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&st)).await.unwrap();
    let base = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(
        client.put(format!("{}/kms-rot-bkt", base)).send().await.unwrap().status(),
        200
    );
    assert_eq!(
        client
            .put(format!("{}/kms-rot-bkt/v1-obj", base))
            .header("x-amz-server-side-encryption", "aws:kms")
            .header("x-amz-server-side-encryption-aws-kms-key-id", "rot-key")
            .body("encrypted-under-v1")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // 2. Atomically rotate key file on disk (prepend v2 ahead of v1 + add brand-new key `rot-key-2`)
    //    and verify `watch()` picks up the change live without server restart!
    let tmp_keys = dir.join("kms-keys.toml.tmp");
    std::fs::write(
        &tmp_keys,
        format!(
            "[keys]\n\"rot-key\" = [\"{}\", \"{}\"]\n\"rot-key-2\" = \"{}\"\n",
            k_v2, k_v1, k_v2
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp_keys, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    std::fs::rename(&tmp_keys, &keys_path).unwrap();

    let mut reloaded = false;
    for _ in 0..80 {
        if store.contains_key("rot-key-2") && store.get("rot-key").is_some_and(|k| k.len() == 2) {
            reloaded = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(reloaded, "SseKmsStore::watch() must hot-reload rotated key file automatically");

    // Live HTTP GET of pre-rotation object still decrypts transparently via v1 in the ring.
    let got_v1 = client
        .get(format!("{}/kms-rot-bkt/v1-obj", base))
        .send()
        .await
        .unwrap();
    assert_eq!(got_v1.status(), 200);
    assert_eq!(got_v1.text().await.unwrap(), "encrypted-under-v1");

    // Live HTTP PUT/GET with newly added `rot-key-2` works immediately.
    assert_eq!(
        client
            .put(format!("{}/kms-rot-bkt/v2-obj", base))
            .header("x-amz-server-side-encryption", "aws:kms")
            .header("x-amz-server-side-encryption-aws-kms-key-id", "rot-key-2")
            .body("encrypted-under-v2")
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let got_v2 = client
        .get(format!("{}/kms-rot-bkt/v2-obj", base))
        .send()
        .await
        .unwrap();
    assert_eq!(got_v2.status(), 200);
    assert_eq!(got_v2.text().await.unwrap(), "encrypted-under-v2");

    // Direct DEK check: old v1-wrapped DEK unwraps, new wrap uses v2 (not decryptable by v1-only store).
    let unwrapped_v1 = store
        .unwrap_dek("rot-key", nonce_v1, &wrapped_v1, "{}")
        .expect("v1-wrapped DEK must still unwrap via rotated key ring");
    assert_eq!(decrypt_full(&unwrapped_v1, Some([1, 2, 3, 4]), 0, 10, &ct_v1).unwrap(), b"payload-v1");
    let dek_v2 = SseDek::from_raw([0xB2; 32]);
    let (nonce_v2, wrapped_v2) = store.wrap_dek("rot-key", "{}", &dek_v2).unwrap();
    let (ct_v2, _) = encrypt_full(&dek_v2, [5, 6, 7, 8], 0, b"payload-v2").unwrap();
    let v1_only =
        SseKmsStore::parse_toml(format!("[keys]\n\"rot-key\" = \"{}\"\n", k_v1).as_bytes())
            .unwrap();
    assert!(
        v1_only
            .unwrap_dek("rot-key", nonce_v2, &wrapped_v2, "{}")
            .is_err(),
        "new writes after rotation must be wrapped with the new primary key v2, not v1"
    );

    // 3. Duplicate key inside rotation ring must fail closed and preserve previous keys.
    std::fs::write(
        &keys_path,
        format!("[keys]\n\"rot-key\" = [\"{}\", \"{}\"]\n", k_v2, k_v2),
    )
    .unwrap();
    let err_dup = store.reload().expect_err("duplicate key in ring must fail reload");
    assert!(err_dup.contains("duplicate"), "got: {}", err_dup);
    let still_v1 = store
        .unwrap_dek("rot-key", nonce_v1, &wrapped_v1, "{}")
        .unwrap();
    assert_eq!(decrypt_full(&still_v1, Some([1, 2, 3, 4]), 0, 10, &ct_v1).unwrap(), b"payload-v1");

    // 4. Malformed TOML reload fails closed and preserves previous keys.
    std::fs::write(&keys_path, b"not valid toml [[[").unwrap();
    let err_bad = store.reload().expect_err("malformed TOML must fail reload");
    assert!(err_bad.contains("TOML"), "got: {}", err_bad);
    let still_v2 = store
        .unwrap_dek("rot-key", nonce_v2, &wrapped_v2, "{}")
        .unwrap();
    assert_eq!(decrypt_full(&still_v2, Some([5, 6, 7, 8]), 0, 10, &ct_v2).unwrap(), b"payload-v2");

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&data_dir);
}
