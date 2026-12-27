//! #900: Detached hybrid Ed25519 + NIST FIPS 204 ML-DSA-65 WORM Object-Lock notary integration
//! tests covering every write path, offline `awanfs verify-receipt` verification, `ClockGuard`
//! freeze fail-closed behavior, post-commit persistence fault handling, RFC 6962 §2.1
//! `sealed_volume_root` rollover receipts, IAM/authz/HTTP negative controls, and default-build
//! feature-disabled checks.

#[cfg(not(feature = "worm-notary"))]
mod notary_disabled {
    use reqwest::StatusCode;
    use s3_server::{start_s3_reactor, S3ServiceState};
    use std::net::SocketAddr;
    use std::sync::Arc;

    #[tokio::test]
    async fn default_build_notary_disabled_behaviors() {
        let dir = std::env::temp_dir().join(format!("awanfs_notary_off_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let dummy_key = dir.join("notary.key");
        let dummy_pub = dir.join("notary.pub");
        std::fs::write(&dummy_key, b"{}").unwrap();

        // 1. check-config --worm-notary-key exits 2.
        let cc = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "check-config",
                "--allow-anonymous",
                "--data-dir",
                dir.to_str().unwrap(),
                "--worm-notary-key",
                dummy_key.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(cc.status.code(), Some(2));
        let cc_out = format!(
            "{}{}",
            String::from_utf8_lossy(&cc.stdout),
            String::from_utf8_lossy(&cc.stderr)
        );
        assert!(cc_out.contains("--features worm-notary"), "{cc_out}");

        // 2. notary-keygen exits 2.
        let kg = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "notary-keygen",
                "--out-private",
                dummy_key.to_str().unwrap(),
                "--out-public",
                dummy_pub.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(kg.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&kg.stderr).contains("--features worm-notary"));

        // 3. verify-receipt --json exits 2 with ERR_FEATURE_DISABLED.
        let vr = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "verify-receipt",
                "--receipt",
                dummy_key.to_str().unwrap(),
                "--pubkey",
                dummy_key.to_str().unwrap(),
                "--json",
            ])
            .output()
            .unwrap();
        assert_eq!(vr.status.code(), Some(2));
        let j: serde_json::Value = serde_json::from_slice(&vr.stdout).unwrap();
        assert_eq!(j["ok"], serde_json::json!(false));
        assert_eq!(j["reason_code"], serde_json::json!("ERR_FEATURE_DISABLED"));

        // 4. Live server: GET /_awanfs/notary/pubkey -> 200 {"configured":false} with no-store;
        //    GET ?notary-receipt -> 404 NoSuchNotaryReceipt; non-GET -> 405 MethodNotAllowed.
        let state = Arc::new(S3ServiceState::new());
        let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let handle = start_s3_reactor(addr, state).await.unwrap();
        let base = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        let pk_resp = c.get(format!("{base}/_awanfs/notary/pubkey")).send().await.unwrap();
        assert_eq!(pk_resp.status(), StatusCode::OK);
        assert!(
            pk_resp
                .headers()
                .get("cache-control")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.contains("no-store")),
            "missing Cache-Control: no-store"
        );
        let pk_bytes = pk_resp.bytes().await.unwrap();
        let pk_json: serde_json::Value = serde_json::from_slice(&pk_bytes).unwrap();
        assert_eq!(pk_json, serde_json::json!({"configured": false}));

        assert_eq!(c.put(format!("{base}/notaryoff")).send().await.unwrap().status(), StatusCode::OK);
        assert_eq!(
            c.put(format!("{base}/notaryoff/k")).body("hello").send().await.unwrap().status(),
            StatusCode::OK
        );

        let nr = c.get(format!("{base}/notaryoff/k?notary-receipt")).send().await.unwrap();
        assert_eq!(nr.status(), StatusCode::NOT_FOUND);
        assert!(nr.text().await.unwrap().contains("<Code>NoSuchNotaryReceipt</Code>"));

        for method in [
            reqwest::Method::POST,
            reqwest::Method::PUT,
            reqwest::Method::DELETE,
            reqwest::Method::HEAD,
        ] {
            let r = c
                .request(method.clone(), format!("{base}/notaryoff/k?notary-receipt"))
                .send()
                .await
                .unwrap();
            assert_eq!(
                r.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "method {method} on ?notary-receipt must return 405"
            );
        }

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(feature = "worm-notary")]
mod notary_enabled {
    use reqwest::{Method, StatusCode};
    use s3_server::clock::{Clock, ManualClock};
    use s3_server::notary::{
        b64_decode_strict, b64_encode, decode_hex_lower_exact, hex_lower, rfc6962_merkle_root,
        NotaryReceipt, NotarySigner, WormNotary, HEADER_ALG, HEADER_KEY_ID, HEADER_RECEIPT_ID,
    };
    use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig};
    use s3_server::request_log::clf_time;
    use s3_server::{
        compute_sigv4_signature, sha256_hex, start_s3_reactor, AuthConfig, S3ServiceState,
        SigV4KeyCache,
    };
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    const ROOT_AK: &str = "ROOTNOTARYAK";
    const ROOT_SK: &str = "root-notary-secret-key-0123456789abcd";
    const DENIED_AK: &str = "AKDENIED000000000001";
    const DENIED_SK: &str = "denied-user-secret-key-0123456789abcd";

    fn md5_b64(data: &[u8]) -> String {
        let (_, _, _, raw) = s3_server::s3_api::compute_md5(data);
        b64_encode(&raw)
    }

    fn temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "awanfs_notary_{}_{}_{}",
            name,
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn run_keygen(priv_path: &Path, pub_path: &Path, force: bool) -> std::process::Output {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"));
        cmd.args([
            "notary-keygen",
            "--out-private",
            priv_path.to_str().unwrap(),
            "--out-public",
            pub_path.to_str().unwrap(),
        ]);
        if force {
            cmd.arg("--force");
        }
        cmd.output().expect("spawn notary-keygen")
    }

    fn run_verify_json(args: &[&str]) -> (Option<i32>, serde_json::Value) {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"));
        cmd.arg("verify-receipt");
        cmd.args(args);
        cmd.arg("--json");
        let out = cmd.output().expect("spawn verify-receipt");
        let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
            panic!(
                "verify-receipt --json invalid JSON ({e}): stdout={} stderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            )
        });
        (out.status.code(), parsed)
    }

    #[allow(clippy::too_many_arguments)]
    fn sign_request(
        client: &reqwest::Client,
        host: &str,
        method: Method,
        path: &str,
        query: &str,
        extra_hdrs: &[(&str, &str)],
        body: Vec<u8>,
        ak: &str,
        sk: &str,
    ) -> reqwest::RequestBuilder {
        let secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let t = clf_time(secs);
        let months = [
            "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
        ];
        let m = months.iter().position(|x| *x == &t[3..6]).unwrap() + 1;
        let amz_date = format!(
            "{}{:02}{}T{}{}{}Z",
            &t[7..11],
            m,
            &t[0..2],
            &t[12..14],
            &t[15..17],
            &t[18..20]
        );
        let date8 = &amz_date[..8];
        let payload_hash = sha256_hex(&body);
        let mut hdrs: Vec<(String, String)> = vec![
            ("host".to_string(), host.to_string()),
            ("x-amz-content-sha256".to_string(), payload_hash.clone()),
            ("x-amz-date".to_string(), amz_date.clone()),
        ];
        for (k, v) in extra_hdrs {
            hdrs.push((k.to_ascii_lowercase(), (*v).to_string()));
        }
        hdrs.sort_by(|a, b| a.0.cmp(&b.0));
        let signed_headers: String = hdrs
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let mut canon_hdrs = String::new();
        for (k, v) in &hdrs {
            canon_hdrs.push_str(k);
            canon_hdrs.push(':');
            canon_hdrs.push_str(v.trim());
            canon_hdrs.push('\n');
        }
        // Canonical query string sorted by key.
        let mut qparts: Vec<String> = query
            .split('&')
            .filter(|s| !s.is_empty())
            .map(|pair| match pair.split_once('=') {
                Some((k, v)) => format!("{k}={v}"),
                None => format!("{pair}="),
            })
            .collect();
        qparts.sort();
        let canon_query = qparts.join("&");
        let canon_req = format!(
            "{}\n{path}\n{canon_query}\n{canon_hdrs}\n{signed_headers}\n{payload_hash}",
            method.as_str()
        );
        let cr_hash = sha256_hex(canon_req.as_bytes());
        let sts = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{date8}/us-east-1/s3/aws4_request\n{cr_hash}"
        );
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
        let mut rb = client.request(method, url);
        for (k, v) in &hdrs {
            if k != "host" {
                rb = rb.header(k.as_str(), v.as_str());
            }
        }
        rb.header("authorization", auth_hdr).body(body)
    }

    #[test]
    fn notary_keygen_and_cli_config_guards() {
        let dir = temp_dir("keygen_guards");
        let data_dir = dir.join("data");
        let p1 = dir.join("p1");
        let p2 = dir.join("p2");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&p1).unwrap();
        std::fs::create_dir_all(&p2).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");

        // 1. Fresh keygen succeeds and writes 0600 private key.
        let out = run_keygen(&priv_key, &pub_key, false);
        assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
        assert!(priv_key.exists() && pub_key.exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&priv_key).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "private key must be 0600, got {:o}", mode);
        }

        // 2. Refuses overwrite without --force (exit 2); overwrites with --force (exit 0).
        let no_force = run_keygen(&priv_key, &pub_key, false);
        assert_eq!(no_force.status.code(), Some(2));
        let with_force = run_keygen(&priv_key, &pub_key, true);
        assert_eq!(with_force.status.code(), Some(0));

        // 3. check-config accepts valid 0600 key with single --data-dir.
        let ok_cc = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "check-config",
                "--allow-anonymous",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--worm-notary-key",
                priv_key.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(ok_cc.status.code(), Some(0), "{}", String::from_utf8_lossy(&ok_cc.stderr));

        // 4. --worm-notary-key without --data-dir exits 2.
        let no_dir = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "check-config",
                "--allow-anonymous",
                "--worm-notary-key",
                priv_key.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(no_dir.status.code(), Some(2));
        let no_dir_out = format!(
            "{}{}",
            String::from_utf8_lossy(&no_dir.stdout),
            String::from_utf8_lossy(&no_dir.stderr)
        );
        assert!(no_dir_out.contains("requires --data-dir"), "{no_dir_out}");

        // 5. --worm-notary-key with --pool-dirs exits 2.
        let pool_cc = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "check-config",
                "--allow-anonymous",
                "--pool-dirs",
                &format!("{},{}", p1.display(), p2.display()),
                "--worm-notary-key",
                priv_key.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(pool_cc.status.code(), Some(2));
        let pool_out = format!(
            "{}{}",
            String::from_utf8_lossy(&pool_cc.stdout),
            String::from_utf8_lossy(&pool_cc.stderr)
        );
        assert!(pool_out.contains("--pool-dirs"), "{pool_out}");

        // 6. Unix 0644 private key rejected by check-config with exit 2.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&priv_key, std::fs::Permissions::from_mode(0o644)).unwrap();
            let bad_mode = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
                .args([
                    "check-config",
                    "--allow-anonymous",
                    "--data-dir",
                    data_dir.to_str().unwrap(),
                    "--worm-notary-key",
                    priv_key.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert_eq!(bad_mode.status.code(), Some(2));
            let bm_out = format!(
                "{}{}",
                String::from_utf8_lossy(&bad_mode.stdout),
                String::from_utf8_lossy(&bad_mode.stderr)
            );
            assert!(bm_out.contains("chmod 600"), "{bm_out}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn all_write_paths_notarized_and_verified_offline_plus_authz_and_restart() {
        let dir = temp_dir("all_paths");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");
        assert_eq!(run_keygen(&priv_key, &pub_key, false).status.code(), Some(0));

        // Write IAM config with a denied user and a GetObject-only user (no GetObjectVersion).
        const GET_OBJ_ONLY_AK: &str = "AKGETOBJONLY00000001";
        const GET_OBJ_ONLY_SK: &str = "getobj-only-secret-key-0123456789abcd";
        let iam_cfg = dir.join("iam.toml");
        std::fs::write(
            &iam_cfg,
            format!(
                r#"
[[users]]
name = "denied"
account = "root"
access_key = "{DENIED_AK}"
secret_key = "{DENIED_SK}"
policy = '{{"Statement":[{{"Effect":"Deny","Action":"s3:*","Resource":"*"}}]}}'

[[users]]
name = "getobj_only"
account = "root"
access_key = "{GET_OBJ_ONLY_AK}"
secret_key = "{GET_OBJ_ONLY_SK}"
policy = '{{"Statement":[{{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}}]}}'
"#
            ),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&iam_cfg, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        // SSE-S3 master key for testing SSE-S3 Case 2 upgrade.
        let mk_file = dir.join("sse-master.key");
        std::fs::write(&mk_file, "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef\n")
            .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&mk_file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }

        let signer = Arc::new(NotarySigner::from_file(&priv_key).unwrap());
        let expected_key_id = signer.key_id().to_string();
        let notary = Arc::new(WormNotary::open(&data_dir, Arc::clone(&signer)).unwrap());

        let mut state = S3ServiceState::try_with_data_dir(&data_dir).unwrap();
        state.auth = AuthConfig {
            credentials: Some((ROOT_AK.to_string(), ROOT_SK.to_string())),
            allow_anonymous: false,
        };
        *state.iam.write() = Some(s3_server::iam::ReloadingIam::open(&iam_cfg).unwrap());
        state.sse_master_key = Some(Arc::new(
            s3_server::sse::SseMasterKey::from_file(&mk_file).unwrap(),
        ));
        state.set_notary(Arc::clone(&notary));
        let state = Arc::new(state);

        let handle = start_s3_reactor_with_config(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&state),
            ReactorConfig {
                allow_ssec_over_http: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let host = handle.local_addr.to_string();
        let c = reqwest::Client::new();

        // 0. Check GET /_awanfs/notary/pubkey -> 200 JSON with configured=true and Cache-Control: no-store.
        let live_pk_resp = c
            .get(format!("http://{host}/_awanfs/notary/pubkey"))
            .send()
            .await
            .unwrap();
        assert_eq!(live_pk_resp.status(), StatusCode::OK);
        assert!(live_pk_resp
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("no-store")));
        let live_pk_bytes = live_pk_resp.bytes().await.unwrap();
        let live_pk_val: serde_json::Value = serde_json::from_slice(&live_pk_bytes).unwrap();
        assert_eq!(live_pk_val["configured"], serde_json::json!(true));
        assert_eq!(live_pk_val["key_id"], serde_json::json!(expected_key_id));
        let live_pk_path = dir.join("live-pubkey.json");
        std::fs::write(&live_pk_path, &live_pk_bytes).unwrap();

        // Create Object-Lock-enabled bucket `wormbkt`.
        let cr = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt",
            "",
            &[("x-amz-bucket-object-lock-enabled", "true")],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(cr.status(), StatusCode::OK);

        // 1a. Buffered PutObject with explicit COMPLIANCE retention.
        let retain_2035 = "2035-01-01T00:00:00Z";
        let payload_small = b"regulated financial ledger entry #1".to_vec();
        let small_md5 = md5_b64(&payload_small);
        let r_put = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/small.bin",
            "",
            &[
                ("content-md5", &small_md5),
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            payload_small.clone(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_put.status(), StatusCode::OK);
        let put_rid = r_put
            .headers()
            .get(HEADER_RECEIPT_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let put_kid = r_put
            .headers()
            .get(HEADER_KEY_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let put_alg = r_put
            .headers()
            .get(HEADER_ALG)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let put_vid = r_put
            .headers()
            .get("x-amz-version-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_eq!(put_kid, expected_key_id);
        assert_eq!(put_alg, "ed25519+ml-dsa-65");

        // Fetch detached receipt via GET ?notary-receipt and verify offline with BOTH pubkey files!
        let rec_resp = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/small.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(rec_resp.status(), StatusCode::OK);
        assert_eq!(
            rec_resp.headers().get("content-type").unwrap().to_str().unwrap(),
            "application/json"
        );
        let rec_bytes = rec_resp.bytes().await.unwrap();
        let rec_file = dir.join("small.receipt.json");
        let obj_file = dir.join("small.bin");
        std::fs::write(&rec_file, &rec_bytes).unwrap();
        std::fs::write(&obj_file, &payload_small).unwrap();
        for pk_p in [&pub_key, &live_pk_path] {
            let (code, v) = run_verify_json(&[
                "--receipt",
                rec_file.to_str().unwrap(),
                "--pubkey",
                pk_p.to_str().unwrap(),
                "--object",
                obj_file.to_str().unwrap(),
                "--bucket",
                "wormbkt",
                "--key",
                "small.bin",
                "--version-id",
                &put_vid,
                "--min-retain-until",
                retain_2035,
                "--volume-id",
                "1",
            ]);
            assert_eq!(code, Some(0), "verify-receipt failed: {v}");
            assert_eq!(v["ok"], serde_json::json!(true));
            assert_eq!(v["reason_code"], serde_json::json!("OK"));
            assert_eq!(v["receipt_id"], serde_json::json!(put_rid));
        }

        // 1b. Streamed PutObject (> 4 MiB) with COMPLIANCE retention.
        let payload_big = vec![0x5Au8; 4 * 1024 * 1024 + 137];
        let big_md5 = md5_b64(&payload_big);
        let r_big = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/big.bin",
            "",
            &[
                ("content-md5", &big_md5),
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            payload_big.clone(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_big.status(), StatusCode::OK);
        assert!(r_big.headers().contains_key(HEADER_RECEIPT_ID));
        let big_vid = r_big
            .headers()
            .get("x-amz-version-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let big_rec = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/big.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
        let big_rec_file = dir.join("big.receipt.json");
        let big_obj_file = dir.join("big.bin");
        std::fs::write(&big_rec_file, &big_rec).unwrap();
        std::fs::write(&big_obj_file, &payload_big).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            big_rec_file.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            big_obj_file.to_str().unwrap(),
            "--bucket",
            "wormbkt",
            "--key",
            "big.bin",
            "--version-id",
            &big_vid,
        ]);
        assert_eq!(code, Some(0), "streamed PUT verify failed: {v}");

        // 1c. SSE-C object WITH COMPLIANCE at PUT time -> notarized with PLAINTEXT SHA-256,
        //     and subsequent PutObjectRetention extension succeeds via Case 1 (no customer key!).
        let ssec_key = [0x77u8; 32];
        let ssec_key_b64 = b64_encode(&ssec_key);
        let (_, _, _, ssec_md5_raw) = s3_server::s3_api::compute_md5(&ssec_key);
        let ssec_md5_b64 = b64_encode(&ssec_md5_raw);
        let ssec_plain = b"secret plaintext under sse-c + compliance".to_vec();
        let ssec_body_md5 = md5_b64(&ssec_plain);
        let r_ssec = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/ssec-comp.bin",
            "",
            &[
                ("content-md5", &ssec_body_md5),
                ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
                ("x-amz-server-side-encryption-customer-key", &ssec_key_b64),
                ("x-amz-server-side-encryption-customer-key-md5", &ssec_md5_b64),
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            ssec_plain.clone(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_ssec.status(), StatusCode::OK);
        let ssec_rid1 = r_ssec
            .headers()
            .get(HEADER_RECEIPT_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let ssec_rec = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/ssec-comp.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
        let ssec_rec_file = dir.join("ssec.receipt.json");
        let ssec_obj_file = dir.join("ssec.bin");
        std::fs::write(&ssec_rec_file, &ssec_rec).unwrap();
        std::fs::write(&ssec_obj_file, &ssec_plain).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            ssec_rec_file.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            ssec_obj_file.to_str().unwrap(),
        ]);
        assert_eq!(code, Some(0), "SSE-C plaintext hash verify failed: {v}");

        // Extend SSE-C COMPLIANCE retention (Case 1 reuse without SSE-C key headers).
        let retain_2036 = "2036-06-01T00:00:00Z";
        let ext_xml = format!(
            "<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>{retain_2036}</RetainUntilDate></Retention>"
        );
        let r_ext = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/ssec-comp.bin",
            "retention",
            &[],
            ext_xml.as_bytes().to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_ext.status(), StatusCode::OK);
        let ssec_rid2 = r_ext
            .headers()
            .get(HEADER_RECEIPT_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(ssec_rid1, ssec_rid2);

        // 1d. Un-notarized SSE-C object + post-hoc PutObjectRetention to COMPLIANCE -> 400 InvalidRequest fail-closed!
        let r_ssec_un = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/ssec-unnotarized.bin",
            "",
            &[
                ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
                ("x-amz-server-side-encryption-customer-key", &ssec_key_b64),
                ("x-amz-server-side-encryption-customer-key-md5", &ssec_md5_b64),
            ],
            b"unnotarized ssec".to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_ssec_un.status(), StatusCode::OK);
        assert!(r_ssec_un.headers().get(HEADER_RECEIPT_ID).is_none());
        let r_ssec_up = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/ssec-unnotarized.bin",
            "retention",
            &[],
            ext_xml.as_bytes().to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_ssec_up.status(), StatusCode::BAD_REQUEST);
        assert!(r_ssec_up.text().await.unwrap().contains("<Code>InvalidRequest</Code>"));
        // Verify ZERO 0x200 retention update landed!
        let r_get_ret = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/ssec-unnotarized.bin",
            "retention",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_get_ret.status(), StatusCode::NOT_FOUND);

        // 2. CopyObject (small buffered AND > 4 MiB streamed) with COMPLIANCE retention.
        let r_cp = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/copied-small.bin",
            "",
            &[
                ("x-amz-copy-source", "/wormbkt/small.bin"),
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_cp.status(), StatusCode::OK);
        assert!(r_cp.headers().contains_key(HEADER_RECEIPT_ID));
        let cp_xml = r_cp.text().await.unwrap();
        assert!(cp_xml.contains("<CopyObjectResult") && !cp_xml.contains("Notary"));

        let r_cp_big = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/copied-big.bin",
            "",
            &[
                ("x-amz-copy-source", "/wormbkt/big.bin"),
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_cp_big.status(), StatusCode::OK);
        assert!(r_cp_big.headers().contains_key(HEADER_RECEIPT_ID));
        let cp_big_rec = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/copied-big.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
        let cp_big_rec_file = dir.join("cp-big.receipt.json");
        std::fs::write(&cp_big_rec_file, &cp_big_rec).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            cp_big_rec_file.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            big_obj_file.to_str().unwrap(),
            "--key",
            "copied-big.bin",
        ]);
        assert_eq!(code, Some(0), "streamed CopyObject verify failed: {v}");

        // 3. CompleteMultipartUpload + idempotent retry returns exact same x-awanfs-notary-* headers.
        let r_init = sign_request(
            &c,
            &host,
            Method::POST,
            "/wormbkt/mpu.bin",
            "uploads",
            &[
                ("x-amz-object-lock-mode", "COMPLIANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_init.status(), StatusCode::OK);
        let init_xml = r_init.text().await.unwrap();
        let uid = init_xml
            .split("<UploadId>")
            .nth(1)
            .unwrap()
            .split("</UploadId>")
            .next()
            .unwrap()
            .to_string();

        let p1 = vec![0x31u8; 5 * 1024 * 1024];
        let p2 = b"multipart-part-two!".to_vec();
        let up1 = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/mpu.bin",
            &format!("partNumber=1&uploadId={uid}"),
            &[],
            p1.clone(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        let etag1 = up1.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let up2 = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/mpu.bin",
            &format!("partNumber=2&uploadId={uid}"),
            &[],
            p2.clone(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        let etag2 = up2.headers().get("etag").unwrap().to_str().unwrap().to_string();

        let cmp_xml = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
        );
        let r_cmp1 = sign_request(
            &c,
            &host,
            Method::POST,
            "/wormbkt/mpu.bin",
            &format!("uploadId={uid}"),
            &[],
            cmp_xml.as_bytes().to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_cmp1.status(), StatusCode::OK);
        let mpu_rid1 = r_cmp1
            .headers()
            .get(HEADER_RECEIPT_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let cmp_body1 = r_cmp1.text().await.unwrap();
        assert!(cmp_body1.contains("<CompleteMultipartUploadResult") && !cmp_body1.contains("Notary"));

        // Idempotent retry MUST return exact same x-awanfs-notary-receipt-id!
        let r_cmp2 = sign_request(
            &c,
            &host,
            Method::POST,
            "/wormbkt/mpu.bin",
            &format!("uploadId={uid}"),
            &[],
            cmp_xml.as_bytes().to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_cmp2.status(), StatusCode::OK);
        assert_eq!(
            r_cmp2.headers().get(HEADER_RECEIPT_ID).unwrap().to_str().unwrap(),
            mpu_rid1
        );

        let mpu_rec = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/mpu.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
        let mpu_rec_file = dir.join("mpu.receipt.json");
        let mpu_obj_file = dir.join("mpu.bin");
        let mut mpu_plain = p1;
        mpu_plain.extend_from_slice(&p2);
        std::fs::write(&mpu_rec_file, &mpu_rec).unwrap();
        std::fs::write(&mpu_obj_file, &mpu_plain).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            mpu_rec_file.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            mpu_obj_file.to_str().unwrap(),
            "--key",
            "mpu.bin",
        ]);
        assert_eq!(code, Some(0), "multipart verify failed: {v}");

        // 4. Case 2 upgrade: un-notarized SSE-S3 object upgraded to COMPLIANCE via PutObjectRetention,
        //    plus PutObjectLegalHold ON/OFF on COMPLIANCE object.
        let sses3_plain = b"sse-s3 object upgraded to compliance".to_vec();
        let r_s3 = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/sses3.bin",
            "",
            &[("x-amz-server-side-encryption", "AES256")],
            sses3_plain.clone(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_s3.status(), StatusCode::OK);
        assert!(r_s3.headers().get(HEADER_RECEIPT_ID).is_none());

        let r_up_s3 = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/sses3.bin",
            "retention",
            &[],
            ext_xml.as_bytes().to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_up_s3.status(), StatusCode::OK);
        let s3_rid_ret = r_up_s3
            .headers()
            .get(HEADER_RECEIPT_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();

        // Legal hold ON -> emits updated receipt with legal_hold=true.
        let r_lh_on = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/sses3.bin",
            "legal-hold",
            &[],
            b"<LegalHold><Status>ON</Status></LegalHold>".to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_lh_on.status(), StatusCode::OK);
        let s3_rid_lh = r_lh_on
            .headers()
            .get(HEADER_RECEIPT_ID)
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(s3_rid_ret, s3_rid_lh);
        let lh_rec_bytes = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/sses3.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
        let lh_parsed: NotaryReceipt = serde_json::from_slice(&lh_rec_bytes).unwrap();
        assert!(lh_parsed.object.as_ref().unwrap().legal_hold);
        let s3_rec_file = dir.join("sses3.receipt.json");
        let s3_obj_file = dir.join("sses3.bin");
        std::fs::write(&s3_rec_file, &lh_rec_bytes).unwrap();
        std::fs::write(&s3_obj_file, &sses3_plain).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            s3_rec_file.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            s3_obj_file.to_str().unwrap(),
        ]);
        assert_eq!(code, Some(0), "SSE-S3 Case 2 + LegalHold verify failed: {v}");

        // 5. GOVERNANCE & unlocked objects emit ZERO notary headers and GET ?notary-receipt -> 404 NoSuchNotaryReceipt.
        let gov_md5 = md5_b64(b"gov only");
        let r_gov = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt/gov.bin",
            "",
            &[
                ("content-md5", &gov_md5),
                ("x-amz-object-lock-mode", "GOVERNANCE"),
                ("x-amz-object-lock-retain-until-date", retain_2035),
            ],
            b"gov only".to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_gov.status(), StatusCode::OK);
        assert!(r_gov.headers().get(HEADER_RECEIPT_ID).is_none());
        let r_gov_nr = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/gov.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_gov_nr.status(), StatusCode::NOT_FOUND);
        assert!(r_gov_nr.text().await.unwrap().contains("<Code>NoSuchNotaryReceipt</Code>"));

        // 6. Authz, missing key/version, delete-marker, and non-GET negative controls on ?notary-receipt.
        // Unauthenticated -> 403
        let r_anon = c
            .get(format!("http://{host}/wormbkt/small.bin?notary-receipt"))
            .send()
            .await
            .unwrap();
        assert_eq!(r_anon.status(), StatusCode::FORBIDDEN);
        // Denied IAM user -> 403
        let r_denied = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/small.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            DENIED_AK,
            DENIED_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_denied.status(), StatusCode::FORBIDDEN);
        // GetObject-only user -> 200 without versionId, 403 AccessDenied WITH versionId (requires s3:GetObjectVersion)
        let r_go_ok = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/small.bin",
            "notary-receipt",
            &[],
            Vec::new(),
            GET_OBJ_ONLY_AK,
            GET_OBJ_ONLY_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_go_ok.status(), StatusCode::OK);
        let r_go_ver_denied = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/small.bin",
            &format!("notary-receipt&versionId={put_vid}"),
            &[],
            Vec::new(),
            GET_OBJ_ONLY_AK,
            GET_OBJ_ONLY_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_go_ver_denied.status(), StatusCode::FORBIDDEN);
        assert!(r_go_ver_denied.text().await.unwrap().contains("<Code>AccessDenied</Code>"));
        // Missing key -> 404 NoSuchKey
        let r_nokey = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/does-not-exist",
            "notary-receipt",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_nokey.status(), StatusCode::NOT_FOUND);
        assert!(r_nokey.text().await.unwrap().contains("<Code>NoSuchKey</Code>"));
        // Missing version -> 404 NoSuchVersion
        let r_nover = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/small.bin",
            "notary-receipt&versionId=0000000000000001",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_nover.status(), StatusCode::NOT_FOUND);
        assert!(r_nover.text().await.unwrap().contains("<Code>NoSuchVersion</Code>"));
        // Delete marker target -> 405 MethodNotAllowed with x-amz-delete-marker: true
        let r_del = sign_request(
            &c,
            &host,
            Method::DELETE,
            "/wormbkt/small.bin",
            "",
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_del.status(), StatusCode::NO_CONTENT);
        let dm_vid = r_del
            .headers()
            .get("x-amz-version-id")
            .unwrap()
            .to_str()
            .unwrap()
            .to_string();
        let r_dm_nr = sign_request(
            &c,
            &host,
            Method::GET,
            "/wormbkt/small.bin",
            &format!("notary-receipt&versionId={dm_vid}"),
            &[],
            Vec::new(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_dm_nr.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(
            r_dm_nr.headers().get("x-amz-delete-marker").unwrap().to_str().unwrap(),
            "true"
        );
        // Non-GET ?notary-receipt -> 405 MethodNotAllowed
        for method in [Method::POST, Method::PUT, Method::DELETE, Method::HEAD] {
            let r = sign_request(
                &c,
                &host,
                method.clone(),
                "/wormbkt/small.bin",
                "notary-receipt",
                &[],
                Vec::new(),
                ROOT_AK,
                ROOT_SK,
            )
            .send()
            .await
            .unwrap();
            assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED, "{method}");
        }

        // 7. Bucket default COMPLIANCE retention + PostObject journey.
        let lock_cfg_xml = "<ObjectLockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>30</Days></DefaultRetention></Rule></ObjectLockConfiguration>";
        let r_lcfg = sign_request(
            &c,
            &host,
            Method::PUT,
            "/wormbkt",
            "object-lock",
            &[],
            lock_cfg_xml.as_bytes().to_vec(),
            ROOT_AK,
            ROOT_SK,
        )
        .send()
        .await
        .unwrap();
        assert_eq!(r_lcfg.status(), StatusCode::OK);

        // Shut down & restart with allow_anonymous for quick unsigned PostObject + restart persistence check!
        handle.shutdown();
        let mut state2 = S3ServiceState::try_with_data_dir(&data_dir).unwrap();
        state2.set_notary(Arc::new(WormNotary::open(&data_dir, Arc::clone(&signer)).unwrap()));
        let state2 = Arc::new(state2);
        let handle2 = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state2))
            .await
            .unwrap();
        let host2 = handle2.local_addr.to_string();

        // After restart, explicit ?versionId=<put_vid>&notary-receipt returns exact stored bytes!
        let restarted = c
            .get(format!("http://{host2}/wormbkt/small.bin?notary-receipt&versionId={put_vid}"))
            .send()
            .await
            .unwrap();
        assert_eq!(restarted.status(), StatusCode::OK);
        assert_eq!(restarted.bytes().await.unwrap(), rec_bytes);

        // Delete .latest hint on ssec-comp.bin -> fallback scan returns the extended receipt ssec_rid2!
        let b_id = state2.engine.read().lookup_bucket("wormbkt").unwrap();
        let ssec_cur = state2.versions.read().current(b_id, "ssec-comp.bin").unwrap();
        let latest_path = state2
            .notary
            .as_ref()
            .unwrap()
            .latest_hint_path(b_id, "ssec-comp.bin", ssec_cur.id());
        std::fs::remove_file(&latest_path).unwrap();
        let fb_bytes = c
            .get(format!("http://{host2}/wormbkt/ssec-comp.bin?notary-receipt"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let fb_rec: NotaryReceipt = serde_json::from_slice(&fb_bytes).unwrap();
        assert_eq!(fb_rec.receipt_id, ssec_rid2);

        // PostObject into default-COMPLIANCE bucket emits x-awanfs-notary-* headers!
        let boundary = "----awanfs-notary-post-boundary";
        let post_payload = b"hello from PostObject default COMPLIANCE";
        let mut post_ck = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Sha256);
        post_ck.update(post_payload);
        let post_sha256_b64 = post_ck.finish_base64();
        let mut form_body = Vec::new();
        form_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\npost-obj.bin\r\n").as_bytes(),
        );
        form_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"x-amz-checksum-sha256\"\r\n\r\n{post_sha256_b64}\r\n").as_bytes(),
        );
        form_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"post-obj.bin\"\r\n\r\n").as_bytes(),
        );
        form_body.extend_from_slice(post_payload);
        form_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let r_post = c
            .post(format!("http://{host2}/wormbkt"))
            .header(
                "content-type",
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(form_body)
            .send()
            .await
            .unwrap();
        assert_eq!(r_post.status(), StatusCode::NO_CONTENT);
        assert!(r_post.headers().contains_key(HEADER_RECEIPT_ID));
        let post_rec = c
            .get(format!("http://{host2}/wormbkt/post-obj.bin?notary-receipt"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let post_rec_file = dir.join("post.receipt.json");
        let post_obj_file = dir.join("post.bin");
        std::fs::write(&post_rec_file, &post_rec).unwrap();
        std::fs::write(&post_obj_file, post_payload).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            post_rec_file.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            post_obj_file.to_str().unwrap(),
            "--key",
            "post-obj.bin",
        ]);
        assert_eq!(code, Some(0), "PostObject verify failed: {v}");

        handle2.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn clock_guard_frozen_refuses_compliance_writes_including_mid_stream() {
        let dir = temp_dir("clock_frozen");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");
        assert_eq!(run_keygen(&priv_key, &pub_key, false).status.code(), Some(0));

        let base_ns = 1_800_000_000u64 * 1_000_000_000;
        let clock = Arc::new(ManualClock::new(base_ns));
        let signer = Arc::new(NotarySigner::from_file(&priv_key).unwrap());
        let notary = Arc::new(WormNotary::open(&data_dir, signer).unwrap());

        let mut state =
            S3ServiceState::try_with_data_dir_and_clock(&data_dir, Arc::clone(&clock) as Arc<dyn Clock>)
                .unwrap();
        state.set_notary(notary);
        let state = Arc::new(state);
        let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let base = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        // Create Object-Lock bucket, seed one unlocked object, one COMPLIANCE object (for LegalHold),
        // and one staged COMPLIANCE multipart upload BEFORE freezing.
        assert_eq!(
            c.put(format!("{base}/freezebkt"))
                .header("x-amz-bucket-object-lock-enabled", "true")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{base}/freezebkt/seed"))
                .body("seed-bytes")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            c.put(format!("{base}/freezebkt/comp-existing"))
                .header("content-md5", md5_b64(b"existing-compliance"))
                .header("x-amz-object-lock-mode", "COMPLIANCE")
                .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
                .body("existing-compliance")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let init_xml = c
            .post(format!("{base}/freezebkt/blocked-mpu?uploads"))
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let freeze_uid = init_xml
            .split("<UploadId>")
            .nth(1)
            .unwrap()
            .split("</UploadId>")
            .next()
            .unwrap()
            .to_string();
        let p_resp = c
            .put(format!("{base}/freezebkt/blocked-mpu?partNumber=1&uploadId={freeze_uid}"))
            .body("single-part-body")
            .send()
            .await
            .unwrap();
        assert_eq!(p_resp.status(), StatusCode::OK);
        let p_etag = p_resp.headers().get("etag").unwrap().to_str().unwrap().to_string();
        // Configure default COMPLIANCE retention on bucket for PostObject test.
        let def_xml = "<ObjectLockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>30</Days></DefaultRetention></Rule></ObjectLockConfiguration>";
        assert_eq!(
            c.put(format!("{base}/freezebkt?object-lock"))
                .body(def_xml)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Freeze ClockGuard by jumping wall clock forward +7200s without advancing monotonic time.
        clock.set_wall_only(base_ns + 7_200 * 1_000_000_000);
        assert!(state.sample_clock().1, "ClockGuard must be frozen");

        // 1. Buffered PutObject with COMPLIANCE -> 503 ClockGuardFrozen, zero object written.
        let r_put = c
            .put(format!("{base}/freezebkt/blocked-put"))
            .header("content-md5", md5_b64(b"must not persist"))
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .body("must not persist")
            .send()
            .await
            .unwrap();
        assert_eq!(r_put.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r_put.text().await.unwrap().contains("<Code>ClockGuardFrozen</Code>"));
        assert_eq!(
            c.head(format!("{base}/freezebkt/blocked-put")).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );

        // 2. CopyObject with COMPLIANCE -> 503 ClockGuardFrozen.
        let r_cp = c
            .put(format!("{base}/freezebkt/blocked-copy"))
            .header("x-amz-copy-source", "/freezebkt/seed")
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .send()
            .await
            .unwrap();
        assert_eq!(r_cp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r_cp.text().await.unwrap().contains("<Code>ClockGuardFrozen</Code>"));
        assert_eq!(
            c.head(format!("{base}/freezebkt/blocked-copy")).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );

        // 3. PutObjectRetention to COMPLIANCE -> 503 ClockGuardFrozen.
        let r_ret = c
            .put(format!("{base}/freezebkt/seed?retention"))
            .body("<Retention><Mode>COMPLIANCE</Mode><RetainUntilDate>2035-01-01T00:00:00Z</RetainUntilDate></Retention>")
            .send()
            .await
            .unwrap();
        assert_eq!(r_ret.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r_ret.text().await.unwrap().contains("<Code>ClockGuardFrozen</Code>"));

        // 3b. PutObjectLegalHold on existing COMPLIANCE object -> 503 ClockGuardFrozen.
        let r_lh = c
            .put(format!("{base}/freezebkt/comp-existing?legal-hold"))
            .body("<LegalHold><Status>ON</Status></LegalHold>")
            .send()
            .await
            .unwrap();
        assert_eq!(r_lh.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r_lh.text().await.unwrap().contains("<Code>ClockGuardFrozen</Code>"));

        // 3c. CompleteMultipartUpload with COMPLIANCE -> 503 ClockGuardFrozen, zero object committed.
        let cmp_xml = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{p_etag}</ETag></Part></CompleteMultipartUpload>"
        );
        let r_mpu = c
            .post(format!("{base}/freezebkt/blocked-mpu?uploadId={freeze_uid}"))
            .body(cmp_xml)
            .send()
            .await
            .unwrap();
        assert_eq!(r_mpu.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r_mpu.text().await.unwrap().contains("<Code>ClockGuardFrozen</Code>"));
        assert_eq!(
            c.head(format!("{base}/freezebkt/blocked-mpu")).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );

        // 3d. PostObject on default-COMPLIANCE bucket -> 503 ClockGuardFrozen, zero object committed.
        let boundary = "----freeze-post-boundary";
        let post_payload = b"blocked post payload";
        let mut post_ck = s3_server::checksum::Checksum::new(s3_server::checksum::ChecksumAlgorithm::Sha256);
        post_ck.update(post_payload);
        let post_sha256_b64 = post_ck.finish_base64();
        let mut form_body = Vec::new();
        form_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nblocked-post\r\n").as_bytes(),
        );
        form_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"x-amz-checksum-sha256\"\r\n\r\n{post_sha256_b64}\r\n").as_bytes(),
        );
        form_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"blocked-post\"\r\n\r\n").as_bytes(),
        );
        form_body.extend_from_slice(post_payload);
        form_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let r_post = c
            .post(format!("{base}/freezebkt"))
            .header("content-type", format!("multipart/form-data; boundary={boundary}"))
            .body(form_body)
            .send()
            .await
            .unwrap();
        assert_eq!(r_post.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(r_post.text().await.unwrap().contains("<Code>ClockGuardFrozen</Code>"));
        assert_eq!(
            c.head(format!("{base}/freezebkt/blocked-post")).send().await.unwrap().status(),
            StatusCode::NOT_FOUND
        );

        // 4. Mid-stream ClockGuard freeze during > 4 MiB streamed PutObject:
        //    Reset clock first so request passes pre-write check, then freeze halfway through streaming!
        state.clock_guard.reset(&*clock).unwrap();
        assert!(!state.sample_clock().1);

        let part_a = vec![0x11u8; 2 * 1024 * 1024];
        let part_b = vec![0x22u8; 2 * 1024 * 1024 + 512];
        let mut full_mid = Vec::with_capacity(part_a.len() + part_b.len());
        full_mid.extend_from_slice(&part_a);
        full_mid.extend_from_slice(&part_b);
        let mid_md5 = md5_b64(&full_mid);
        let total_len: usize = full_mid.len();
        let frozen_wall = clock.now_ns() + 7_200 * 1_000_000_000;
        let mut raw = tokio::net::TcpStream::connect(handle.local_addr).await.unwrap();
        let req_hdrs = format!(
            "PUT /freezebkt/midstream-frozen HTTP/1.1\r\n\
             Host: {}\r\n\
             Content-Length: {}\r\n\
             Content-MD5: {}\r\n\
             x-amz-object-lock-mode: COMPLIANCE\r\n\
             x-amz-object-lock-retain-until-date: 2035-01-01T00:00:00Z\r\n\
             Connection: close\r\n\r\n",
            handle.local_addr, total_len, mid_md5
        );
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        raw.write_all(req_hdrs.as_bytes()).await.unwrap();
        // Send first 2 MiB so the server enters the streamed PUT pipeline, then freeze the clock mid-stream!
        raw.write_all(&part_a).await.unwrap();
        raw.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        clock.set_wall_only(frozen_wall);
        raw.write_all(&part_b).await.unwrap();
        raw.flush().await.unwrap();
        let mut mid_resp = String::new();
        raw.read_to_string(&mut mid_resp).await.unwrap();
        assert!(
            mid_resp.starts_with("HTTP/1.1 503 Service Unavailable"),
            "expected 503 for mid-stream freeze, got: {mid_resp}"
        );
        assert!(
            mid_resp.contains("<Code>ClockGuardFrozen</Code>"),
            "expected ClockGuardFrozen XML, got: {mid_resp}"
        );
        assert_eq!(
            c.head(format!("{base}/freezebkt/midstream-frozen"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND,
            "mid-stream frozen PUT must NOT commit object"
        );

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn post_commit_receipt_failure_marks_volume_unattested_and_refuses_sealed_root() {
        let dir = temp_dir("post_commit_fault");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");
        assert_eq!(run_keygen(&priv_key, &pub_key, false).status.code(), Some(0));

        let signer = Arc::new(NotarySigner::from_file(&priv_key).unwrap());
        let notary = Arc::new(WormNotary::open(&data_dir, signer).unwrap());

        let mut state = S3ServiceState::try_with_data_dir(&data_dir).unwrap();
        state.set_notary(Arc::clone(&notary));
        let state = Arc::new(state);
        let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let base = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(
            c.put(format!("{base}/faultbkt"))
                .header("x-amz-bucket-object-lock-enabled", "true")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Inject ENOSPC failure on next detached receipt write.
        notary.set_fail_next_write(true);
        let r = c
            .put(format!("{base}/faultbkt/unattested"))
            .header("content-md5", md5_b64(b"committed needle but receipt failed"))
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .body("committed needle but receipt failed")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(r.text().await.unwrap().contains("<Code>InternalError</Code>"));
        assert_eq!(state.metrics.notary_unattested_compliance_total(), 1);
        assert!(notary.is_volume_unattested(1));

        // Rolling volume 1 must refuse to emit sealed_volume_root because volume 1 is unattested!
        let _ = state.perform_online_compaction().await;
        assert!(
            !notary.volume_root_receipt_path(1).exists(),
            "sealed_volume_root MUST be refused for a volume with unattested COMPLIANCE writes"
        );

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn volume_rollover_emits_rfc6962_sealed_volume_root_and_backfills_after_freeze() {
        let dir = temp_dir("volume_root");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");
        assert_eq!(run_keygen(&priv_key, &pub_key, false).status.code(), Some(0));

        let base_ns = 1_800_000_000u64 * 1_000_000_000;
        let clock = Arc::new(ManualClock::new(base_ns));
        let signer = Arc::new(NotarySigner::from_file(&priv_key).unwrap());
        let notary = Arc::new(WormNotary::open(&data_dir, signer).unwrap());

        let mut state =
            S3ServiceState::try_with_data_dir_and_clock(&data_dir, Arc::clone(&clock) as Arc<dyn Clock>)
                .unwrap();
        state.set_notary(Arc::clone(&notary));
        let state = Arc::new(state);
        let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let base = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(
            c.put(format!("{base}/volbkt"))
                .header("x-amz-bucket-object-lock-enabled", "true")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Write 3 (odd non-power-of-two!) COMPLIANCE objects to volume 1.
        let mut rids_raw: Vec<[u8; 32]> = Vec::new();
        for i in 1..=3 {
            let body = format!("volume 1 compliance payload #{i}");
            let r = c
                .put(format!("{base}/volbkt/doc-{i}"))
                .header("content-md5", md5_b64(body.as_bytes()))
                .header("x-amz-object-lock-mode", "COMPLIANCE")
                .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK);
            let rid = r.headers().get(HEADER_RECEIPT_ID).unwrap().to_str().unwrap();
            let raw: [u8; 32] = decode_hex_lower_exact(rid, 32).unwrap().try_into().unwrap();
            rids_raw.push(raw);
        }

        // Roll volume 1 + compact -> sealed_volume_root volume_0001.receipt.json MUST be emitted
        // before compaction unlinks volume_0001.dat and remain intact afterward!
        let _report = state.perform_online_compaction().await.unwrap();
        let root1_path = notary.volume_root_receipt_path(1);
        for _ in 0..50 {
            if root1_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(root1_path.exists(), "volume_0001.receipt.json must exist after rollover");

        let root1_rec: NotaryReceipt =
            serde_json::from_slice(&std::fs::read(&root1_path).unwrap()).unwrap();
        let sv = root1_rec.sealed_volume.as_ref().unwrap();
        assert_eq!(sv.volume_id, 1);
        assert_eq!(sv.receipt_count, 3);
        let expected_merkle = hex_lower(&rfc6962_merkle_root(&rids_raw).unwrap());
        assert_eq!(sv.merkle_root_sha256, expected_merkle);

        // Offline CLI verification of volume_0001.receipt.json -> exit 0!
        let (code, v) = run_verify_json(&[
            "--receipt",
            root1_path.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--volume-id",
            "1",
        ]);
        assert_eq!(code, Some(0), "sealed_volume_root verify failed: {v}");
        assert_eq!(v["reason_code"], serde_json::json!("OK"));

        // Passing object-only flags (--bucket) with sealed_volume_root -> exit 2 ERR_CLI_ARGS!
        let (code, v) = run_verify_json(&[
            "--receipt",
            root1_path.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--bucket",
            "volbkt",
        ]);
        assert_eq!(code, Some(2));
        assert_eq!(v["reason_code"], serde_json::json!("ERR_CLI_ARGS"));

        // Now write 1 COMPLIANCE object to volume 2, freeze ClockGuard, roll volume 2:
        // root must be deferred (pending_volume_roots >= 1), then backfilled after clock recovery!
        let r_v2 = c
            .put(format!("{base}/volbkt/doc-v2"))
            .header("content-md5", md5_b64(b"volume 2 compliance payload"))
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .body("volume 2 compliance payload")
            .send()
            .await
            .unwrap();
        assert_eq!(r_v2.status(), StatusCode::OK);

        clock.set_wall_only(base_ns + 7_200 * 1_000_000_000);
        assert!(state.sample_clock().1);
        let _ = state.perform_online_compaction().await;

        let root2_path = notary.volume_root_receipt_path(2);
        assert!(
            !root2_path.exists(),
            "volume_0002.receipt.json must NOT be signed while ClockGuard is frozen"
        );
        assert!(
            state.metrics.notary_pending_volume_roots() >= 1,
            "awanfs_notary_pending_volume_roots must be >= 1 while deferred"
        );

        // Recover clock and backfill pending volume roots!
        state.clock_guard.reset(&*clock).unwrap();
        state.flush_pending_notary_volume_roots().await;
        assert!(root2_path.exists(), "volume_0002.receipt.json must backfill after recovery");
        assert_eq!(state.metrics.notary_pending_volume_roots(), 0);
        let (code, v) = run_verify_json(&[
            "--receipt",
            root2_path.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--volume-id",
            "2",
        ]);
        assert_eq!(code, Some(0), "backfilled volume 2 root verify failed: {v}");

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn verify_receipt_cli_all_negative_controls() {
        let dir = temp_dir("cli_neg");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");
        let other_priv = dir.join("other.key.json");
        let other_pub = dir.join("other.pub.json");
        assert_eq!(run_keygen(&priv_key, &pub_key, false).status.code(), Some(0));
        assert_eq!(run_keygen(&other_priv, &other_pub, false).status.code(), Some(0));

        let signer = Arc::new(NotarySigner::from_file(&priv_key).unwrap());
        let notary = Arc::new(WormNotary::open(&data_dir, signer).unwrap());
        let mut state = S3ServiceState::try_with_data_dir(&data_dir).unwrap();
        state.set_notary(Arc::clone(&notary));
        let state = Arc::new(state);
        let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let base = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(
            c.put(format!("{base}/negbkt"))
                .header("x-amz-bucket-object-lock-enabled", "true")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
        let payload = b"immutable payload bytes";
        let r = c
            .put(format!("{base}/negbkt/item.dat"))
            .header("content-md5", md5_b64(payload))
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .body(payload.as_slice())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let rec_bytes = c
            .get(format!("{base}/negbkt/item.dat?notary-receipt"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let rec_path = dir.join("good.receipt.json");
        let obj_path = dir.join("good.dat");
        let bad_obj_path = dir.join("bad.dat");
        std::fs::write(&rec_path, &rec_bytes).unwrap();
        std::fs::write(&obj_path, payload).unwrap();
        std::fs::write(&bad_obj_path, b"tampered payload bytes!").unwrap();
        let good: NotaryReceipt = serde_json::from_slice(&rec_bytes).unwrap();

        // 1. 1-bit flip in Ed25519 signature -> exit 1 ERR_ED25519_INVALID
        let mut bad_ed = good.clone();
        let mut ed_raw = b64_decode_strict(&bad_ed.signatures.ed25519_b64).unwrap();
        ed_raw[0] ^= 0x01;
        bad_ed.signatures.ed25519_b64 = b64_encode(&ed_raw);
        let p = dir.join("bad_ed.json");
        std::fs::write(&p, serde_json::to_vec(&bad_ed).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // 2. 1-bit flip in ML-DSA-65 signature -> exit 1 ERR_MLDSA65_INVALID
        let mut bad_ml = good.clone();
        let mut ml_raw = b64_decode_strict(&bad_ml.signatures.mldsa65_b64).unwrap();
        ml_raw[0] ^= 0x01;
        bad_ml.signatures.mldsa65_b64 = b64_encode(&ml_raw);
        let p = dir.join("bad_ml.json");
        std::fs::write(&p, serde_json::to_vec(&bad_ml).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_MLDSA65_INVALID")));

        // 3. Tampered receipt_id -> exit 1 ERR_RECEIPT_ID_MISMATCH
        let mut bad_rid = good.clone();
        bad_rid.receipt_id = "f".repeat(64);
        let p = dir.join("bad_rid.json");
        std::fs::write(&p, serde_json::to_vec(&bad_rid).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_RECEIPT_ID_MISMATCH")));

        // 4. Wrong pubkey & {"configured":false} -> exit 1 ERR_PUBKEY_MISMATCH
        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", other_pub.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_PUBKEY_MISMATCH")));
        let unconf_pk = dir.join("unconf.json");
        std::fs::write(&unconf_pk, br#"{"configured":false}"#).unwrap();
        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", unconf_pk.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_PUBKEY_MISMATCH")));

        // 5. Unknown field in JSON -> exit 1 ERR_RECEIPT_SCHEMA
        let mut extra: serde_json::Value = serde_json::from_slice(&rec_bytes).unwrap();
        extra["extra"] = serde_json::json!("bad");
        let p = dir.join("bad_schema.json");
        std::fs::write(&p, serde_json::to_vec(&extra).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_RECEIPT_SCHEMA")));

        // 5b. 1-bit mutations inside signed object_compliance JSON fields:
        // - retain_until_ns mutated without matching ISO 8601 -> ERR_RECEIPT_SCHEMA
        let mut mut_ret_mismatch = good.clone();
        mut_ret_mismatch.object.as_mut().unwrap().retain_until_ns += 1_000_000_000;
        let p = dir.join("mut_ret_mismatch.json");
        std::fs::write(&p, serde_json::to_vec(&mut_ret_mismatch).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_RECEIPT_SCHEMA")));

        // - retain_until_ns AND retain_until_iso8601 both shifted +1s -> ERR_ED25519_INVALID
        let mut mut_ret_both = good.clone();
        mut_ret_both.object.as_mut().unwrap().retain_until_ns += 1_000_000_000;
        mut_ret_both.object.as_mut().unwrap().retain_until_iso8601 = "2035-01-01T00:00:01Z".to_string();
        let p = dir.join("mut_ret_both.json");
        std::fs::write(&p, serde_json::to_vec(&mut_ret_both).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - object.bucket mutated -> ERR_ED25519_INVALID
        let mut mut_bkt = good.clone();
        mut_bkt.object.as_mut().unwrap().bucket = "other-bkt".to_string();
        let p = dir.join("mut_bkt.json");
        std::fs::write(&p, serde_json::to_vec(&mut_bkt).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - object.key mutated -> ERR_ED25519_INVALID
        let mut mut_key = good.clone();
        mut_key.object.as_mut().unwrap().key = "item2.dat".to_string();
        let p = dir.join("mut_key.json");
        std::fs::write(&p, serde_json::to_vec(&mut_key).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - forged object.version_id string not matching version_id_u64 -> ERR_RECEIPT_SCHEMA
        let mut mut_vid = good.clone();
        mut_vid.object.as_mut().unwrap().version_id = "forged-version-id".to_string();
        let p = dir.join("mut_vid.json");
        std::fs::write(&p, serde_json::to_vec(&mut_vid).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_RECEIPT_SCHEMA")));

        // 5c. 1-bit mutations on a real sealed_volume_root receipt:
        let _ = state.perform_online_compaction().await.unwrap();
        let vol1_root_path = notary.volume_root_receipt_path(1);
        for _ in 0..50 {
            if vol1_root_path.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(vol1_root_path.exists(), "volume_0001.receipt.json must exist");
        let vol_good: NotaryReceipt =
            serde_json::from_slice(&std::fs::read(&vol1_root_path).unwrap()).unwrap();

        // - merkle_root_sha256 mutated -> ERR_ED25519_INVALID
        let mut v_mut_merkle = vol_good.clone();
        let mut mbytes = decode_hex_lower_exact(&v_mut_merkle.sealed_volume.as_ref().unwrap().merkle_root_sha256, 32).unwrap();
        mbytes[0] ^= 0x01;
        v_mut_merkle.sealed_volume.as_mut().unwrap().merkle_root_sha256 = hex_lower(&mbytes);
        let p = dir.join("vol_mut_merkle.json");
        std::fs::write(&p, serde_json::to_vec(&v_mut_merkle).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - volume_committed_end mutated -> ERR_ED25519_INVALID
        let mut v_mut_end = vol_good.clone();
        v_mut_end.sealed_volume.as_mut().unwrap().volume_committed_end ^= 1;
        let p = dir.join("vol_mut_end.json");
        std::fs::write(&p, serde_json::to_vec(&v_mut_end).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - receipt_count mutated -> ERR_ED25519_INVALID
        let mut v_mut_cnt = vol_good.clone();
        v_mut_cnt.sealed_volume.as_mut().unwrap().receipt_count += 1;
        let p = dir.join("vol_mut_cnt.json");
        std::fs::write(&p, serde_json::to_vec(&v_mut_cnt).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - Ed25519 signature bit flip on sealed_volume_root -> ERR_ED25519_INVALID
        let mut v_bad_ed = vol_good.clone();
        let mut ved = b64_decode_strict(&v_bad_ed.signatures.ed25519_b64).unwrap();
        ved[0] ^= 0x01;
        v_bad_ed.signatures.ed25519_b64 = b64_encode(&ved);
        let p = dir.join("vol_bad_ed.json");
        std::fs::write(&p, serde_json::to_vec(&v_bad_ed).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_ED25519_INVALID")));

        // - ML-DSA-65 signature bit flip on sealed_volume_root -> ERR_MLDSA65_INVALID
        let mut v_bad_ml = vol_good.clone();
        let mut vml = b64_decode_strict(&v_bad_ml.signatures.mldsa65_b64).unwrap();
        vml[0] ^= 0x01;
        v_bad_ml.signatures.mldsa65_b64 = b64_encode(&vml);
        let p = dir.join("vol_bad_ml.json");
        std::fs::write(&p, serde_json::to_vec(&v_bad_ml).unwrap()).unwrap();
        let (code, v) = run_verify_json(&["--receipt", p.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_MLDSA65_INVALID")));

        // 5d. Validly-signed synthetic receipt with clock_checkpoint_anchor.frozen = true -> ERR_CLOCK_FROZEN!
        {
            let pkf: s3_server::notary::NotaryPrivateKeyFile =
                serde_json::from_slice(&std::fs::read(&priv_key).unwrap()).unwrap();
            let ed_seed = b64_decode_strict(&pkf.ed25519_seed_b64).unwrap();
            let ml_seed = b64_decode_strict(&pkf.mldsa65_seed_b64).unwrap();
            let ed_kp = ring::signature::Ed25519KeyPair::from_seed_unchecked(&ed_seed).unwrap();
            let ml_seed_arr = ml_dsa::B32::try_from(ml_seed.as_slice()).unwrap();
            let ml_sk = ml_dsa::ExpandedSigningKey::<ml_dsa::MlDsa65>::from_seed(&ml_seed_arr);

            let mut frozen_rec = good.clone();
            frozen_rec.clock_checkpoint_anchor.frozen = true;
            let preimage = s3_server::notary::encode_object_preimage(
                frozen_rec.schema_version,
                &frozen_rec.key_id,
                frozen_rec.issued_at_wall_ns,
                frozen_rec.object.as_ref().unwrap(),
                &frozen_rec.clock_checkpoint_anchor,
            )
            .unwrap();
            frozen_rec.receipt_id = sha256_hex(&preimage);
            let mut ed_msg = Vec::with_capacity(s3_server::notary::ED25519_SIG_DOMAIN_SEP.len() + preimage.len());
            ed_msg.extend_from_slice(s3_server::notary::ED25519_SIG_DOMAIN_SEP);
            ed_msg.extend_from_slice(&preimage);
            let ed_sig = ed_kp.sign(&ed_msg);
            let ml_sig = ml_sk
                .sign_deterministic(&preimage, s3_server::notary::MLDSA65_CTX)
                .unwrap();
            frozen_rec.signatures.ed25519_b64 = b64_encode(ed_sig.as_ref());
            frozen_rec.signatures.mldsa65_b64 = b64_encode(ml_sig.encode().as_slice());

            let p = dir.join("frozen_valid_sig.json");
            std::fs::write(&p, serde_json::to_vec(&frozen_rec).unwrap()).unwrap();
            let (code, v) = run_verify_json(&[
                "--receipt",
                p.to_str().unwrap(),
                "--pubkey",
                pub_key.to_str().unwrap(),
            ]);
            assert_eq!(
                (code, v["reason_code"].as_str()),
                (Some(1), Some("ERR_CLOCK_FROZEN")),
                "validly-signed receipt with frozen=true must fail with ERR_CLOCK_FROZEN: {v}"
            );
        }

        // 6. Claim assertion mismatches -> exact ERR_*
        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap(), "--object", bad_obj_path.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_PAYLOAD_SHA256_MISMATCH")));

        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap(), "--min-retain-until", "2099-01-01T00:00:00Z"]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_RETENTION_TOO_SHORT")));

        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap(), "--bucket", "wrong"]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_BUCKET_MISMATCH")));

        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap(), "--key", "wrong"]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_KEY_MISMATCH")));

        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap(), "--version-id", "0000000000000001"]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_VERSION_MISMATCH")));

        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap(), "--volume-id", "999"]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(1), Some("ERR_VOLUME_MISMATCH")));

        // 7. Missing file -> exit 2 ERR_IO; invalid CLI args -> exit 2 ERR_CLI_ARGS
        let (code, v) = run_verify_json(&["--receipt", dir.join("missing.json").to_str().unwrap(), "--pubkey", pub_key.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(2), Some("ERR_IO")));

        let (code, v) = run_verify_json(&["--receipt", rec_path.to_str().unwrap()]);
        assert_eq!((code, v["reason_code"].as_str()), (Some(2), Some("ERR_CLI_ARGS")));

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn complete_multipart_upload_retry_after_receipt_enospc_lazily_issues_receipt() {
        let dir = temp_dir("mpu_enospc_retry");
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let priv_key = dir.join("notary.key.json");
        let pub_key = dir.join("notary.pub.json");
        assert_eq!(run_keygen(&priv_key, &pub_key, false).status.code(), Some(0));

        let signer = Arc::new(NotarySigner::from_file(&priv_key).unwrap());
        let notary = Arc::new(WormNotary::open(&data_dir, signer).unwrap());
        let mut state = S3ServiceState::try_with_data_dir(&data_dir).unwrap();
        state.set_notary(Arc::clone(&notary));
        let state = Arc::new(state);
        let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
            .await
            .unwrap();
        let base = format!("http://{}", handle.local_addr);
        let c = reqwest::Client::new();

        assert_eq!(
            c.put(format!("{base}/mpuretry"))
                .header("x-amz-bucket-object-lock-enabled", "true")
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        let init_xml = c
            .post(format!("{base}/mpuretry/retry.bin?uploads"))
            .header("x-amz-object-lock-mode", "COMPLIANCE")
            .header("x-amz-object-lock-retain-until-date", "2035-01-01T00:00:00Z")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let uid = init_xml
            .split("<UploadId>")
            .nth(1)
            .unwrap()
            .split("</UploadId>")
            .next()
            .unwrap()
            .to_string();

        let body = b"multipart payload surviving post-commit receipt retry".to_vec();
        let p1 = c
            .put(format!("{base}/mpuretry/retry.bin?partNumber=1&uploadId={uid}"))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(p1.status(), StatusCode::OK);
        let etag1 = p1.headers().get("etag").unwrap().to_str().unwrap().to_string();
        let cmp_xml = format!(
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part></CompleteMultipartUpload>"
        );

        // 1. First CompleteMultipartUpload suffers post-commit ENOSPC on receipt persistence -> 500 InternalError.
        notary.set_fail_next_write(true);
        let r1 = c
            .post(format!("{base}/mpuretry/retry.bin?uploadId={uid}"))
            .body(cmp_xml.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(r1.text().await.unwrap().contains("<Code>InternalError</Code>"));

        // 2. Retry same CompleteMultipartUpload -> must NOT 404 NoSuchUpload; lazily issues receipt & returns 200 OK!
        let r2 = c
            .post(format!("{base}/mpuretry/retry.bin?uploadId={uid}"))
            .body(cmp_xml.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let rid2 = r2
            .headers()
            .get(HEADER_RECEIPT_ID)
            .expect("retry must emit x-awanfs-notary-receipt-id")
            .to_str()
            .unwrap()
            .to_string();

        // 3. Subsequent idempotent retry returns exact same receipt_id from completed_results cache.
        let r3 = c
            .post(format!("{base}/mpuretry/retry.bin?uploadId={uid}"))
            .body(cmp_xml)
            .send()
            .await
            .unwrap();
        assert_eq!(r3.status(), StatusCode::OK);
        assert_eq!(
            r3.headers().get(HEADER_RECEIPT_ID).unwrap().to_str().unwrap(),
            rid2
        );

        // 4. Offline verify-receipt confirms the lazily-issued receipt matches payload bytes.
        let rec_bytes = c
            .get(format!("{base}/mpuretry/retry.bin?notary-receipt"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let rec_p = dir.join("retry.receipt.json");
        let obj_p = dir.join("retry.bin");
        std::fs::write(&rec_p, &rec_bytes).unwrap();
        std::fs::write(&obj_p, &body).unwrap();
        let (code, v) = run_verify_json(&[
            "--receipt",
            rec_p.to_str().unwrap(),
            "--pubkey",
            pub_key.to_str().unwrap(),
            "--object",
            obj_p.to_str().unwrap(),
            "--bucket",
            "mpuretry",
            "--key",
            "retry.bin",
        ]);
        assert_eq!(code, Some(0), "lazily-issued multipart receipt verify failed: {v}");
        assert_eq!(v["receipt_id"], serde_json::json!(rid2));

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
