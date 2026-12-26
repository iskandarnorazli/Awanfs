//! #900: Hybrid post-quantum TLS 1.3 (`X25519MLKEM768`) integration tests, negative controls,
//! mTLS composition, raw malformed KeyShare wire test, `--admin-listen` + `awanfs status` CLI test,
//! and feature-disabled exit-`2` negative control.

use std::path::{Path, PathBuf};

fn tls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

fn copy_key_0600(src: &Path, dst: &Path) {
    std::fs::copy(src, dst).expect("copy key fixture");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dst, std::fs::Permissions::from_mode(0o600)).expect("chmod 600");
    }
}

#[cfg(not(feature = "pq-tls"))]
#[test]
fn default_build_rejects_pq_tls_flags_with_exit_2() {
    let dir = std::env::temp_dir().join(format!("awanfs_pq_disabled_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let key = dir.join("key.pem");
    copy_key_0600(&tls_fixture("key.pem"), &key);

    for flag in ["--pq-tls", "--require-pq-tls"] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "check-config",
                "--allow-anonymous",
                "--cert",
                tls_fixture("cert.pem").to_str().unwrap(),
                "--key",
                key.to_str().unwrap(),
                flag,
            ])
            .output()
            .expect("spawn awanfs check-config");
        assert_eq!(
            out.status.code(),
            Some(2),
            "default build must exit 2 for {flag}, stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            combined.contains("--features pq-tls"),
            "output must explain --features pq-tls for {flag}: {combined}"
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "pq-tls")]
mod pq_enabled {
    use super::{copy_key_0600, tls_fixture};
    use rustls_pki_types::pem::PemObject;
    use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
    use s3_server::reactor::{start_s3_reactor_with_config, ListenerRole, ReactorConfig};
    use s3_server::tls::{
        server_config_with_options, ClientCertMode, PqTlsMode, ReloadingCert, ReloadingClientCa,
    };
    use s3_server::tls_pq::ring_with_x25519mlkem768;
    use s3_server::S3ServiceState;
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    fn mtls_fixture(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mtls")
            .join(name)
    }

    fn temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "awanfs_pq_tls_{}_{}_{}",
            name,
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn root_store_for(cert_path: &Path) -> rustls::RootCertStore {
        let pem = std::fs::read(cert_path).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(&pem) {
            roots.add(cert.unwrap()).unwrap();
        }
        roots
    }

    fn build_client_config(
        cert_path: &Path,
        pq: bool,
        versions: &[&'static rustls::SupportedProtocolVersion],
        client_auth: Option<(&Path, &Path)>,
    ) -> Arc<rustls::ClientConfig> {
        let provider = if pq {
            Arc::new(ring_with_x25519mlkem768())
        } else {
            Arc::new(rustls::crypto::ring::default_provider())
        };
        let roots = root_store_for(cert_path);
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .unwrap()
            .with_root_certificates(roots);
        let cfg = match client_auth {
            Some((c_path, k_path)) => {
                let c_pem = std::fs::read(c_path).unwrap();
                let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&c_pem)
                    .collect::<Result<_, _>>()
                    .unwrap();
                let key = PrivateKeyDer::from_pem_file(k_path).unwrap();
                builder.with_client_auth_cert(chain, key).unwrap()
            }
            None => builder.with_no_client_auth(),
        };
        Arc::new(cfg)
    }

    async fn https_get(
        addr: SocketAddr,
        cfg: Arc<rustls::ClientConfig>,
        path: &str,
    ) -> std::io::Result<(
        Option<rustls::NamedGroup>,
        rustls::ProtocolVersion,
        Option<rustls::HandshakeKind>,
        String,
    )> {
        let tcp = TcpStream::connect(addr).await?;
        let connector = tokio_rustls::TlsConnector::from(cfg);
        let sni = ServerName::try_from("localhost".to_string()).unwrap();
        let mut tls = connector.connect(sni, tcp).await?;
        let kx = tls
            .get_ref()
            .1
            .negotiated_key_exchange_group()
            .map(|g| g.name());
        let ver = tls.get_ref().1.protocol_version().unwrap();
        let kind = tls.get_ref().1.handshake_kind();
        let req = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost:{}\r\nConnection: close\r\n\r\n",
            addr.port()
        );
        tls.write_all(req.as_bytes()).await?;
        let mut resp = String::new();
        tls.read_to_string(&mut resp).await?;
        Ok((kx, ver, kind, resp))
    }

    #[tokio::test]
    async fn pq_tls_negotiates_x25519mlkem768_and_falls_back_to_classical() {
        let dir = temp_dir("prefer");
        let key = dir.join("server.key");
        copy_key_0600(&mtls_fixture("server.key"), &key);
        let rc = ReloadingCert::open(&mtls_fixture("server.pem"), &key).unwrap();
        let server_cfg = server_config_with_options(rc, None, PqTlsMode::Prefer).unwrap();

        let state = Arc::new(S3ServiceState::new());
        let handle = start_s3_reactor_with_config(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&state),
            ReactorConfig {
                tls: Some(server_cfg),
                require_pq_tls: false,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // 1. PQ-capable client negotiates X25519MLKEM768 (0x11EC) over TLS 1.3.
        //    Second connection with the same ClientConfig exercises TLS 1.3 resumption
        //    (positive control proving our client config resumes when tickets are enabled).
        let pq_client = build_client_config(
            &mtls_fixture("server_ca.pem"),
            true,
            &[&rustls::version::TLS13],
            None,
        );
        let (kx_pq, ver_pq, kind1, resp_pq) =
            https_get(handle.local_addr, Arc::clone(&pq_client), "/_awanfs/health/live")
                .await
                .expect("PQ client must connect");
        assert_eq!(kx_pq, Some(rustls::NamedGroup::X25519MLKEM768));
        assert_eq!(ver_pq, rustls::ProtocolVersion::TLSv1_3);
        assert_eq!(kind1, Some(rustls::HandshakeKind::Full));
        assert!(resp_pq.starts_with("HTTP/1.1 200 OK"), "{resp_pq}");

        let (kx_pq2, _, kind2, resp_pq2) =
            https_get(handle.local_addr, Arc::clone(&pq_client), "/_awanfs/health/live")
                .await
                .expect("PQ client second connect");
        assert_eq!(kx_pq2, Some(rustls::NamedGroup::X25519MLKEM768));
        assert_eq!(
            kind2,
            Some(rustls::HandshakeKind::Resumed),
            "positive control: --pq-tls permits TLS 1.3 resumption with shared ClientConfig"
        );
        assert!(resp_pq2.starts_with("HTTP/1.1 200 OK"), "{resp_pq2}");

        // 2. Classical-only client gracefully falls back to X25519.
        let cl_client = build_client_config(
            &mtls_fixture("server_ca.pem"),
            false,
            &[&rustls::version::TLS13],
            None,
        );
        let (kx_cl, _, _, resp_cl) = https_get(handle.local_addr, cl_client, "/_awanfs/metrics")
            .await
            .expect("classical client must fall back under --pq-tls");
        assert_eq!(kx_cl, Some(rustls::NamedGroup::X25519));
        assert!(resp_cl.starts_with("HTTP/1.1 200 OK"), "{resp_cl}");
        assert!(
            resp_cl.contains("awanfs_tls_handshakes_total{kx_group=\"X25519MLKEM768\"} 2"),
            "metrics must report 2 X25519MLKEM768 handshakes: {resp_cl}"
        );
        assert!(
            resp_cl.contains("awanfs_tls_handshakes_total{kx_group=\"X25519\"} 1"),
            "metrics must report X25519 handshake: {resp_cl}"
        );

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn require_pq_tls_rejects_classical_tls13_tls12_and_disables_psk_resumption() {
        let dir = temp_dir("required");
        let key = dir.join("server.key");
        copy_key_0600(&mtls_fixture("server.key"), &key);
        let rc = ReloadingCert::open(&mtls_fixture("server.pem"), &key).unwrap();
        let server_cfg = server_config_with_options(rc, None, PqTlsMode::Required).unwrap();

        let state = Arc::new(S3ServiceState::new());
        let handle = start_s3_reactor_with_config(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&state),
            ReactorConfig {
                tls: Some(server_cfg),
                require_pq_tls: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // 1. PQ client succeeds on two consecutive connections with a shared ClientConfig,
        //    and BOTH MUST be HandshakeKind::Full (proving PSK resumption is truly disabled).
        let pq_client = build_client_config(
            &mtls_fixture("server_ca.pem"),
            true,
            &[&rustls::version::TLS13],
            None,
        );
        for i in 0..2 {
            let (kx, ver, kind, resp) =
                https_get(handle.local_addr, Arc::clone(&pq_client), "/_awanfs/health/live")
                    .await
                    .expect("PQ client must succeed");
            assert_eq!(kx, Some(rustls::NamedGroup::X25519MLKEM768), "conn {i}");
            assert_eq!(ver, rustls::ProtocolVersion::TLSv1_3, "conn {i}");
            assert_eq!(
                kind,
                Some(rustls::HandshakeKind::Full),
                "conn {i} must perform a Full handshake with PSK resumption disabled"
            );
            assert!(resp.starts_with("HTTP/1.1 200 OK"), "conn {i}: {resp}");
        }
        assert_eq!(state.metrics.tls_pq_rejected_total(), 0);

        // 2. Classical TLS 1.3-only client MUST be rejected and increment awanfs_tls_pq_rejected_total.
        let cl13 = build_client_config(
            &mtls_fixture("server_ca.pem"),
            false,
            &[&rustls::version::TLS13],
            None,
        );
        let err13 = https_get(handle.local_addr, cl13, "/_awanfs/health/live")
            .await
            .expect_err("classical TLS 1.3 must fail under --require-pq-tls");
        assert!(
            err13.kind() == std::io::ErrorKind::InvalidData
                || err13.kind() == std::io::ErrorKind::UnexpectedEof
                || err13.kind() == std::io::ErrorKind::ConnectionReset,
            "unexpected error for classical TLS 1.3: {err13:?}"
        );

        // 3. Classical TLS 1.2-only client MUST be rejected and increment awanfs_tls_pq_rejected_total.
        let cl12 = build_client_config(
            &mtls_fixture("server_ca.pem"),
            false,
            &[&rustls::version::TLS12],
            None,
        );
        let err12 = https_get(handle.local_addr, cl12, "/_awanfs/health/live")
            .await
            .expect_err("classical TLS 1.2 must fail under --require-pq-tls");
        assert!(
            err12.kind() == std::io::ErrorKind::InvalidData
                || err12.kind() == std::io::ErrorKind::UnexpectedEof
                || err12.kind() == std::io::ErrorKind::ConnectionReset,
            "unexpected error for classical TLS 1.2: {err12:?}"
        );

        // Wait briefly for server connection tasks to record rejections.
        for _ in 0..50 {
            if state.metrics.tls_pq_rejected_total() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            state.metrics.tls_pq_rejected_total() >= 2,
            "expected >= 2 PQ TLS rejections, got {}",
            state.metrics.tls_pq_rejected_total()
        );

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Builds a minimal raw TLS 1.3 ClientHello offering `X25519MLKEM768` (`0x11EC`)
    /// with a deliberately truncated `1215`-byte KeyShare entry (1 byte short of `1216`).
    fn build_malformed_x25519mlkem768_client_hello() -> Vec<u8> {
        let mut exts = Vec::new();
        // supported_versions (0x002b): TLS 1.3 (0x0304)
        exts.extend_from_slice(&[0x00, 0x2b, 0x00, 0x03, 0x02, 0x03, 0x04]);
        // supported_groups (0x000a): X25519MLKEM768 (0x11ec)
        exts.extend_from_slice(&[0x00, 0x0a, 0x00, 0x04, 0x00, 0x02, 0x11, 0xec]);
        // signature_algorithms (0x000d): ecdsa_secp256r1_sha256 (0x0403), rsa_pss_rsae_sha256 (0x0804)
        exts.extend_from_slice(&[0x00, 0x0d, 0x00, 0x06, 0x00, 0x04, 0x04, 0x03, 0x08, 0x04]);
        // key_share (0x0033): group 0x11ec with 1215-byte truncated share (invalid!)
        let share_len: u16 = 1215;
        let entry_len: u16 = 4 + share_len;
        let ext_len: u16 = 2 + entry_len;
        exts.extend_from_slice(&0x0033u16.to_be_bytes());
        exts.extend_from_slice(&ext_len.to_be_bytes());
        exts.extend_from_slice(&entry_len.to_be_bytes());
        exts.extend_from_slice(&0x11ecu16.to_be_bytes());
        exts.extend_from_slice(&share_len.to_be_bytes());
        exts.resize(exts.len() + share_len as usize, 0x42);

        let mut ch_body = Vec::new();
        ch_body.extend_from_slice(&[0x03, 0x03]); // legacy_version TLS 1.2
        ch_body.extend_from_slice(&[0xAA; 32]); // random
        ch_body.push(0); // legacy_session_id len = 0
        ch_body.extend_from_slice(&[0x00, 0x02, 0x13, 0x01]); // TLS_AES_128_GCM_SHA256
        ch_body.extend_from_slice(&[0x01, 0x00]); // compression null
        ch_body.extend_from_slice(&(exts.len() as u16).to_be_bytes());
        ch_body.extend_from_slice(&exts);

        let mut hs = Vec::new();
        hs.push(0x01); // HandshakeType::client_hello
        let len_u32 = ch_body.len() as u32;
        hs.extend_from_slice(&len_u32.to_be_bytes()[1..4]);
        hs.extend_from_slice(&ch_body);

        let mut record = Vec::new();
        record.extend_from_slice(&[0x16, 0x03, 0x01]); // TLSPlaintext Handshake, TLS 1.0 record layer
        record.extend_from_slice(&(hs.len() as u16).to_be_bytes());
        record.extend_from_slice(&hs);
        record
    }

    #[tokio::test]
    async fn pq_tls_combined_with_mtls_and_malformed_keyshare() {
        let dir = temp_dir("mtls_and_malformed");
        let key = dir.join("server.key");
        copy_key_0600(&mtls_fixture("server.key"), &key);
        let rc = ReloadingCert::open(&mtls_fixture("server.pem"), &key).unwrap();
        let ca = ReloadingClientCa::open(&mtls_fixture("ca.pem"), ClientCertMode::Required).unwrap();
        let server_cfg = server_config_with_options(rc, Some(ca), PqTlsMode::Required).unwrap();

        let state = Arc::new(S3ServiceState::new());
        let handle = start_s3_reactor_with_config(
            "127.0.0.1:0".parse().unwrap(),
            Arc::clone(&state),
            ReactorConfig {
                tls: Some(server_cfg),
                require_pq_tls: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        // 1. PQ TLS + valid client certificate succeeds.
        let mtls_pq = build_client_config(
            &mtls_fixture("server_ca.pem"),
            true,
            &[&rustls::version::TLS13],
            Some((&mtls_fixture("writer.pem"), &mtls_fixture("writer.key"))),
        );
        let (kx, _, _, resp) = https_get(handle.local_addr, mtls_pq, "/_awanfs/health/live")
            .await
            .expect("PQ + mTLS must succeed");
        assert_eq!(kx, Some(rustls::NamedGroup::X25519MLKEM768));
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");

        // 2. PQ TLS without client cert fails mTLS.
        let no_cert_pq = build_client_config(
            &mtls_fixture("server_ca.pem"),
            true,
            &[&rustls::version::TLS13],
            None,
        );
        let err_nocert = https_get(handle.local_addr, no_cert_pq, "/_awanfs/health/live")
            .await
            .expect_err("missing mTLS client cert must fail");
        assert!(
            err_nocert.kind() == std::io::ErrorKind::InvalidData
                || err_nocert.kind() == std::io::ErrorKind::UnexpectedEof
                || err_nocert.kind() == std::io::ErrorKind::ConnectionReset,
            "{err_nocert:?}"
        );

        // 3. Raw TCP ClientHello with 1215-byte truncated X25519MLKEM768 KeyShare is rejected cleanly.
        let before_rej = state.metrics.tls_pq_rejected_total();
        let mut raw = TcpStream::connect(handle.local_addr).await.unwrap();
        raw.write_all(&build_malformed_x25519mlkem768_client_hello())
            .await
            .unwrap();
        let mut alert_buf = vec![0u8; 64];
        let n = tokio::time::timeout(Duration::from_secs(3), raw.read(&mut alert_buf))
            .await
            .expect("server must respond with TLS alert or close")
            .unwrap_or(0);
        // Either a TLS Alert record (0x15) or immediate close.
        if n > 0 {
            assert_eq!(alert_buf[0], 0x15, "expected TLS Alert record (0x15), got {:02x}", alert_buf[0]);
        }
        for _ in 0..50 {
            if state.metrics.tls_pq_rejected_total() > before_rej {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            state.metrics.tls_pq_rejected_total() > before_rej,
            "malformed 1215B KeyShare must increment awanfs_tls_pq_rejected_total"
        );

        handle.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn status_cli_and_admin_listen_work_with_require_pq_tls() {
        let dir = temp_dir("status_cli");
        let key = dir.join("server.key");
        copy_key_0600(&mtls_fixture("server.key"), &key);
        let data_dir = dir.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        // Pick two free ephemeral loopback ports.
        let s3_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let s3_port = s3_probe.local_addr().unwrap().port();
        let adm_probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let adm_port = adm_probe.local_addr().unwrap().port();
        drop(s3_probe);
        drop(adm_probe);

        let stderr_path = dir.join("server.stderr");
        let stderr_file = std::fs::File::create(&stderr_path).unwrap();
        let stdout_path = dir.join("server.stdout");
        let stdout_file = std::fs::File::create(&stdout_path).unwrap();

        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "--port",
                &s3_port.to_string(),
                "--listen",
                "127.0.0.1",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--allow-anonymous",
                "--cert",
                mtls_fixture("server.pem").to_str().unwrap(),
                "--key",
                key.to_str().unwrap(),
                "--require-pq-tls",
                "--admin-listen",
                &format!("127.0.0.1:{adm_port}"),
            ])
            .stdout(stdout_file)
            .stderr(stderr_file)
            .spawn()
            .expect("spawn awanfs --require-pq-tls");

        // Wait for admin listener readiness using PQ-capable TLS client.
        let adm_addr: SocketAddr = format!("127.0.0.1:{adm_port}").parse().unwrap();
        let pq_client = build_client_config(
            &mtls_fixture("server_ca.pem"),
            true,
            &[&rustls::version::TLS13],
            None,
        );
        let mut ready = false;
        for _ in 0..80 {
            if let Ok((kx, _, _, resp)) =
                https_get(adm_addr, Arc::clone(&pq_client), "/_awanfs/health/ready").await
            {
                if kx == Some(rustls::NamedGroup::X25519MLKEM768)
                    && resp.starts_with("HTTP/1.1 200 OK")
                {
                    ready = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(ready, "admin listener did not come up over PQ TLS");

        // 1. Classical client MUST be rejected by --admin-listen too under --require-pq-tls.
        let cl_client = build_client_config(
            &mtls_fixture("server_ca.pem"),
            false,
            &[&rustls::version::TLS13],
            None,
        );
        let cl_err = https_get(adm_addr, cl_client, "/_awanfs/health/ready")
            .await
            .expect_err("classical client must be rejected on --admin-listen under --require-pq-tls");
        assert!(
            cl_err.kind() == std::io::ErrorKind::InvalidData
                || cl_err.kind() == std::io::ErrorKind::UnexpectedEof
                || cl_err.kind() == std::io::ErrorKind::ConnectionReset,
            "{cl_err:?}"
        );

        // 2. Real `awanfs status --url https://localhost:<adm_port> --json` connects via PQ TLS and exits 0.
        let status_out = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args([
                "status",
                "--url",
                &format!("https://localhost:{adm_port}"),
                "--json",
            ])
            .env("SSL_CERT_FILE", mtls_fixture("server_ca.pem"))
            .output()
            .expect("run awanfs status");
        assert_eq!(
            status_out.status.code(),
            Some(0),
            "awanfs status must succeed over --require-pq-tls; stdout={} stderr={}",
            String::from_utf8_lossy(&status_out.stdout),
            String::from_utf8_lossy(&status_out.stderr)
        );
        let summary: serde_json::Value =
            serde_json::from_slice(&status_out.stdout).expect("valid status JSON");
        assert_eq!(summary["ready"], serde_json::json!(true));
        assert_eq!(summary["live"], serde_json::json!(true));

        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn pq_tls_without_cert_is_refused_by_check_config() {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_awanfs"))
            .args(["check-config", "--allow-anonymous", "--require-pq-tls"])
            .output()
            .expect("spawn check-config");
        assert_eq!(out.status.code(), Some(2));
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(combined.contains("requires TLS"), "{combined}");
    }

    #[allow(dead_code)]
    fn _keep_imports(_: ListenerRole, _: fn(&str) -> PathBuf) {
        let _ = tls_fixture;
    }
}
