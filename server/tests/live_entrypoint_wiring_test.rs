//! Live-entrypoint wiring and cluster RPC hardening negative controls (Unit 5, issue #882).
//!
//! Covers:
//! - H2: ClusterRpcAuth redacts Debug, rejects empty SharedSecret, caps AssignPartitions,
//!   and validates RegisterNode addresses.
//! - D4: Black-box `CARGO_BIN_EXE_awanfs --profile production` fails closed without --data-dir.

use s3_server::cluster::rpc::ClusterRpcAuth;
use s3_server::cluster::state::ClusterState;
use s3_server::cluster::types::{ControlCommand, ControlResponse, NodeInfo, NodeStatus};
use std::process::Command;

#[test]
fn h2_cluster_rpc_auth_debug_redacts_secret_and_rejects_empty_token() {
    let auth = ClusterRpcAuth::shared_secret("super-secret-cluster-token-0123456789");
    let dbg = format!("{auth:?}");
    assert!(
        !dbg.contains("super-secret-cluster-token-0123456789"),
        "H2: ClusterRpcAuth Debug must redact shared secret, got: {dbg}"
    );

    let empty = ClusterRpcAuth::shared_secret("");
    let mut headers = hyper::HeaderMap::new();
    headers.insert(
        s3_server::cluster::rpc::CLUSTER_TOKEN_HEADER,
        hyper::header::HeaderValue::from_static(""),
    );
    assert_eq!(
        empty.verify(&headers),
        Err((
            hyper::StatusCode::FORBIDDEN,
            "empty cluster authentication secret is invalid"
        )),
        "H2: empty SharedSecret must fail closed with 403"
    );
}

#[test]
fn h2_cluster_state_caps_assign_partitions_and_validates_node_addr() {
    let mut state = ClusterState::default();

    // 1. RegisterNode with malformed/SSRF URL address must be rejected.
    let bad_resp = state.apply(ControlCommand::RegisterNode(NodeInfo {
        id: 1,
        addr: "http://169.254.169.254/latest/meta-data".to_string(),
        rack: "z1".to_string(),
        status: NodeStatus::Healthy,
    }));
    assert!(
        matches!(bad_resp, ControlResponse::Rejected(_)),
        "H2: RegisterNode must reject non-host:port addr, got: {bad_resp:?}"
    );

    // 2. Register 3 valid nodes, then request u32::MAX partitions -> must reject instead of OOM!
    for id in 1..=3u64 {
        let r = state.apply(ControlCommand::RegisterNode(NodeInfo {
            id,
            addr: format!("127.0.0.1:{}", 19000 + id),
            rack: format!("z{id}"),
            status: NodeStatus::Healthy,
        }));
        assert!(matches!(r, ControlResponse::Ok), "valid RegisterNode failed: {r:?}");
    }
    let oom_resp = state.apply(ControlCommand::AssignPartitions {
        num_partitions: u32::MAX,
        replication_factor: 1,
    });
    assert!(
        matches!(oom_resp, ControlResponse::Rejected(_)),
        "H2: AssignPartitions(u32::MAX) must be rejected, not OOM: {oom_resp:?}"
    );
}

#[test]
fn d4_blackbox_binary_production_profile_refuses_volatile_ram_mode() {
    let bin = env!("CARGO_BIN_EXE_awanfs");
    let out = Command::new(bin)
        .args(["check-config", "--profile", "production"])
        .env("AWANFS_ACCESS_KEY", "prodadmin")
        .env("AWANFS_SECRET_KEY", "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo")
        .output()
        .expect("spawn awanfs binary");
    assert!(
        !out.status.success(),
        "awanfs check-config --profile production without --data-dir must fail"
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        combined.contains("durable storage is off"),
        "expected durable storage refusal in output, got: {combined}"
    );
}

#[test]
fn l3_corrupt_security_config_in_buckets_manifest_fails_startup() {
    use s3_server::bucket_config::{BucketConfigStore, ValidatorRegistry};

    let tmp = std::env::temp_dir().join(format!(
        "awanfs_l3_corrupt_manifest_{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).expect("create temp dir");

    for kind in [
        "policy",
        "public-access-block",
        "object-lock",
        "ownership",
        "acl",
        "encryption",
    ] {
        let path = tmp.join(format!("buckets_{kind}.manifest"));
        // Valid bucket creation record followed by a corrupt security config payload (base64("{{{")).
        let manifest = format!("+1:secbucket:1700000000000000000:root\n=1:{kind}:e3t7\n");
        std::fs::write(&path, manifest).expect("write manifest");
        let err = BucketConfigStore::open(Some(path), ValidatorRegistry::with_default_validators())
            .err()
            .unwrap_or_else(|| panic!("L3: corrupt {kind} in buckets.manifest must fail startup"));
        assert!(
            err.contains("corrupt security configuration"),
            "L3: expected corrupt security configuration error for {kind}, got: {err}"
        );
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn h2_control_plane_node_start_requires_auth_and_post_json_wires_token() {
    use s3_server::cluster::raft::{ControlPlaneConfig, ControlPlaneNode};
    use s3_server::cluster::rpc::{send_client_write, send_client_write_with_auth};
    use std::net::SocketAddr;

    let tmp = std::env::temp_dir().join(format!("awanfs_h2_live_node_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).expect("create temp dir");

    // 1. Default ControlPlaneConfig (rpc_auth: None) must fail closed.
    let err = ControlPlaneNode::start(
        1,
        SocketAddr::from(([127, 0, 0, 1], 0)),
        &tmp.join("unconfigured"),
        ControlPlaneConfig::default(),
    )
    .await
    .err()
    .expect("H2: ControlPlaneNode::start with default config must fail closed");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    assert!(
        err.to_string().contains("requires explicit rpc_auth"),
        "unexpected error: {err}"
    );

    // 2. Real ControlPlaneNode::start with SharedSecret enforces token auth on its live listener.
    let auth = ClusterRpcAuth::shared_secret("live-cluster-token-0123456789abcdef");
    let node = ControlPlaneNode::start(
        1,
        SocketAddr::from(([127, 0, 0, 1], 0)),
        &tmp.join("authed"),
        ControlPlaneConfig {
            rpc_auth: Some(auth.clone()),
            ..ControlPlaneConfig::default()
        },
    )
    .await
    .expect("start authed control plane node");
    let addr = node.addr().to_string();
    let cmd = ControlCommand::RegisterNode(NodeInfo {
        id: 1,
        addr: addr.clone(),
        rack: "z1".to_string(),
        status: NodeStatus::Healthy,
    });

    // Unauthenticated client must receive 401 Unauthorized.
    let unauth_err = send_client_write(&addr, &cmd)
        .await
        .expect_err("H2: unauthenticated RPC to live ControlPlaneNode must fail");
    assert!(
        unauth_err.contains("401 Unauthorized"),
        "expected 401 Unauthorized, got: {unauth_err}"
    );

    // Wrong token must receive 403 Forbidden.
    let wrong_err = send_client_write_with_auth(
        &addr,
        &cmd,
        &ClusterRpcAuth::shared_secret("wrong-token"),
    )
    .await
    .expect_err("H2: wrong-token RPC to live ControlPlaneNode must fail");
    assert!(
        wrong_err.contains("403 Forbidden"),
        "expected 403 Forbidden, got: {wrong_err}"
    );

    // Correct token reaches Raft (not rejected with 401 Unauthorized / 403 Forbidden).
    let res = send_client_write_with_auth(&addr, &cmd, &auth).await;
    if let Err(ref e) = res {
        assert!(
            !is_rpc_auth_rejection(e),
            "authenticated RPC must not fail auth, got: {e}"
        );
    }

    let _ = node.shutdown().await;
    let _ = std::fs::remove_dir_all(&tmp);
}

fn is_rpc_auth_rejection(err: &str) -> bool {
    err.contains("401 Unauthorized") || err.contains("403 Forbidden")
}

#[test]
fn rpc_auth_rejection_classifier_ignores_ephemeral_port_digits() {
    // Regression for #895: ephemeral port 38403 contains "403", port 40100 contains "401".
    assert!(!is_rpc_auth_rejection(
        "peer 127.0.0.1:38403/cluster/raft/write returned 409 Conflict: has to forward request to: None, None"
    ));
    assert!(!is_rpc_auth_rejection(
        "peer 127.0.0.1:40100/cluster/raft/write returned 409 Conflict: not leader"
    ));
    assert!(is_rpc_auth_rejection(
        "peer 127.0.0.1:38403/cluster/raft/write returned 401 Unauthorized: missing token"
    ));
    assert!(is_rpc_auth_rejection(
        "peer 127.0.0.1:38403/cluster/raft/write returned 403 Forbidden: invalid token"
    ));
}
