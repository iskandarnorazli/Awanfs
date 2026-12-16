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
    assert!(
        empty.verify(&headers).is_err(),
        "H2: empty SharedSecret must never authenticate a request"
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
