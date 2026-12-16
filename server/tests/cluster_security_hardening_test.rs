//! #873: Wave D1 cluster FSM, RPC auth/body cap, local ClockGuard, and handover fencing tests.

use reqwest::StatusCode;
use s3_server::clock::{Clock, ClockGuard, ManualClock};
use s3_server::cluster::raft::{ControlPlaneConfig, ControlPlaneNode};
use s3_server::cluster::router::{ClusterRouter, ReadIndexRequest, RouterError};
use s3_server::cluster::rpc::{serve_rpc_with_auth, ClusterRpcAuth, MAX_CLUSTER_RPC_BODY};
use s3_server::cluster::state::ClusterState;
use s3_server::cluster::types::{ControlCommand, ControlResponse, NodeInfo};
use s3_server::fsm::{
    partition_lease_step, replica_log_step, PartitionLeaseEvent, PartitionLeaseState,
    ReplicaLogDecision, ReplicaLogEvent, ReplicaLogState, LEASE_ACTIVE, REPLICATION_SEQ_GAP,
};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_cluster_sec_{}_{}_{}",
        name,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn replica_log_step_enforces_seq_gap_across_epoch_transitions() {
    let state = ReplicaLogState {
        max_seen_epoch: 2,
        applied_seq: 5,
    };
    // Higher epoch MUST still reject a sequence gap (seq = 7 when applied_seq = 5).
    assert_eq!(
        replica_log_step(state, ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 7 }),
        Err(REPLICATION_SEQ_GAP)
    );
    // Higher epoch with seq == applied_seq + 1 succeeds and advances both.
    assert_eq!(
        replica_log_step(state, ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 6 }),
        Ok(ReplicaLogDecision::Applied(ReplicaLogState {
            max_seen_epoch: 3,
            applied_seq: 6,
        }))
    );
    // Higher epoch with already-applied seq <= applied_seq is idempotent duplicate advancing epoch.
    assert_eq!(
        replica_log_step(state, ReplicaLogEvent::ApplyFrame { epoch: 3, seq: 5 }),
        Ok(ReplicaLogDecision::IdempotentDuplicate(ReplicaLogState {
            max_seen_epoch: 3,
            applied_seq: 5,
        }))
    );
}

#[test]
fn partition_lease_drop_leader_and_update_replicas_preserve_lease_expiry() {
    let active = PartitionLeaseState {
        leader: Some(1),
        epoch: 3,
        lease_expires_ms: 5_000,
    };
    let dropped = partition_lease_step(active, PartitionLeaseEvent::DropLeader)
        .expect("DropLeader must succeed");
    assert_eq!(dropped.leader, None);
    assert_eq!(dropped.epoch, 3);
    assert_eq!(dropped.lease_expires_ms, 5_000);

    // Acquire BEFORE 5_000 must still be refused with LEASE_ACTIVE!
    assert_eq!(
        partition_lease_step(
            dropped,
            PartitionLeaseEvent::Acquire {
                candidate: 2,
                is_replica: true,
                now_ms: 4_999,
                lease_duration_ms: 1_000,
            }
        ),
        Err(LEASE_ACTIVE)
    );
    // Acquire AT or AFTER 5_000 succeeds with epoch = 4.
    let acquired = partition_lease_step(
        dropped,
        PartitionLeaseEvent::Acquire {
            candidate: 2,
            is_replica: true,
            now_ms: 5_000,
            lease_duration_ms: 1_000,
        },
    )
    .expect("acquire after lease expiry must succeed");
    assert_eq!(acquired.leader, Some(2));
    assert_eq!(acquired.epoch, 4);

    // Verify ClusterState::apply UpdatePartitionReplicas routes through DropLeader.
    let mut cs = ClusterState::default();
    for id in 1..=3 {
        let _ = cs.apply(ControlCommand::RegisterNode(NodeInfo {
            id,
            addr: format!("127.0.0.1:{}", 19000 + id),
            rack: "r1".to_string(),
            status: s3_server::cluster::types::NodeStatus::Healthy,
        }));
    }
    let _ = cs.apply(ControlCommand::AssignPartitions {
        num_partitions: 1,
        replication_factor: 2,
    });
    let replicas = cs.partitions[&0].replicas.clone();
    let old_leader = replicas[0];
    let other_replica = replicas[1];
    let third_node = (1..=3).find(|n| !replicas.contains(n)).unwrap();

    let granted = cs.apply(ControlCommand::AcquireLease {
        partition: 0,
        candidate: old_leader,
        now_ms: 1_000,
        lease_duration_ms: 4_000,
    });
    assert!(matches!(granted, ControlResponse::LeaseGranted(_)));

    // Remove old_leader from replicas while lease is unexpired (until 5_000).
    let updated = cs.apply(ControlCommand::UpdatePartitionReplicas {
        partition: 0,
        replicas: vec![other_replica, third_node],
    });
    assert!(matches!(updated, ControlResponse::PartitionUpdated(_)));
    assert_eq!(cs.partitions[&0].leader, None);
    assert_eq!(
        cs.partitions[&0].lease_expires_ms, 5_000,
        "UpdatePartitionReplicas must preserve lease_expires_ms until old leader lease expires"
    );

    // Early acquisition by other_replica at 4_000 must be rejected!
    let early = cs.apply(ControlCommand::AcquireLease {
        partition: 0,
        candidate: other_replica,
        now_ms: 4_000,
        lease_duration_ms: 4_000,
    });
    assert!(
        matches!(early, ControlResponse::Rejected(ref e) if e.code == "Conflict"),
        "expected Conflict LEASE_ACTIVE, got {:?}",
        early
    );
}

#[tokio::test]
async fn cluster_rpc_enforces_auth_token_body_cap_and_router_local_clock_guard() {
    let dir = temp_dir("rpc_auth_and_clock");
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
    .expect("start control plane node");
    let raft = node.raft().clone();
    let sm = node.state_machine().clone();
    let store = Arc::clone(node.replica_store());

    let base_ns = 1_700_000_000u64 * 1_000_000_000;
    let clock = Arc::new(ManualClock::new(base_ns));
    let guard = Arc::new(ClockGuard::open(&*clock, Some(&dir)).unwrap());
    let router = Arc::new(
        ClusterRouter::new(1, raft.clone(), sm.clone(), Arc::clone(&store))
            .with_clock_guard(Arc::clone(&clock) as Arc<dyn Clock>, Arc::clone(&guard)),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let auth = ClusterRpcAuth::shared_secret("top-secret-cluster-token");
    let srv = tokio::spawn(serve_rpc_with_auth(
        listener,
        raft.clone(),
        Arc::clone(&store),
        Arc::clone(&router),
        auth,
        rx,
    ));

    let client = reqwest::Client::new();
    let url = format!("http://{addr}/cluster/router/read-index");
    let payload = serde_json::to_vec(&ReadIndexRequest {
        partition: 0,
        now_ms: 1,
    })
    .unwrap();

    // 1. Missing token -> 401 Unauthorized.
    let unauth = client.post(&url).body(payload.clone()).send().await.unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Wrong token -> 403 Forbidden.
    let bad_tok = client
        .post(&url)
        .header("x-awanfs-cluster-token", "wrong-token")
        .body(payload.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tok.status(), StatusCode::FORBIDDEN);

    // 3. Oversized Content-Length (> MAX_CLUSTER_RPC_BODY) -> 413 Payload Too Large (raw TCP so client doesn't reject header).
    assert_eq!(MAX_CLUSTER_RPC_BODY, 64 * 1024 * 1024);
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req_raw = format!(
            "POST /cluster/router/read-index HTTP/1.1\r\nHost: {addr}\r\nx-awanfs-cluster-token: top-secret-cluster-token\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            MAX_CLUSTER_RPC_BODY + 1
        );
        stream.write_all(req_raw.as_bytes()).await.unwrap();
        let mut buf = [0u8; 256];
        let n = stream.read(&mut buf).await.unwrap();
        let resp_head = String::from_utf8_lossy(&buf[..n]);
        assert!(
            resp_head.contains("413"),
            "oversized RPC body must return 413 Payload Too Large, got: {resp_head}"
        );
    }

    // 4. Local ClockGuard overrides spoofed caller now_ms and blocks frozen clocks.
    let mut members = BTreeMap::new();
    members.insert(
        1,
        openraft::BasicNode {
            addr: node.addr().to_string(),
        },
    );
    node.initialize(members).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let _ = node
        .write(ControlCommand::RegisterNode(NodeInfo {
            id: 1,
            addr: node.addr().to_string(),
            rack: "r1".to_string(),
            status: s3_server::cluster::types::NodeStatus::Healthy,
        }))
        .await
        .unwrap();
    let _ = router
        .submit_control_command(ControlCommand::AssignPartitions {
            num_partitions: 1,
            replication_factor: 1,
        })
        .await
        .unwrap();
    let now_ms = clock.now_ns() / 1_000_000;
    let _ = router
        .submit_control_command(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 1,
            now_ms,
            lease_duration_ms: 5_000,
        })
        .await
        .unwrap();

    // Wait for local state machine to observe the lease.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Advance local clock past lease expiry (10s > 5s), then send a SPOOFED early caller now_ms!
    clock.advance(10 * 1_000_000_000);
    let spoofed = router
        .handle_read_index(ReadIndexRequest {
            partition: 0,
            now_ms: now_ms + 1, // Caller lies that lease is still valid!
        })
        .await;
    assert!(
        matches!(spoofed, Err(RouterError::LeaseExpired { partition: 0, .. })),
        "local clock must reject spoofed caller now_ms, got {:?}",
        spoofed
    );

    // Re-acquire fresh lease, then trigger a >15m forward wall-clock jump to freeze ClockGuard.
    let fresh_ms = clock.now_ns() / 1_000_000;
    let _ = router
        .submit_control_command(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 1,
            now_ms: fresh_ms,
            lease_duration_ms: 60_000,
        })
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    clock.jump_wall(20 * 60 * 1_000_000_000);
    let frozen = router
        .handle_read_index(ReadIndexRequest {
            partition: 0,
            now_ms: fresh_ms + 1,
        })
        .await;
    assert!(
        matches!(frozen, Err(RouterError::LeaseExpired { partition: 0, .. })),
        "frozen ClockGuard must reject lease check, got {:?}",
        frozen
    );

    let _ = tx.send(true);
    let _ = srv.await;
    let _ = node.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}
