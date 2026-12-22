//! Integration tests for the multi-node `openraft` control plane (#799 Step 2):
//! - 3-node cluster boot, leader election, 3-rack membership, deterministic partition map,
//!   and lease acquisition/renewal.
//! - Negative control: unexpired partition lease rejects any competing `AcquireLease`
//!   (`AtMostOneActiveLeader` / `WaitLeaseExpiryOnFailover`).
//! - Raft leader failover, `<data-dir>/cluster/` restart persistence, and strictly monotonic
//!   partition lease handover.
//! - Single-node mode (`--cluster` unset) creates no `<data-dir>/cluster/` directory.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use openraft::BasicNode;
use s3_server::cluster::rpc::send_client_write;
use s3_server::cluster::{
    ClusterSnapshot, ControlCommand, ControlPlaneConfig, ControlPlaneNode, ControlResponse, NodeId,
    NodeInfo, NodeStatus,
};
use s3_server::S3ServiceState;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> PathBuf {
    let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_cluster_test_{}_{}_{}",
        label,
        std::process::id(),
        seq
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("create temp test dir");
    dir
}

fn fast_config() -> ControlPlaneConfig {
    ControlPlaneConfig {
        heartbeat_interval_ms: 80,
        election_timeout_min_ms: 200,
        election_timeout_max_ms: 400,
        snapshot_policy_logs: 100,
        rpc_auth: Some(s3_server::cluster::rpc::ClusterRpcAuth::Disabled),
        ..ControlPlaneConfig::default()
    }
}

async fn boot_three_node_cluster(
    root: &Path,
) -> (Vec<ControlPlaneNode>, Vec<PathBuf>, BTreeMap<NodeId, BasicNode>) {
    let mut nodes = Vec::new();
    let mut dirs = Vec::new();
    let mut members = BTreeMap::new();

    for id in 1..=3u64 {
        let dir = root.join(format!("node{id}"));
        std::fs::create_dir_all(&dir).expect("create node dir");
        let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let node = ControlPlaneNode::start(id, bind, &dir, fast_config())
            .await
            .expect("start control plane node");
        members.insert(id, BasicNode { addr: node.addr().to_string() });
        dirs.push(dir);
        nodes.push(node);
    }

    nodes[0]
        .initialize(members.clone())
        .await
        .expect("initialize 3-node cluster");

    (nodes, dirs, members)
}

async fn wait_for_leader(nodes: &[&ControlPlaneNode], timeout: Duration) -> NodeId {
    let deadline = Instant::now() + timeout;
    loop {
        for n in nodes {
            if n.is_leader() {
                let id = n.node_id();
                // Confirm a majority sees this leader.
                let agreeing = nodes.iter().filter(|m| m.current_leader() == Some(id)).count();
                if agreeing >= 2 {
                    return id;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for Raft leader election"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

async fn wait_for_state<F>(node: &ControlPlaneNode, timeout: Duration, pred: F) -> ClusterSnapshot
where
    F: Fn(&ClusterSnapshot) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let snap = node.read_state().await;
        if pred(&snap) {
            return snap;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for state convergence on node {}",
            node.node_id()
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
}

fn find_node(nodes: &[ControlPlaneNode], id: NodeId) -> &ControlPlaneNode {
    nodes
        .iter()
        .find(|n| n.node_id() == id)
        .expect("node id must exist")
}

async fn register_three_racks(
    leader: &ControlPlaneNode,
    members: &BTreeMap<NodeId, BasicNode>,
) {
    let racks = ["rack-a", "rack-b", "rack-c"];
    for (idx, (&id, basic)) in members.iter().enumerate() {
        let resp = leader
            .write(ControlCommand::RegisterNode(NodeInfo {
                id,
                addr: basic.addr.clone(),
                rack: racks[idx].to_string(),
                status: NodeStatus::Healthy,
            }))
            .await
            .expect("register node");
        assert_eq!(resp, ControlResponse::Ok);
    }
}

#[tokio::test]
async fn three_node_cluster_boot_membership_partition_map_and_leases() {
    let root = temp_dir("boot");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;

    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let leader_id = wait_for_leader(&refs, Duration::from_secs(10)).await;
    let leader = find_node(&nodes, leader_id);

    register_three_racks(leader, &members).await;

    let assigned = leader
        .write(ControlCommand::AssignPartitions {
            num_partitions: 64,
            replication_factor: 3,
        })
        .await
        .expect("assign partitions");
    assert_eq!(assigned, ControlResponse::PartitionsAssigned { count: 64 });

    // Acquire lease on partition 0 via replica 1.
    let grant = leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 1,
            now_ms: 10_000,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("acquire lease");
    let lease = match grant {
        ControlResponse::LeaseGranted(a) => a,
        other => panic!("expected LeaseGranted, got {other:?}"),
    };
    assert_eq!(lease.leader, Some(1));
    assert_eq!(lease.epoch, 1);
    assert_eq!(lease.lease_expires_ms, 13_000);

    // Renew lease over HTTP/JSON RPC endpoint on the leader.
    let renewed = send_client_write(
        &leader.addr().to_string(),
        &ControlCommand::RenewLease {
            partition: 0,
            leader: 1,
            epoch: 1,
            now_ms: 12_000,
            lease_duration_ms: 3_000,
        },
    )
    .await
    .expect("renew lease via HTTP RPC");
    match renewed {
        ControlResponse::LeaseGranted(a) => {
            assert_eq!(a.leader, Some(1));
            assert_eq!(a.epoch, 1);
            assert_eq!(a.lease_expires_ms, 15_000);
        }
        other => panic!("expected LeaseGranted on renew, got {other:?}"),
    }

    // Verify all 3 nodes converge on the exact same membership, 3-rack placement, and lease.
    for n in &nodes {
        let snap = wait_for_state(n, Duration::from_secs(5), |s| {
            s.partitions
                .get(&0)
                .map(|p| p.lease_expires_ms == 15_000)
                .unwrap_or(false)
        })
        .await;
        assert_eq!(snap.nodes.len(), 3);
        assert_eq!(snap.partitions.len(), 64);
        for p in snap.partitions.values() {
            assert_eq!(p.replicas.len(), 3);
            let racks: HashSet<&str> = p
                .replicas
                .iter()
                .map(|id| snap.nodes[id].rack.as_str())
                .collect();
            assert_eq!(racks.len(), 3, "partition {} must span 3 distinct racks", p.partition);
        }
    }

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn negative_control_unexpired_lease_rejects_second_leader() {
    let root = temp_dir("negctrl");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;

    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let leader_id = wait_for_leader(&refs, Duration::from_secs(10)).await;
    let leader = find_node(&nodes, leader_id);

    register_three_racks(leader, &members).await;
    leader
        .write(ControlCommand::AssignPartitions {
            num_partitions: 16,
            replication_factor: 3,
        })
        .await
        .expect("assign partitions");

    // Node 1 acquires partition 0 lease [10_000, 13_000).
    let grant = leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 1,
            now_ms: 10_000,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("initial acquire");
    assert!(matches!(grant, ControlResponse::LeaseGranted(ref a) if a.epoch == 1 && a.leader == Some(1)));

    // NEGATIVE CONTROL: competing candidates MUST be rejected while now_ms < lease_expires_ms.
    for (candidate, now_ms) in [(2u64, 10_500u64), (3u64, 12_999u64), (1u64, 12_999u64)] {
        let resp = leader
            .write(ControlCommand::AcquireLease {
                partition: 0,
                candidate,
                now_ms,
                lease_duration_ms: 3_000,
            })
            .await
            .expect("apply rejected acquire");
        match resp {
            ControlResponse::Rejected(err) => {
                assert_eq!(err.code, "Conflict");
                assert!(
                    err.message.contains("still active"),
                    "unexpected rejection message: {}",
                    err.message
                );
            }
            other => panic!(
                "NEGATIVE CONTROL FAILED: candidate {candidate} at {now_ms}ms should be rejected, got {other:?}"
            ),
        }
    }

    // Stale-epoch renew and wrong-leader renew must also be rejected.
    let stale = leader
        .write(ControlCommand::RenewLease {
            partition: 0,
            leader: 1,
            epoch: 0,
            now_ms: 11_000,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("stale renew");
    assert!(matches!(stale, ControlResponse::Rejected(ref e) if e.code == "Conflict"));

    let wrong_leader = leader
        .write(ControlCommand::RenewLease {
            partition: 0,
            leader: 2,
            epoch: 1,
            now_ms: 11_000,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("wrong leader renew");
    assert!(matches!(wrong_leader, ControlResponse::Rejected(ref e) if e.code == "AccessDenied"));

    // State must still reflect node 1 at epoch 1.
    let snap = leader.read_state().await;
    let p0 = &snap.partitions[&0];
    assert_eq!(p0.leader, Some(1));
    assert_eq!(p0.epoch, 1);
    assert_eq!(p0.lease_expires_ms, 13_000);

    // At exact expiry (now_ms == 13_000), node 2 cleanly takes over at epoch 2.
    let takeover = leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 2,
            now_ms: 13_000,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("takeover after expiry");
    match takeover {
        ControlResponse::LeaseGranted(a) => {
            assert_eq!(a.leader, Some(2));
            assert_eq!(a.epoch, 2);
            assert_eq!(a.lease_expires_ms, 16_000);
        }
        other => panic!("expected takeover LeaseGranted, got {other:?}"),
    }

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn leader_failover_and_restart_persistence() {
    let root = temp_dir("failover");
    let (mut nodes, dirs, members) = boot_three_node_cluster(&root).await;

    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let initial_leader_id = wait_for_leader(&refs, Duration::from_secs(10)).await;
    {
        let leader = find_node(&nodes, initial_leader_id);
        register_three_racks(leader, &members).await;
        leader
            .write(ControlCommand::AssignPartitions {
                num_partitions: 32,
                replication_factor: 3,
            })
            .await
            .expect("assign partitions");
        let grant = leader
            .write(ControlCommand::AcquireLease {
                partition: 0,
                candidate: initial_leader_id,
                now_ms: 20_000,
                lease_duration_ms: 3_000,
            })
            .await
            .expect("initial lease");
        assert!(matches!(grant, ControlResponse::LeaseGranted(ref a) if a.epoch == 1 && a.lease_expires_ms == 23_000));
    }

    // Ensure followers have replicated partition 0 epoch 1 before killing the leader.
    for n in &nodes {
        wait_for_state(n, Duration::from_secs(5), |s| {
            s.partitions.get(&0).map(|p| p.epoch == 1).unwrap_or(false)
        })
        .await;
    }

    // Stop/kill the current Raft leader.
    let leader_pos = nodes
        .iter()
        .position(|n| n.node_id() == initial_leader_id)
        .expect("leader index");
    let killed = nodes.remove(leader_pos);
    let killed_addr = killed.addr();
    let killed_dir = dirs[(initial_leader_id - 1) as usize].clone();
    killed.shutdown().await.expect("shutdown killed leader");

    // Remaining 2 nodes must elect a new Raft leader.
    let remaining_refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let new_leader_id = wait_for_leader(&remaining_refs, Duration::from_secs(10)).await;
    assert_ne!(new_leader_id, initial_leader_id);

    let new_leader = find_node(&nodes, new_leader_id);
    let snap_before = new_leader.read_state().await;
    assert_eq!(snap_before.nodes.len(), 3);
    assert_eq!(snap_before.partitions.len(), 32);
    assert_eq!(snap_before.partitions[&0].epoch, 1);

    // Before old lease expires (22_999 < 23_000), failover handover must still be rejected.
    let too_early = new_leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: new_leader_id,
            now_ms: 22_999,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("early failover acquire");
    assert!(matches!(too_early, ControlResponse::Rejected(ref e) if e.code == "Conflict"));

    // At 23_000ms (lease expired), handover succeeds with strictly monotonic epoch 2.
    let handover = new_leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: new_leader_id,
            now_ms: 23_000,
            lease_duration_ms: 3_000,
        })
        .await
        .expect("failover lease handover");
    match handover {
        ControlResponse::LeaseGranted(a) => {
            assert_eq!(a.leader, Some(new_leader_id));
            assert_eq!(a.epoch, 2);
            assert_eq!(a.lease_expires_ms, 26_000);
        }
        other => panic!("expected handover LeaseGranted, got {other:?}"),
    }

    // Verify `<data-dir>/cluster/` files exist on disk.
    assert!(killed_dir.join("cluster").join("raft_log.json").is_file());
    assert!(killed_dir.join("cluster").join("raft_sm.json").is_file());

    // Restart the previously stopped node from `<data-dir>/cluster/` on its original address.
    let restarted = ControlPlaneNode::start(
        initial_leader_id,
        killed_addr,
        &killed_dir,
        fast_config(),
    )
    .await
    .expect("restart stopped node from persisted cluster dir");

    // Immediately after restart, it already has its persisted membership & partition map,
    // and then catches up to epoch 2 from the surviving Raft leader.
    let caught_up = wait_for_state(&restarted, Duration::from_secs(10), |s| {
        s.nodes.len() == 3
            && s.partitions.len() == 32
            && s.partitions
                .get(&0)
                .map(|p| p.epoch == 2 && p.leader == Some(new_leader_id))
                .unwrap_or(false)
    })
    .await;
    assert_eq!(caught_up.partitions[&0].lease_expires_ms, 26_000);

    restarted.shutdown().await.expect("shutdown restarted node");
    for n in nodes {
        n.shutdown().await.expect("shutdown remaining node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn single_node_mode_creates_no_cluster_dir() {
    let dir = temp_dir("single_node");
    let _state = S3ServiceState::with_data_dir(&dir);
    assert!(
        !dir.join("cluster").exists(),
        "single-node mode must not create <data-dir>/cluster/"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
