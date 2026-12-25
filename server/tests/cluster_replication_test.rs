//! Integration tests for #799 Step 3: log shipping, 3-replica quorum durability,
//! epoch fencing, follower restart idempotency, and negative controls.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use openraft::BasicNode;
use s3_server::cluster::replication::{
    ReplicateRequest, ReplicateResponse, ReplicationError, ReplicationFaults, ReplicationFrame,
    ReplicationOp,
};
use s3_server::cluster::rpc::send_replicate_frame;
use s3_server::cluster::{
    ClusterSnapshot, ControlCommand, ControlPlaneConfig, ControlPlaneNode, ControlResponse, NodeId,
    NodeInfo, NodeStatus,
};
use s3_server::Durability;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> PathBuf {
    let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_repl_test_{}_{}_{}",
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

async fn setup_partition_zero(
    nodes: &[ControlPlaneNode],
    members: &BTreeMap<NodeId, BasicNode>,
    partition_leader: NodeId,
    now_ms: u64,
) {
    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let raft_leader_id = wait_for_leader(&refs, Duration::from_secs(10)).await;
    let raft_leader = find_node(nodes, raft_leader_id);

    let racks = ["rack-a", "rack-b", "rack-c"];
    for (idx, (&id, basic)) in members.iter().enumerate() {
        let resp = raft_leader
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

    let assigned = raft_leader
        .write(ControlCommand::AssignPartitions {
            num_partitions: 8,
            replication_factor: 3,
        })
        .await
        .expect("assign partitions");
    assert_eq!(assigned, ControlResponse::PartitionsAssigned { count: 8 });

    let grant = raft_leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: partition_leader,
            now_ms,
            lease_duration_ms: 5_000,
        })
        .await
        .expect("acquire partition 0 lease");
    assert!(matches!(grant, ControlResponse::LeaseGranted(ref a) if a.epoch == 1 && a.leader == Some(partition_leader)));

    for n in nodes {
        wait_for_state(n, Duration::from_secs(5), |s| {
            s.partitions
                .get(&0)
                .map(|p| p.epoch == 1 && p.leader == Some(partition_leader))
                .unwrap_or(false)
        })
        .await;
    }
}

#[tokio::test]
async fn three_node_group_write_survives_leader_and_follower_kill() {
    let root = temp_dir("group_survives_kill");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_partition_zero(&nodes, &members, 1, 10_000).await;

    let leader = find_node(&nodes, 1);

    // 1. Plain Put under Group durability (2/3 quorum).
    let r1 = leader
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "alpha".to_string(),
                value: b"hello-v1".to_vec(),
                etag: "etag-1".to_string(),
            },
            Durability::Group,
            10_100,
        )
        .await
        .expect("group Put alpha must succeed");
    assert_eq!(r1.frame.epoch, 1);
    assert_eq!(r1.frame.seq, 1);
    assert!(r1.acked_replicas.len() >= 2);

    // 2. ConditionalPut (If-None-Match: *) on existing key must fail precondition.
    let conflict = leader
        .replicate_write(
            0,
            ReplicationOp::ConditionalPut {
                key: "alpha".to_string(),
                value: b"should-not-overwrite".to_vec(),
                etag: "etag-bad".to_string(),
                if_none_match: true,
                if_match: None,
            },
            Durability::Group,
            10_150,
        )
        .await;
    assert!(matches!(conflict, Err(ReplicationError::PreconditionFailed { .. })));

    // 3. ConditionalPut (If-Match: etag-1) succeeds and advances seq to 2.
    let r2 = leader
        .replicate_write(
            0,
            ReplicationOp::ConditionalPut {
                key: "alpha".to_string(),
                value: b"hello-v2".to_vec(),
                etag: "etag-2".to_string(),
                if_none_match: false,
                if_match: Some("etag-1".to_string()),
            },
            Durability::Group,
            10_200,
        )
        .await
        .expect("conditional Put alpha must succeed");
    assert_eq!(r2.frame.seq, 2);

    // 4. Put + ConditionalDelete on a second key.
    let r3 = leader
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "beta".to_string(),
                value: b"temp-data".to_vec(),
                etag: "etag-b1".to_string(),
            },
            Durability::Group,
            10_250,
        )
        .await
        .expect("group Put beta must succeed");
    assert_eq!(r3.frame.seq, 3);

    let r4 = leader
        .replicate_write(
            0,
            ReplicationOp::ConditionalDelete {
                key: "beta".to_string(),
                if_match: Some("etag-b1".to_string()),
            },
            Durability::Group,
            10_300,
        )
        .await
        .expect("conditional Delete beta must succeed");
    assert_eq!(r4.frame.seq, 4);

    // Kill the partition leader (node 1)!
    let leader_pos = nodes.iter().position(|n| n.node_id() == 1).unwrap();
    let killed_leader = nodes.remove(leader_pos);
    killed_leader.shutdown().await.expect("shutdown leader");

    // Verify acknowledged writes survive on the remaining majority (at least 1 surviving follower
    // has every acked write, matching AckedWriteDurableAcrossFailover).
    let mut survivors_with_all = 0usize;
    for survivor in &nodes {
        let state = survivor.replica_store().partition_state(0);
        if state.applied_seq >= 4 {
            let alpha = state.objects.get("alpha").expect("alpha must exist");
            assert_eq!(alpha.value, b"hello-v2");
            assert_eq!(alpha.etag, "etag-2");
            assert!(!state.objects.contains_key("beta"), "beta must be deleted");
            survivors_with_all += 1;
        }
    }
    assert!(
        survivors_with_all >= 1,
        "at least one surviving node in the remaining majority must hold all acknowledged writes"
    );

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn epoch_fencing_rejects_stale_leader_writes() {
    let root = temp_dir("epoch_fencing");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_partition_zero(&nodes, &members, 1, 10_000).await;

    // Capture node 1's epoch-1 assignment before failover.
    let stale_assignment = nodes[0].read_state().await.partitions[&0].clone();
    assert_eq!(stale_assignment.epoch, 1);
    assert_eq!(stale_assignment.leader, Some(1));

    // Node 1 ships a valid epoch-1 write under Strict so all 3 replicas are at (epoch=1, seq=1).
    let r1 = find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k1".to_string(),
                value: b"epoch1-val".to_vec(),
                etag: "e1".to_string(),
            },
            Durability::Strict,
            10_500,
        )
        .await
        .expect("epoch 1 write must succeed");
    assert_eq!(r1.frame.epoch, 1);
    assert_eq!(r1.frame.seq, 1);

    // Lease expires at 15_000; node 2 acquires epoch 2 via the Raft control plane.
    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let raft_leader_id = wait_for_leader(&refs, Duration::from_secs(10)).await;
    let raft_leader = find_node(&nodes, raft_leader_id);
    let handover = raft_leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 2,
            now_ms: 15_000,
            lease_duration_ms: 5_000,
        })
        .await
        .expect("acquire epoch 2 lease");
    assert!(matches!(handover, ControlResponse::LeaseGranted(ref a) if a.epoch == 2 && a.leader == Some(2)));

    // Wait for node 2 to observe its epoch-2 lease.
    wait_for_state(find_node(&nodes, 2), Duration::from_secs(5), |s| {
        s.partitions
            .get(&0)
            .map(|p| p.epoch == 2 && p.leader == Some(2))
            .unwrap_or(false)
    })
    .await;

    // Node 2 writes at epoch 2 under Strict, advancing followers' max_seen_epoch to 2.
    let r2 = find_node(&nodes, 2)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k1".to_string(),
                value: b"epoch2-val".to_vec(),
                etag: "e2".to_string(),
            },
            Durability::Strict,
            15_100,
        )
        .await
        .expect("epoch 2 write must succeed");
    assert_eq!(r2.frame.epoch, 2);

    // Now stale leader (node 1, believing it still has epoch 1) tries to ship a write at epoch 1
    // directly to follower node 3 over the cluster RPC endpoint.
    let stale_req = ReplicateRequest {
        frame: ReplicationFrame {
            partition: 0,
            epoch: 1,
            seq: 2,
            op: ReplicationOp::Put {
                key: "k1".to_string(),
                value: b"stale-overwrite".to_vec(),
                etag: "e-stale".to_string(),
            },
        },
        durability: Durability::Group,
    };
    let resp = send_replicate_frame(&find_node(&nodes, 3).addr().to_string(), &stale_req)
        .await
        .expect("rpc transport must succeed");
    assert_eq!(
        resp,
        ReplicateResponse::Rejected(ReplicationError::StaleEpoch {
            partition: 0,
            expected: 2,
            got: 1,
        }),
        "follower must reject stale-epoch write with StaleEpoch"
    );

    // Follower 3's data must remain untouched at epoch 2.
    let f3_state = find_node(&nodes, 3).replica_store().partition_state(0);
    assert_eq!(f3_state.max_seen_epoch, 2);
    let obj = f3_state.objects.get("k1").expect("k1 must exist");
    assert_eq!(obj.value, b"epoch2-val");
    assert_eq!(obj.etag, "e2");

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn quorum_thresholds_strict_vs_group_vs_fast() {
    let root = temp_dir("quorum_thresholds");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_partition_zero(&nodes, &members, 1, 10_000).await;

    // All 3 nodes healthy: Strict succeeds (3/3).
    find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k-all-up".to_string(),
                value: b"v1".to_vec(),
                etag: "e1".to_string(),
            },
            Durability::Strict,
            10_100,
        )
        .await
        .expect("Strict must succeed with 3/3 nodes up");

    // Kill 1 follower (node 3): 2/3 nodes up.
    let pos3 = nodes.iter().position(|n| n.node_id() == 3).unwrap();
    nodes.remove(pos3).shutdown().await.expect("shutdown node 3");

    // Group must SUCCEED (2/3 quorum met).
    find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k-one-down-group".to_string(),
                value: b"v2".to_vec(),
                etag: "e2".to_string(),
            },
            Durability::Group,
            10_200,
        )
        .await
        .expect("Group must succeed with 1 follower down (2/3)");

    // Strict must FAIL (needs 3/3, only 2/3 reachable).
    let strict_err = find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k-one-down-strict".to_string(),
                value: b"v3".to_vec(),
                etag: "e3".to_string(),
            },
            Durability::Strict,
            10_300,
        )
        .await;
    assert!(
        matches!(
            strict_err,
            Err(ReplicationError::QuorumNotMet {
                partition: 0,
                required_acks: 3,
                received_acks: 2,
                durability: Durability::Strict,
                ..
            })
        ),
        "expected Strict QuorumNotMet (3 required, 2 received), got {strict_err:?}"
    );

    // Kill 2nd follower (node 2): 1/3 nodes up (only leader).
    let pos2 = nodes.iter().position(|n| n.node_id() == 2).unwrap();
    nodes.remove(pos2).shutdown().await.expect("shutdown node 2");

    // Group must FAIL (needs 2/3, only 1/3 reachable).
    let group_err = find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k-two-down-group".to_string(),
                value: b"v4".to_vec(),
                etag: "e4".to_string(),
            },
            Durability::Group,
            10_400,
        )
        .await;
    assert!(
        matches!(
            group_err,
            Err(ReplicationError::QuorumNotMet {
                partition: 0,
                required_acks: 2,
                received_acks: 1,
                durability: Durability::Group,
                ..
            })
        ),
        "expected Group QuorumNotMet (2 required, 1 received), got {group_err:?}"
    );

    // Fast must SUCCEED (leader local write only, 0 follower acks required).
    let fast_ok = find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "k-two-down-fast".to_string(),
                value: b"v5".to_vec(),
                etag: "e5".to_string(),
            },
            Durability::Fast,
            10_500,
        )
        .await
        .expect("Fast must succeed even with 2 followers down");
    assert_eq!(fast_ok.acked_replicas, vec![1]);

    for n in nodes {
        n.shutdown().await.expect("shutdown remaining node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn follower_restart_preserves_epoch_fence_and_idempotent_replay() {
    let root = temp_dir("follower_restart");
    let (mut nodes, dirs, members) = boot_three_node_cluster(&root).await;
    setup_partition_zero(&nodes, &members, 1, 10_000).await;

    // Replicate 2 writes at epoch 1 under Strict so follower 3 persists them.
    find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "doc".to_string(),
                value: b"v1".to_vec(),
                etag: "e1".to_string(),
            },
            Durability::Strict,
            10_100,
        )
        .await
        .expect("write 1");
    find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "doc".to_string(),
                value: b"v2".to_vec(),
                etag: "e2".to_string(),
            },
            Durability::Strict,
            10_200,
        )
        .await
        .expect("write 2");

    // Failover to node 2 at epoch 2 and ship write 3 under Strict.
    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let raft_leader_id = wait_for_leader(&refs, Duration::from_secs(10)).await;
    let raft_leader = find_node(&nodes, raft_leader_id);
    raft_leader
        .write(ControlCommand::AcquireLease {
            partition: 0,
            candidate: 2,
            now_ms: 15_000,
            lease_duration_ms: 5_000,
        })
        .await
        .expect("acquire epoch 2");
    wait_for_state(find_node(&nodes, 2), Duration::from_secs(5), |s| {
        s.partitions
            .get(&0)
            .map(|p| p.epoch == 2 && p.leader == Some(2))
            .unwrap_or(false)
    })
    .await;

    let r3 = find_node(&nodes, 2)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "doc".to_string(),
                value: b"v3-epoch2".to_vec(),
                etag: "e3".to_string(),
            },
            Durability::Strict,
            15_100,
        )
        .await
        .expect("write 3 at epoch 2");
    assert_eq!(r3.frame.epoch, 2);
    assert_eq!(r3.frame.seq, 3);

    // Verify persisted AWN3 partition volume and repl_meta exist under `<data-dir>/cluster/partitions/p0000/`
    // and legacy p0.json is NOT written (#897, Owner Decision Option A).
    let node3_dir = dirs[2].clone();
    let p0_dir = node3_dir.join("cluster").join("partitions").join("p0000");
    assert!(
        p0_dir.join("gen_00000001").join("volume_0001.dat").is_file(),
        "follower must persist AWN3 volume under <data-dir>/cluster/partitions/p0000/gen_00000001/volume_0001.dat"
    );
    assert!(
        p0_dir.join("repl_meta.0").is_file() || p0_dir.join("repl_meta.1").is_file(),
        "follower must persist repl_meta checkpoint under <data-dir>/cluster/partitions/p0000/"
    );
    assert!(
        !node3_dir.join("cluster").join("replication").join("p0.json").exists(),
        "legacy p0.json must not be created"
    );

    // Stop and restart follower node 3 on the exact same address and data dir.
    let pos3 = nodes.iter().position(|n| n.node_id() == 3).unwrap();
    let node3 = nodes.remove(pos3);
    let node3_addr = node3.addr();
    node3.shutdown().await.expect("shutdown node 3");

    let restarted = ControlPlaneNode::start(3, node3_addr, &node3_dir, fast_config())
        .await
        .expect("restart follower node 3");

    // Verify state survived restart.
    let state = restarted.replica_store().partition_state(0);
    assert_eq!(state.max_seen_epoch, 2);
    assert_eq!(state.applied_seq, 3);
    assert_eq!(state.log.len(), 3);
    assert_eq!(state.objects["doc"].value, b"v3-epoch2");

    // 1. Stale epoch 1 MUST still be rejected after restart!
    let stale = send_replicate_frame(
        &restarted.addr().to_string(),
        &ReplicateRequest {
            frame: ReplicationFrame {
                partition: 0,
                epoch: 1,
                seq: 4,
                op: ReplicationOp::Put {
                    key: "doc".to_string(),
                    value: b"stale-after-restart".to_vec(),
                    etag: "e-stale".to_string(),
                },
            },
            durability: Durability::Group,
        },
    )
    .await
    .expect("rpc call");
    assert_eq!(
        stale,
        ReplicateResponse::Rejected(ReplicationError::StaleEpoch {
            partition: 0,
            expected: 2,
            got: 1,
        })
    );

    // 2. Duplicate (epoch=2, seq=3) delivery MUST be acked idempotently without re-applying.
    let dup = send_replicate_frame(
        &restarted.addr().to_string(),
        &ReplicateRequest {
            frame: r3.frame.clone(),
            durability: Durability::Group,
        },
    )
    .await
    .expect("duplicate rpc call");
    assert_eq!(
        dup,
        ReplicateResponse::Ack {
            partition: 0,
            epoch: 2,
            seq: 3,
            duplicate: true,
            synced: true,
        }
    );
    let after_dup = restarted.replica_store().partition_state(0);
    assert_eq!(after_dup.log.len(), 3, "duplicate must not append a second log entry");
    assert_eq!(after_dup.applied_seq, 3);

    // 3. Next sequential frame (epoch=2, seq=4) applies cleanly.
    let next = send_replicate_frame(
        &restarted.addr().to_string(),
        &ReplicateRequest {
            frame: ReplicationFrame {
                partition: 0,
                epoch: 2,
                seq: 4,
                op: ReplicationOp::Delete {
                    key: "doc".to_string(),
                },
            },
            durability: Durability::Group,
        },
    )
    .await
    .expect("next seq rpc call");
    assert_eq!(
        next,
        ReplicateResponse::Ack {
            partition: 0,
            epoch: 2,
            seq: 4,
            duplicate: false,
            synced: true,
        }
    );
    let after_next = restarted.replica_store().partition_state(0);
    assert_eq!(after_next.applied_seq, 4);
    assert!(!after_next.objects.contains_key("doc"));

    restarted.shutdown().await.expect("shutdown restarted");
    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn negative_control_disabling_epoch_fencing_allows_stale_overwrite() {
    let root = temp_dir("neg_ctrl_fence");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_partition_zero(&nodes, &members, 1, 10_000).await;

    // Advance follower 3 to epoch 2.
    let f3 = find_node(&nodes, 3);
    f3.replica_store()
        .apply_frame(
            ReplicationFrame {
                partition: 0,
                epoch: 2,
                seq: 1,
                op: ReplicationOp::Put {
                    key: "k".to_string(),
                    value: b"epoch2-good".to_vec(),
                    etag: "e2".to_string(),
                },
            },
            Durability::Group,
        )
        .expect("epoch 2 apply");

    // Control: with epoch fencing enabled (default), epoch 1 is rejected.
    let fenced = f3.replica_store().apply_frame(
        ReplicationFrame {
            partition: 0,
            epoch: 1,
            seq: 2,
            op: ReplicationOp::Put {
                key: "k".to_string(),
                value: b"epoch1-corrupt".to_vec(),
                etag: "e1".to_string(),
            },
        },
        Durability::Group,
    );
    assert!(matches!(fenced, Err(ReplicationError::StaleEpoch { expected: 2, got: 1, .. })));

    // NEGATIVE CONTROL: disabling epoch fencing causes the safety invariant to FAIL
    // (stale epoch 1 overwrites epoch 2 data).
    f3.replica_store().set_faults(ReplicationFaults {
        disable_epoch_fencing: true,
        disable_quorum_wait: false,
    });
    let bypassed = f3.replica_store().apply_frame(
        ReplicationFrame {
            partition: 0,
            epoch: 1,
            seq: 2,
            op: ReplicationOp::Put {
                key: "k".to_string(),
                value: b"epoch1-corrupt".to_vec(),
                etag: "e1".to_string(),
            },
        },
        Durability::Group,
    );
    assert!(
        bypassed.is_ok(),
        "negative control must prove disabling epoch fencing allows stale epoch 1 write"
    );
    assert_eq!(
        f3.replica_store().partition_state(0).objects["k"].value,
        b"epoch1-corrupt",
        "negative control must observe safety violation (epoch 2 overwritten by stale epoch 1)"
    );

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn negative_control_disabling_quorum_wait_loses_acked_write_on_leader_kill() {
    let root = temp_dir("neg_ctrl_quorum");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_partition_zero(&nodes, &members, 1, 10_000).await;

    // Kill both followers so quorum (2/3) is impossible.
    let pos3 = nodes.iter().position(|n| n.node_id() == 3).unwrap();
    nodes.remove(pos3).shutdown().await.expect("shutdown node 3");
    let pos2 = nodes.iter().position(|n| n.node_id() == 2).unwrap();
    nodes.remove(pos2).shutdown().await.expect("shutdown node 2");

    // Control: with quorum wait enabled (default), Group write MUST fail.
    let err = find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "must-not-ack".to_string(),
                value: b"safe".to_vec(),
                etag: "e1".to_string(),
            },
            Durability::Group,
            10_100,
        )
        .await;
    assert!(matches!(err, Err(ReplicationError::QuorumNotMet { .. })));

    // NEGATIVE CONTROL: disabling quorum wait causes Group write to falsely succeed with 0 followers,
    // violating 3-replica quorum durability.
    find_node(&nodes, 1)
        .replica_store()
        .set_faults(ReplicationFaults {
            disable_epoch_fencing: false,
            disable_quorum_wait: true,
        });
    let false_ok = find_node(&nodes, 1)
        .replicate_write(
            0,
            ReplicationOp::Put {
                key: "falsely-acked".to_string(),
                value: b"lost-on-crash".to_vec(),
                etag: "e2".to_string(),
            },
            Durability::Group,
            10_200,
        )
        .await;
    let receipt = false_ok.expect("negative control: disabled quorum wait falsely returns Ok");
    assert_eq!(
        receipt.acked_replicas.len(),
        1,
        "negative control must prove write was falsely acked on only 1/3 replicas"
    );

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}
