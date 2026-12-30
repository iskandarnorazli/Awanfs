//! Integration tests for #799 Step 5: background anti-entropy catch-up repair,
//! rack-aware partition rebalancing on node join, node drain with graceful
//! `epoch + 1` lease handover, and negative-control proof for two-phase catch-up.

use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use openraft::BasicNode;
use s3_server::cluster::repair::{RepairError, RepairFaults};
use s3_server::cluster::router::{
    partition_for_key, scoped_key, ClusterRequest, ClusterResponse, ReadConsistency, RouterError,
};
use s3_server::cluster::{
    ClusterSnapshot, ControlCommand, ControlPlaneConfig, ControlPlaneNode, ControlResponse, NodeId,
    NodeInfo, NodeStatus, PartitionId,
};
use s3_server::Durability;

static TEST_COUNTER: AtomicU64 = AtomicU64::new(1);

fn temp_dir(label: &str) -> PathBuf {
    let seq = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_step5_test_{}_{}_{}",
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
        members.insert(
            id,
            BasicNode {
                addr: node.addr().to_string(),
            },
        );
        dirs.push(dir);
        nodes.push(node);
    }

    nodes[0]
        .initialize(members.clone())
        .await
        .expect("initialize 3-node cluster");

    (nodes, dirs, members)
}

async fn wait_for_raft_leader(nodes: &[&ControlPlaneNode], timeout: Duration) -> NodeId {
    let deadline = Instant::now() + timeout;
    loop {
        for n in nodes {
            if n.is_leader() {
                let id = n.node_id();
                let agreeing = nodes
                    .iter()
                    .filter(|m| m.current_leader() == Some(id))
                    .count();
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

fn is_raft_leader_redirect_error(err: &str) -> bool {
    err.contains("has to forward request to:")
        || err.contains("ForwardToLeader")
        || err.contains("not leader")
}

async fn write_to_raft_leader(
    nodes: &[ControlPlaneNode],
    cmd: ControlCommand,
) -> Result<ControlResponse, String> {
    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::from_millis(100));
        let raft_leader_id = wait_for_raft_leader(&refs, remaining).await;
        match find_node(nodes, raft_leader_id).write(cmd.clone()).await {
            Ok(resp) => return Ok(resp),
            Err(e) if is_raft_leader_redirect_error(&e) && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn add_member_to_raft_leader(
    nodes: &[ControlPlaneNode],
    info: NodeInfo,
    promote_voter: bool,
) -> Result<(), String> {
    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .unwrap_or(Duration::from_millis(100));
        let raft_leader_id = wait_for_raft_leader(&refs, remaining).await;
        match find_node(nodes, raft_leader_id)
            .add_member(info.clone(), promote_voter)
            .await
        {
            Ok(()) => return Ok(()),
            Err(e) if is_raft_leader_redirect_error(&e) && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

async fn setup_cluster_with_leader(
    nodes: &[ControlPlaneNode],
    members: &BTreeMap<NodeId, BasicNode>,
    num_partitions: u32,
    partition_leader: NodeId,
    now_ms: u64,
    lease_duration_ms: u64,
) {
    let racks = ["rack-a", "rack-b", "rack-c"];
    for (idx, (&id, basic)) in members.iter().enumerate() {
        let resp = write_to_raft_leader(
            nodes,
            ControlCommand::RegisterNode(NodeInfo {
                id,
                addr: basic.addr.clone(),
                rack: racks[idx].to_string(),
                status: NodeStatus::Healthy,
            }),
        )
        .await
        .expect("register node");
        assert_eq!(resp, ControlResponse::Ok);
    }

    let assigned = write_to_raft_leader(
        nodes,
        ControlCommand::AssignPartitions {
            num_partitions,
            replication_factor: 3,
        },
    )
    .await
    .expect("assign partitions");
    assert_eq!(
        assigned,
        ControlResponse::PartitionsAssigned {
            count: num_partitions as usize
        }
    );

    for p in 0..num_partitions {
        let grant = write_to_raft_leader(
            nodes,
            ControlCommand::AcquireLease {
                partition: p,
                candidate: partition_leader,
                now_ms,
                lease_duration_ms,
            },
        )
        .await
        .expect("acquire partition lease");
        assert!(matches!(
            grant,
            ControlResponse::LeaseGranted(ref a) if a.epoch == 1 && a.leader == Some(partition_leader)
        ));
    }

    for n in nodes {
        wait_for_state(n, Duration::from_secs(5), |s| {
            s.partitions.len() == num_partitions as usize
                && s.partitions
                    .values()
                    .all(|p| p.epoch == 1 && p.leader == Some(partition_leader))
        })
        .await;
    }
}

/// Find a key that hashes to `target_partition` for `bucket` under `num_partitions`.
fn key_for_partition(bucket: &str, target_partition: PartitionId, num_partitions: u32, salt: u32) -> String {
    for i in 0..10_000u32 {
        let candidate = format!("obj-p{target_partition}-s{salt}-{i}");
        if partition_for_key(bucket, &candidate, num_partitions) == target_partition {
            return candidate;
        }
    }
    panic!("failed to find key for partition {target_partition}");
}

/// Test 1: Lagging / restarted follower catch-up repair.
/// Stop follower 3, commit 20 `group` writes (including deletes and conditional updates) on nodes 1 & 2,
/// restart follower 3, run anti-entropy repair, and verify exact `applied_seq`, matching state digest,
/// and identical values/ETags for all 20 keys.
#[tokio::test]
async fn lagging_restarted_follower_catchup_repair() {
    let root = temp_dir("lagging_repair");
    let (mut nodes, dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 1, 1, 10_000, 30_000).await;

    let bucket = "repair-bucket";
    // Commit an initial write while all 3 nodes are online.
    let init_resp = find_node(&nodes, 1)
        .handle_request(
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: "seed-key".to_string(),
                value: b"seed-value".to_vec(),
                etag: "etag-seed".to_string(),
                durability: Durability::Strict,
            },
            10_050,
        )
        .await
        .expect("seed write must succeed");
    assert!(matches!(init_resp, ClusterResponse::PutOk { seq: 1, .. }));

    // Stop follower 3 cleanly while remembering its bind address and data dir.
    let node3 = nodes.remove(2);
    assert_eq!(node3.node_id(), 3);
    let node3_addr = node3.addr();
    let node3_dir = dirs[2].clone();
    node3.shutdown().await.expect("shutdown follower 3");

    // Commit 20 Durability::Group writes on surviving nodes 1 & 2:
    // - 14 PUTs (keys k0..k13)
    // - 3 conditional updates (If-None-Match: * on k14, If-Match overwrite on k0 and k1)
    // - 3 DELETEs (k2, k3, and conditional delete on k4)
    let mut expected_live: BTreeMap<String, (Vec<u8>, String)> = BTreeMap::new();
    expected_live.insert(
        "seed-key".to_string(),
        (b"seed-value".to_vec(), "etag-seed".to_string()),
    );

    let mut now_ms = 10_100u64;
    for i in 0..14u32 {
        let key = format!("k{i}");
        let val = format!("value-{i}").into_bytes();
        let etag = format!("etag-{i}");
        let resp = find_node(&nodes, 1)
            .handle_request(
                ClusterRequest::Put {
                    bucket: bucket.to_string(),
                    key: key.clone(),
                    value: val.clone(),
                    etag: etag.clone(),
                    durability: Durability::Group,
                },
                now_ms,
            )
            .await
            .expect("group PUT with 2/3 nodes must succeed");
        assert!(matches!(resp, ClusterResponse::PutOk { .. }));
        expected_live.insert(key, (val, etag));
        now_ms += 10;
    }

    // 15th write: ConditionalPut If-None-Match: *
    find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: "k14".to_string(),
                value: b"cas-created".to_vec(),
                etag: "etag-14".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            now_ms,
        )
        .await
        .expect("conditional create must succeed");
    expected_live.insert(
        "k14".to_string(),
        (b"cas-created".to_vec(), "etag-14".to_string()),
    );
    now_ms += 10;

    // 16th & 17th writes: ConditionalPut If-Match overwrites on k0 and k1
    for (k, old_etag, new_val, new_etag) in [
        ("k0", "etag-0", b"value-0-v2".to_vec(), "etag-0-v2"),
        ("k1", "etag-1", b"value-1-v2".to_vec(), "etag-1-v2"),
    ] {
        find_node(&nodes, 1)
            .handle_request(
                ClusterRequest::ConditionalPut {
                    bucket: bucket.to_string(),
                    key: k.to_string(),
                    value: new_val.clone(),
                    etag: new_etag.to_string(),
                    if_none_match: false,
                    if_match: Some(old_etag.to_string()),
                    durability: Durability::Group,
                },
                now_ms,
            )
            .await
            .expect("conditional update must succeed");
        expected_live.insert(k.to_string(), (new_val, new_etag.to_string()));
        now_ms += 10;
    }

    // 18th & 19th writes: plain DELETEs on k2 and k3
    for k in ["k2", "k3"] {
        find_node(&nodes, 1)
            .handle_request(
                ClusterRequest::Delete {
                    bucket: bucket.to_string(),
                    key: k.to_string(),
                    durability: Durability::Group,
                },
                now_ms,
            )
            .await
            .expect("group DELETE must succeed");
        expected_live.remove(k);
        now_ms += 10;
    }

    // 20th write: ConditionalDelete If-Match on k4
    find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalDelete {
                bucket: bucket.to_string(),
                key: "k4".to_string(),
                if_match: Some("etag-4".to_string()),
                durability: Durability::Group,
            },
            now_ms,
        )
        .await
        .expect("conditional delete must succeed");
    expected_live.remove("k4");
    now_ms += 10;

    let leader_state = find_node(&nodes, 1).replica_store().partition_state(0);
    assert_eq!(leader_state.applied_seq, 21, "1 seed + 20 group writes = seq 21");

    // Restart follower 3 on the same address and data dir.
    let restarted_node3 = ControlPlaneNode::start(3, node3_addr, &node3_dir, fast_config())
        .await
        .expect("restart follower 3");
    let before_repair = restarted_node3.replica_store().partition_state(0);
    assert_eq!(
        before_repair.applied_seq, 1,
        "restarted follower 3 must still be at seq 1 before anti-entropy repair"
    );
    nodes.push(restarted_node3);

    // Wait for restarted node 3's control plane to rejoin.
    wait_for_state(find_node(&nodes, 3), Duration::from_secs(5), |s| {
        s.partitions.get(&0).and_then(|p| p.leader) == Some(1)
    })
    .await;

    // Run leader-driven anti-entropy repair on node 1.
    let report = find_node(&nodes, 1).run_repair_cycle(now_ms).await;
    assert_eq!(report.partitions_checked, 1);
    assert_eq!(report.partitions_repaired, 1);
    assert_eq!(report.frames_shipped, 20, "must ship all 20 missed frames");
    assert!(report.results.iter().all(|r| r.errors.is_empty()));

    let metrics = find_node(&nodes, 1).repair().metrics();
    assert_eq!(metrics.frames_repaired, 20);
    assert_eq!(metrics.partitions_repaired, 1);
    assert_eq!(metrics.repair_errors, 0);

    // Verify follower 3 caught up to exact applied_seq, digest, and all 20 keys (including deletes).
    let after_repair = find_node(&nodes, 3).replica_store().partition_state(0);
    assert_eq!(after_repair.applied_seq, leader_state.applied_seq);
    assert_eq!(after_repair.state_digest(), leader_state.state_digest());
    assert_eq!(after_repair.objects.len(), expected_live.len());

    for (k, (exp_val, exp_etag)) in &expected_live {
        let full = scoped_key(bucket, k);
        let obj = after_repair
            .objects
            .get(&full)
            .unwrap_or_else(|| panic!("follower 3 missing live key {k}"));
        assert_eq!(&obj.value, exp_val, "value mismatch for {k}");
        assert_eq!(&obj.etag, exp_etag, "etag mismatch for {k}");
    }
    for deleted in ["k2", "k3", "k4"] {
        let full = scoped_key(bucket, deleted);
        assert!(
            !after_repair.objects.contains_key(&full),
            "deleted key {deleted} must be absent on follower 3"
        );
    }

    // Follower read on node 3 must now serve locally with exact values.
    let f_read = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: "k0".to_string(),
                consistency: ReadConsistency::Follower,
            },
            now_ms + 50,
        )
        .await
        .expect("follower read on repaired node 3 must succeed");
    assert!(matches!(
        f_read,
        ClusterResponse::GetOk {
            ref value,
            ref etag,
            served_by: 3,
            follower_read: true,
            ..
        } if value == b"value-0-v2" && etag == "etag-0-v2"
    ));

    find_node(&nodes, 1)
        .verify_partition_consistency(0)
        .await
        .expect("all 3 replicas must be consistent after repair");

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 2: Node join & rack-aware rebalancing.
/// Start a 3-node cluster, write keys across all 12 partitions, add node 4 in rack-d,
/// run rebalance, and verify node 4 catches up BEFORE old replicas are removed, all partitions
/// remain readable/writable with zero data loss, and placement is balanced across all 4 nodes.
#[tokio::test]
async fn node_join_rack_aware_rebalancing() {
    let root = temp_dir("node_join_rebalance");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    let num_partitions = 12u32;
    setup_cluster_with_leader(&nodes, &members, num_partitions, 1, 20_000, 60_000).await;

    let bucket = "rebalance-bucket";
    let mut written: Vec<(String, Vec<u8>, String)> = Vec::new();
    let mut now_ms = 20_100u64;

    // Write 2 keys into every partition so every partition has non-empty state.
    for p in 0..num_partitions {
        for salt in 0..2u32 {
            let key = key_for_partition(bucket, p, num_partitions, salt);
            let value = format!("payload-p{p}-{salt}").into_bytes();
            let etag = format!("etag-p{p}-{salt}");
            let resp = find_node(&nodes, 2)
                .handle_request(
                    ClusterRequest::Put {
                        bucket: bucket.to_string(),
                        key: key.clone(),
                        value: value.clone(),
                        etag: etag.clone(),
                        durability: Durability::Group,
                    },
                    now_ms,
                )
                .await
                .expect("pre-rebalance PUT must succeed");
            assert!(matches!(resp, ClusterResponse::PutOk { partition, .. } if partition == p));
            written.push((key, value, etag));
            now_ms += 5;
        }
    }

    // Start node 4 in rack-d and join it to the cluster.
    let dir4 = root.join("node4");
    std::fs::create_dir_all(&dir4).expect("create node4 dir");
    let bind4: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node4 = ControlPlaneNode::start(4, bind4, &dir4, fast_config())
        .await
        .expect("start node 4");
    let node4_info = NodeInfo {
        id: 4,
        addr: node4.addr().to_string(),
        rack: "rack-d".to_string(),
        status: NodeStatus::Healthy,
    };

    add_member_to_raft_leader(&nodes, node4_info, false)
        .await
        .expect("add node 4 to cluster");
    nodes.push(node4);

    // Wait for all 4 nodes to see node 4 registered.
    for n in &nodes {
        wait_for_state(n, Duration::from_secs(5), |s| s.nodes.contains_key(&4)).await;
    }

    // Run rack-aware rebalance with leader balancing across all 4 nodes.
    let report = find_node(&nodes, 1)
        .rebalance_cluster(&[], true, now_ms, 60_000)
        .await;
    assert!(
        report.errors.is_empty(),
        "rebalance must succeed with zero errors: {:?}",
        report.errors
    );
    assert!(report.moves_completed > 0, "rebalance must move partitions to node 4");
    assert!(
        report.frames_shipped > 0,
        "node 4 must receive pre-cutover catch-up frames"
    );

    // Wait for all 4 nodes to converge on the rebalanced partition map.
    let expected_snap = find_node(&nodes, 1).read_state().await;
    for n in &nodes {
        wait_for_state(n, Duration::from_secs(5), |s| {
            s.partitions == expected_snap.partitions
        })
        .await;
    }

    // Verify balanced placement and 3 distinct racks per partition.
    let mut replica_counts: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut leader_counts: BTreeMap<NodeId, usize> = BTreeMap::new();
    for (&p, assignment) in &expected_snap.partitions {
        assert_eq!(assignment.replicas.len(), 3, "partition {p} must keep RF=3");
        let racks: HashSet<&str> = assignment
            .replicas
            .iter()
            .map(|id| expected_snap.nodes[id].rack.as_str())
            .collect();
        assert_eq!(racks.len(), 3, "partition {p} must span 3 distinct racks");
        for &id in &assignment.replicas {
            *replica_counts.entry(id).or_insert(0) += 1;
        }
        let leader = assignment.leader.expect("every partition must have a leader");
        assert!(assignment.replicas.contains(&leader));
        *leader_counts.entry(leader).or_insert(0) += 1;

        // Verify every replica in the partition has exact matching seq and state digest.
        find_node(&nodes, 1)
            .verify_partition_consistency(p)
            .await
            .unwrap_or_else(|e| panic!("partition {p} inconsistent after rebalance: {e}"));
    }

    for id in 1..=4u64 {
        assert_eq!(
            replica_counts[&id], 9,
            "node {id} must hold 9/36 partition replicas"
        );
        assert_eq!(
            leader_counts[&id], 3,
            "node {id} must lead 3/12 partitions"
        );
    }

    // Verify zero data loss: all 24 keys read back cleanly via node 4, and new writes succeed.
    now_ms += 100;
    for (key, exp_val, exp_etag) in &written {
        let resp = find_node(&nodes, 4)
            .handle_request(
                ClusterRequest::Get {
                    bucket: bucket.to_string(),
                    key: key.clone(),
                    consistency: ReadConsistency::Linearizable,
                },
                now_ms,
            )
            .await
            .expect("GET after rebalance must succeed");
        match resp {
            ClusterResponse::GetOk { value, etag, .. } => {
                assert_eq!(&value, exp_val);
                assert_eq!(&etag, exp_etag);
            }
            other => panic!("expected GetOk for {key}, got {other:?}"),
        }
    }

    // Post-rebalance writes routed via node 4 must succeed on every partition.
    for p in 0..num_partitions {
        let key = key_for_partition(bucket, p, num_partitions, 99);
        let resp = find_node(&nodes, 4)
            .handle_request(
                ClusterRequest::Put {
                    bucket: bucket.to_string(),
                    key,
                    value: b"post-rebalance-write".to_vec(),
                    etag: format!("etag-post-{p}"),
                    durability: Durability::Group,
                },
                now_ms,
            )
            .await
            .expect("post-rebalance PUT must succeed");
        assert!(matches!(resp, ClusterResponse::PutOk { partition, .. } if partition == p));
    }

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 3: Node drain / removal & graceful lease handover.
/// Drain the current partition leader cleanly (`epoch + 1` handover to a caught-up replica),
/// remove the drained node from all replica sets, verify zero failed reads/writes, stale-leader
/// fencing, and full consistency across the remaining 3 nodes.
#[tokio::test]
async fn node_drain_and_graceful_lease_handover() {
    let root = temp_dir("node_drain_handover");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    let num_partitions = 8u32;
    setup_cluster_with_leader(&nodes, &members, num_partitions, 1, 30_000, 60_000).await;

    // Add node 4 in rack-d so draining node 1 still leaves 3 healthy nodes for RF=3.
    let dir4 = root.join("node4");
    std::fs::create_dir_all(&dir4).expect("create node4 dir");
    let bind4: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node4 = ControlPlaneNode::start(4, bind4, &dir4, fast_config())
        .await
        .expect("start node 4");
    add_member_to_raft_leader(
        &nodes,
        NodeInfo {
            id: 4,
            addr: node4.addr().to_string(),
            rack: "rack-d".to_string(),
            status: NodeStatus::Healthy,
        },
        false,
    )
    .await
    .expect("add node 4");
    nodes.push(node4);

    for n in &nodes {
        wait_for_state(n, Duration::from_secs(5), |s| s.nodes.contains_key(&4)).await;
    }

    // Write keys across all 8 partitions (currently all led by node 1 at epoch 1).
    let bucket = "drain-bucket";
    let mut keys = Vec::new();
    let mut now_ms = 30_100u64;
    for p in 0..num_partitions {
        let key = key_for_partition(bucket, p, num_partitions, 1);
        let val = format!("drain-data-{p}").into_bytes();
        let etag = format!("etag-drain-{p}");
        find_node(&nodes, 2)
            .handle_request(
                ClusterRequest::Put {
                    bucket: bucket.to_string(),
                    key: key.clone(),
                    value: val.clone(),
                    etag: etag.clone(),
                    durability: Durability::Strict,
                },
                now_ms,
            )
            .await
            .expect("pre-drain PUT must succeed");
        keys.push((p, key, val, etag));
        now_ms += 10;
    }

    // Save node 1's old epoch-1 assignment for partition 0 to verify fencing after drain.
    let stale_p0_assignment = find_node(&nodes, 1)
        .read_state()
        .await
        .partitions[&0]
        .clone();
    assert_eq!(stale_p0_assignment.leader, Some(1));
    assert_eq!(stale_p0_assignment.epoch, 1);

    // Gracefully drain node 1!
    let drain_report = find_node(&nodes, 2)
        .drain_node(1, now_ms, 60_000)
        .await
        .expect("drain_node(1) must succeed cleanly");
    assert_eq!(drain_report.moves_completed, num_partitions as usize);
    assert_eq!(
        drain_report.handovers_completed, num_partitions as usize,
        "all 8 partitions led by node 1 must hand over leadership"
    );

    let after_snap = find_node(&nodes, 2).read_state().await;
    for n in &nodes {
        wait_for_state(n, Duration::from_secs(5), |s| {
            s.partitions == after_snap.partitions
        })
        .await;
    }

    // Verify node 1 is removed from every replica set and epoch incremented to 2.
    for (&p, assignment) in &after_snap.partitions {
        assert!(
            !assignment.replicas.contains(&1),
            "drained node 1 must not remain in partition {p} replicas"
        );
        assert_eq!(assignment.replicas.len(), 3);
        assert_eq!(
            assignment.epoch, 2,
            "graceful handover must increment epoch from 1 to 2 for partition {p}"
        );
        let new_leader = assignment.leader.expect("new leader must be elected");
        assert_ne!(new_leader, 1);
        assert!(assignment.replicas.contains(&new_leader));

        find_node(&nodes, 2)
            .verify_partition_consistency(p)
            .await
            .unwrap_or_else(|e| panic!("partition {p} inconsistent after drain: {e}"));
    }

    // Verify stale-epoch write attempted directly on drained node 1 is fenced!
    let peer_addrs: BTreeMap<NodeId, String> = after_snap
        .nodes
        .iter()
        .map(|(&id, info)| (id, info.addr.clone()))
        .collect();
    let stale_res = find_node(&nodes, 1)
        .router()
        .execute_local_write_with_assignment(
            &stale_p0_assignment,
            &peer_addrs,
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: keys[0].1.clone(),
                value: b"stale-leader-overwrite".to_vec(),
                etag: "etag-stale".to_string(),
                durability: Durability::Group,
            },
            now_ms + 20,
        )
        .await;
    assert!(
        matches!(stale_res, Err(RouterError::StaleEpoch { partition: 0, .. })),
        "drained old leader must be fenced with StaleEpoch, got {stale_res:?}"
    );

    // Verify all keys remain intact and new writes route cleanly to the new leaders.
    now_ms += 100;
    for (p, key, exp_val, exp_etag) in &keys {
        let get_resp = find_node(&nodes, 3)
            .handle_request(
                ClusterRequest::Get {
                    bucket: bucket.to_string(),
                    key: key.clone(),
                    consistency: ReadConsistency::Linearizable,
                },
                now_ms,
            )
            .await
            .expect("GET after drain must succeed");
        match get_resp {
            ClusterResponse::GetOk {
                value,
                etag,
                served_by,
                ..
            } => {
                assert_ne!(served_by, 1, "read must be served by new leader, not drained node 1");
                assert_eq!(&value, exp_val);
                assert_eq!(&etag, exp_etag);
            }
            other => panic!("expected GetOk for partition {p}, got {other:?}"),
        }

        let put_resp = find_node(&nodes, 4)
            .handle_request(
                ClusterRequest::Put {
                    bucket: bucket.to_string(),
                    key: format!("{key}-after-drain"),
                    value: b"fresh-write".to_vec(),
                    etag: format!("etag-fresh-{p}"),
                    durability: Durability::Group,
                },
                now_ms,
            )
            .await
            .expect("post-drain PUT must succeed");
        match put_resp {
            ClusterResponse::PutOk {
                epoch, served_by, ..
            } => {
                assert_eq!(epoch, 2);
                assert_ne!(served_by, 1);
            }
            other => panic!("expected PutOk after drain, got {other:?}"),
        }
    }

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 4: Negative control proving that toggling `RepairFaults::skip_pre_cutover_catchup`
/// allows cutover to an uncaught-up replica and causes the post-cutover consistency/completeness
/// check to FAIL.
#[tokio::test]
async fn negative_control_skip_pre_cutover_catchup_fails_consistency_check() {
    let root = temp_dir("neg_ctrl_skip_catchup");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    let num_partitions = 4u32;
    setup_cluster_with_leader(&nodes, &members, num_partitions, 1, 40_000, 60_000).await;

    let bucket = "negctrl-bucket";
    let mut now_ms = 40_100u64;
    for p in 0..num_partitions {
        let key = key_for_partition(bucket, p, num_partitions, 1);
        find_node(&nodes, 1)
            .handle_request(
                ClusterRequest::Put {
                    bucket: bucket.to_string(),
                    key,
                    value: format!("important-data-{p}").into_bytes(),
                    etag: format!("etag-{p}"),
                    durability: Durability::Strict,
                },
                now_ms,
            )
            .await
            .expect("initial PUT must succeed");
        now_ms += 10;
    }

    // Add fresh empty node 4 in rack-d.
    let dir4 = root.join("node4");
    std::fs::create_dir_all(&dir4).expect("create node4 dir");
    let bind4: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let node4 = ControlPlaneNode::start(4, bind4, &dir4, fast_config())
        .await
        .expect("start node 4");
    add_member_to_raft_leader(
        &nodes,
        NodeInfo {
            id: 4,
            addr: node4.addr().to_string(),
            rack: "rack-d".to_string(),
            status: NodeStatus::Healthy,
        },
        false,
    )
    .await
    .expect("add node 4");
    nodes.push(node4);

    for n in &nodes {
        wait_for_state(n, Duration::from_secs(5), |s| s.nodes.contains_key(&4)).await;
    }

    // Enable the negative-control fault toggle: skip pre-cutover catch-up!
    find_node(&nodes, 1).repair().set_faults(RepairFaults {
        skip_pre_cutover_catchup: true,
    });

    let report = find_node(&nodes, 1)
        .rebalance_cluster(&[], false, now_ms, 60_000)
        .await;
    assert!(report.errors.is_empty());
    assert!(report.moves_completed > 0);
    assert_eq!(
        report.frames_shipped, 0,
        "negative control must ship 0 catch-up frames when guard is disabled"
    );

    // Wait for node 1's map to reflect node 4 in moved partitions.
    let snap = find_node(&nodes, 1).read_state().await;
    let moved_partitions: Vec<PartitionId> = snap
        .partitions
        .values()
        .filter(|p| p.replicas.contains(&4))
        .map(|p| p.partition)
        .collect();
    assert!(
        !moved_partitions.is_empty(),
        "node 4 must be assigned to at least one partition"
    );

    // Post-cutover consistency check MUST FAIL on every moved partition because node 4 has seq=0!
    for &p in &moved_partitions {
        let check = find_node(&nodes, 1).verify_partition_consistency(p).await;
        assert!(
            matches!(check, Err(RepairError::ConsistencyMismatch { partition, .. }) if partition == p),
            "expected ConsistencyMismatch for partition {p} with uncaught-up node 4, got {check:?}"
        );
    }

    // Now disable the fault toggle and run leader-driven anti-entropy repair across the cluster:
    // each partition's leader repairs its lagging follower (node 4) and consistency is restored.
    find_node(&nodes, 1)
        .repair()
        .set_faults(RepairFaults::default());
    let mut total_repaired = 0usize;
    for n in &nodes {
        let repair_report = n.run_repair_cycle(now_ms + 50).await;
        total_repaired += repair_report.partitions_repaired;
    }
    assert_eq!(total_repaired, moved_partitions.len());
    for &p in &moved_partitions {
        find_node(&nodes, 1)
            .verify_partition_consistency(p)
            .await
            .unwrap_or_else(|e| panic!("partition {p} should be consistent after repair: {e}"));
    }

    for n in nodes {
        let _ = n.shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&root);
}
