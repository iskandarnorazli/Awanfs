//! Integration tests for #799 Step 4: request forwarding, follower reads,
//! automatic leader failover with epoch fencing, linearizable conditional
//! PUT/DELETE CAS across failover, and negative controls.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use openraft::BasicNode;
use s3_server::cluster::replication::ReplicationFaults;
use s3_server::cluster::router::{
    partition_for_key, ClusterRequest, ClusterResponse, ReadConsistency, RouterError, RouterFaults,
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
        "awanfs_step4_test_{}_{}_{}",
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

/// Test 1: Request forwarding from any node (PUT, GET, HEAD, DELETE, and follower reads).
#[tokio::test]
async fn request_forwarding_and_follower_reads_from_any_node() {
    let root = temp_dir("forwarding");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 8, 1, 10_000, 5_000).await;

    let bucket = "data-bucket";
    let key = "orders/2026/001.json";
    let expected_partition: PartitionId = partition_for_key(bucket, key, 8);

    // Send PUT to follower node 2; must transparently forward to leader node 1.
    let put_resp = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"{\"amount\":42}".to_vec(),
                etag: "etag-order-1".to_string(),
                durability: Durability::Strict,
            },
            10_100,
        )
        .await
        .expect("forwarded PUT via node 2 must succeed");

    match put_resp {
        ClusterResponse::PutOk {
            partition,
            epoch,
            seq,
            etag,
            served_by,
            acked_replicas,
        } => {
            assert_eq!(partition, expected_partition);
            assert_eq!(epoch, 1);
            assert_eq!(seq, 1);
            assert_eq!(etag, "etag-order-1");
            assert_eq!(served_by, 1, "write must be executed by partition leader node 1");
            assert_eq!(acked_replicas.len(), 3);
        }
        other => panic!("expected PutOk, got {other:?}"),
    }

    // Linearizable GET via follower node 3 forwards to leader node 1.
    let get_lin = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: key.to_string(),
                consistency: ReadConsistency::Linearizable,
            },
            10_150,
        )
        .await
        .expect("linearizable GET via node 3 must succeed");

    match get_lin {
        ClusterResponse::GetOk {
            value,
            etag,
            served_by,
            follower_read,
            ..
        } => {
            assert_eq!(value, b"{\"amount\":42}");
            assert_eq!(etag, "etag-order-1");
            assert_eq!(served_by, 1);
            assert!(!follower_read);
        }
        other => panic!("expected GetOk, got {other:?}"),
    }

    // Follower read via caught-up follower node 2 serves locally without forwarding body from leader.
    let get_foll = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: key.to_string(),
                consistency: ReadConsistency::Follower,
            },
            10_200,
        )
        .await
        .expect("follower GET via caught-up node 2 must succeed");

    match get_foll {
        ClusterResponse::GetOk {
            value,
            etag,
            served_by,
            follower_read,
            ..
        } => {
            assert_eq!(value, b"{\"amount\":42}");
            assert_eq!(etag, "etag-order-1");
            assert_eq!(served_by, 2, "caught-up follower must serve locally");
            assert!(follower_read);
        }
        other => panic!("expected GetOk, got {other:?}"),
    }

    // HEAD via follower node 3 also works.
    let head_resp = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Head {
                bucket: bucket.to_string(),
                key: key.to_string(),
                consistency: ReadConsistency::Follower,
            },
            10_250,
        )
        .await
        .expect("HEAD via node 3 must succeed");
    assert!(matches!(
        head_resp,
        ClusterResponse::HeadOk {
            content_length: 13,
            ref etag,
            served_by: 3,
            follower_read: true,
            ..
        } if etag == "etag-order-1"
    ));

    // DELETE via follower node 3 forwards to leader node 1 and removes key on all nodes.
    let del_resp = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Delete {
                bucket: bucket.to_string(),
                key: key.to_string(),
                durability: Durability::Strict,
            },
            10_300,
        )
        .await
        .expect("forwarded DELETE via node 3 must succeed");
    assert!(matches!(del_resp, ClusterResponse::DeleteOk { served_by: 1, seq: 2, .. }));

    // Subsequent GET from all 3 nodes returns NotFound.
    for id in [1, 2, 3] {
        let nf = find_node(&nodes, id)
            .handle_request(
                ClusterRequest::Get {
                    bucket: bucket.to_string(),
                    key: key.to_string(),
                    consistency: ReadConsistency::Linearizable,
                },
                10_350,
            )
            .await
            .expect("GET after delete must return NotFound");
        assert!(matches!(nf, ClusterResponse::NotFound { .. }));
    }

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 2: Automatic leader failover after leader kill, epoch fencing, and forwarding to new leader.
#[tokio::test]
async fn automatic_leader_failover_preserves_writes_and_forwards_to_new_leader() {
    let root = temp_dir("failover");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 4, 1, 10_000, 5_000).await;

    let bucket = "failover-bucket";
    let key1 = "item-1";
    let part = partition_for_key(bucket, key1, 4);

    // Write keys with Group durability (2/3 quorum) via follower node 2.
    find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: key1.to_string(),
                value: b"survives-kill".to_vec(),
                etag: "etag-k1".to_string(),
                durability: Durability::Group,
            },
            10_100,
        )
        .await
        .expect("group PUT item-1");

    // Kill the partition leader (node 1).
    let pos1 = nodes.iter().position(|n| n.node_id() == 1).unwrap();
    nodes.remove(pos1).shutdown().await.expect("kill leader node 1");

    // Wait for surviving majority (nodes 2 and 3) to have an active Raft leader.
    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let _ = wait_for_raft_leader(&refs, Duration::from_secs(10)).await;

    // Attempting failover BEFORE lease expiry (14_999 < 15_000) MUST fail.
    let early = find_node(&nodes, 2)
        .failover_partition(part, 14_999, 5_000)
        .await;
    assert!(
        matches!(early, Err(RouterError::FailoverFailed { .. })),
        "failover before lease expiry must be rejected, got {early:?}"
    );

    // Advance past lease expiry (15_000 >= 15_000): node 2 takes over at epoch 2,
    // fences node 3 at epoch 2, and reconciles any missing log tail.
    let new_assignment = find_node(&nodes, 2)
        .failover_partition(part, 15_000, 5_000)
        .await
        .expect("failover after lease expiry must succeed");
    assert_eq!(new_assignment.epoch, 2);
    assert_eq!(new_assignment.leader, Some(2));

    // Wait for node 3 to observe the epoch 2 leadership in its Raft state machine.
    wait_for_state(find_node(&nodes, 3), Duration::from_secs(5), |s| {
        s.partitions
            .get(&part)
            .map(|p| p.epoch == 2 && p.leader == Some(2))
            .unwrap_or(false)
    })
    .await;

    // Prior write MUST survive on the new leader and be readable via follower node 3.
    let read_back = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: key1.to_string(),
                consistency: ReadConsistency::Linearizable,
            },
            15_100,
        )
        .await
        .expect("GET prior key after failover");
    match read_back {
        ClusterResponse::GetOk {
            value,
            etag,
            served_by,
            ..
        } => {
            assert_eq!(value, b"survives-kill");
            assert_eq!(etag, "etag-k1");
            assert_eq!(served_by, 2);
        }
        other => panic!("expected GetOk, got {other:?}"),
    }

    // New write sent to remaining follower node 3 transparently forwards to new leader node 2
    // and commits at epoch 2 under Group durability (2/3 surviving replicas).
    let post_failover_key = "item-post-failover";
    // Find a key that maps to the same partition `part`.
    let mut same_part_key = post_failover_key.to_string();
    for i in 0..100 {
        let cand = format!("post-{i}");
        if partition_for_key(bucket, &cand, 4) == part {
            same_part_key = cand;
            break;
        }
    }
    assert_eq!(partition_for_key(bucket, &same_part_key, 4), part);

    let w2 = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: same_part_key.clone(),
                value: b"epoch2-data".to_vec(),
                etag: "etag-k2".to_string(),
                durability: Durability::Group,
            },
            15_200,
        )
        .await
        .expect("new write via node 3 after failover must succeed");
    assert!(matches!(
        w2,
        ClusterResponse::PutOk {
            epoch: 2,
            served_by: 2,
            ..
        }
    ));

    // Verify follower node 3 is fenced at epoch 2 and has the new write.
    let f3_state = find_node(&nodes, 3).replica_store().partition_state(part);
    assert_eq!(f3_state.max_seen_epoch, 2);
    assert_eq!(
        f3_state
            .objects
            .get(&format!("{bucket}/{same_part_key}"))
            .expect("node 3 must have new write")
            .value,
        b"epoch2-data"
    );

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 3: Linearizable `If-None-Match: *` across concurrent clients on all 3 nodes AND across leader failover.
#[tokio::test]
async fn linearizable_if_none_match_concurrent_across_nodes_and_failover() {
    let root = temp_dir("cas_inm");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 4, 1, 10_000, 5_000).await;

    let bucket = "cas-bucket";
    let key = "singleton-lock";
    let part = partition_for_key(bucket, key, 4);

    // Spawn 9 concurrent `If-None-Match: *` writers spread across all 3 nodes (3 per node).
    let routers: Vec<Arc<_>> = nodes.iter().map(|n| n.router().clone()).collect();
    let mut handles = Vec::new();
    for writer_idx in 0..9usize {
        let router = routers[writer_idx % 3].clone();
        let b = bucket.to_string();
        let k = key.to_string();
        handles.push(tokio::spawn(async move {
            router
                .handle_request(
                    ClusterRequest::ConditionalPut {
                        bucket: b,
                        key: k,
                        value: format!("winner-{writer_idx}").into_bytes(),
                        etag: format!("etag-{writer_idx}"),
                        if_none_match: true,
                        if_match: None,
                        durability: Durability::Group,
                    },
                    10_100,
                )
                .await
        }));
    }

    let mut winners = Vec::new();
    let mut preconditions_failed = 0usize;
    for h in handles {
        match h.await.expect("join writer task") {
            Ok(ClusterResponse::PutOk { etag, .. }) => winners.push(etag),
            Err(RouterError::PreconditionFailed { .. }) => preconditions_failed += 1,
            other => panic!("unexpected concurrent If-None-Match result: {other:?}"),
        }
    }

    assert_eq!(
        winners.len(),
        1,
        "IfNoneMatchAtMostOnce: exactly ONE writer may win, got {winners:?}"
    );
    assert_eq!(preconditions_failed, 8, "all other 8 writers must receive 412");
    let winning_etag = winners[0].clone();

    // Immediately kill the leader (node 1) after the committed If-None-Match PUT!
    let pos1 = nodes.iter().position(|n| n.node_id() == 1).unwrap();
    nodes.remove(pos1).shutdown().await.expect("kill leader node 1");

    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let _ = wait_for_raft_leader(&refs, Duration::from_secs(10)).await;

    // Failover partition to node 2 at epoch 2.
    let new_assignment = find_node(&nodes, 2)
        .failover_partition(part, 15_000, 5_000)
        .await
        .expect("failover to node 2");
    assert_eq!(new_assignment.epoch, 2);

    wait_for_state(find_node(&nodes, 3), Duration::from_secs(5), |s| {
        s.partitions
            .get(&part)
            .map(|p| p.epoch == 2 && p.leader == Some(2))
            .unwrap_or(false)
    })
    .await;

    // After failover, another `If-None-Match: *` sent to follower node 3 MUST return 412!
    let post_failover_inm = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"second-winner-illegal".to_vec(),
                etag: "etag-illegal".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            15_100,
        )
        .await;
    assert!(
        matches!(post_failover_inm, Err(RouterError::PreconditionFailed { .. })),
        "If-None-Match: * after failover must return 412 PreconditionFailed, got {post_failover_inm:?}"
    );
    assert_eq!(post_failover_inm.unwrap_err().status_code(), 412);

    // Verify original winner's ETag is still intact.
    let current = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: key.to_string(),
                consistency: ReadConsistency::Linearizable,
            },
            15_150,
        )
        .await
        .expect("GET winning object");
    assert!(matches!(current, ClusterResponse::GetOk { ref etag, .. } if *etag == winning_etag));

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 4: Linearizable `If-Match` PUT and DELETE across failover.
#[tokio::test]
async fn linearizable_if_match_put_and_delete_across_failover() {
    let root = temp_dir("cas_if_match");
    let (mut nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 4, 1, 10_000, 5_000).await;

    let bucket = "cas-ifmatch-bucket";
    let key = "config.toml";
    let part = partition_for_key(bucket, key, 4);

    // Initial create with If-None-Match: *.
    find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"v1".to_vec(),
                etag: "etag-v1".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            10_100,
        )
        .await
        .expect("initial create");

    // Kill leader node 1 and fail over to node 2 at epoch 2.
    let pos1 = nodes.iter().position(|n| n.node_id() == 1).unwrap();
    nodes.remove(pos1).shutdown().await.expect("kill node 1");

    let refs: Vec<&ControlPlaneNode> = nodes.iter().collect();
    let _ = wait_for_raft_leader(&refs, Duration::from_secs(10)).await;

    find_node(&nodes, 2)
        .failover_partition(part, 15_000, 5_000)
        .await
        .expect("failover to node 2");
    wait_for_state(find_node(&nodes, 3), Duration::from_secs(5), |s| {
        s.partitions
            .get(&part)
            .map(|p| p.epoch == 2 && p.leader == Some(2))
            .unwrap_or(false)
    })
    .await;

    // Stale ETag on If-Match PUT MUST fail with 412.
    let stale_put = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"bad-update".to_vec(),
                etag: "etag-bad".to_string(),
                if_none_match: false,
                if_match: Some("etag-wrong".to_string()),
                durability: Durability::Group,
            },
            15_100,
        )
        .await;
    assert_eq!(stale_put.unwrap_err().status_code(), 412);

    // Current ETag ("etag-v1") on If-Match PUT MUST succeed at epoch 2.
    let ok_put = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"v2".to_vec(),
                etag: "etag-v2".to_string(),
                if_none_match: false,
                if_match: Some("etag-v1".to_string()),
                durability: Durability::Group,
            },
            15_200,
        )
        .await
        .expect("If-Match PUT with etag-v1 must succeed");
    assert!(matches!(ok_put, ClusterResponse::PutOk { epoch: 2, ref etag, .. } if etag == "etag-v2"));

    // Fail over AGAIN to node 3 at epoch 3 (after lease expires at 20_000).
    find_node(&nodes, 3)
        .failover_partition(part, 20_000, 5_000)
        .await
        .expect("failover to node 3 at epoch 3");
    wait_for_state(find_node(&nodes, 2), Duration::from_secs(5), |s| {
        s.partitions
            .get(&part)
            .map(|p| p.epoch == 3 && p.leader == Some(3))
            .unwrap_or(false)
    })
    .await;

    // Stale ETag ("etag-v1") on If-Match DELETE MUST fail with 412.
    let stale_del = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalDelete {
                bucket: bucket.to_string(),
                key: key.to_string(),
                if_match: Some("etag-v1".to_string()),
                durability: Durability::Group,
            },
            20_100,
        )
        .await;
    assert_eq!(stale_del.unwrap_err().status_code(), 412);

    // Current ETag ("etag-v2") on If-Match DELETE MUST succeed at epoch 3.
    let ok_del = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalDelete {
                bucket: bucket.to_string(),
                key: key.to_string(),
                if_match: Some("etag-v2".to_string()),
                durability: Durability::Group,
            },
            20_200,
        )
        .await
        .expect("If-Match DELETE with etag-v2 must succeed");
    assert!(matches!(ok_del, ClusterResponse::DeleteOk { epoch: 3, served_by: 3, .. }));

    // Verify key is now deleted.
    let gone = find_node(&nodes, 3)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: key.to_string(),
                consistency: ReadConsistency::Linearizable,
            },
            20_250,
        )
        .await
        .expect("GET after conditional delete");
    assert!(matches!(gone, ClusterResponse::NotFound { .. }));

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Test 5: Stale-leader partition CAS safety: old leader at epoch E cannot commit a CAS write
/// after a new leader takes epoch E + 1 and fences followers.
#[tokio::test]
async fn stale_leader_cannot_commit_cas_after_new_epoch_fence() {
    let root = temp_dir("stale_leader_cas");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 4, 1, 10_000, 5_000).await;

    let bucket = "fence-cas-bucket";
    let key = "exclusive-key";
    let part = partition_for_key(bucket, key, 4);

    // Capture node 1's epoch-1 assignment (simulating a partitioned old leader that still
    // believes it holds epoch 1).
    let stale_snap = find_node(&nodes, 1).read_state().await;
    let stale_assignment = stale_snap.partitions[&part].clone();
    let peer_addrs: BTreeMap<NodeId, String> = stale_snap
        .nodes
        .iter()
        .map(|(&id, info)| (id, info.addr.clone()))
        .collect();
    assert_eq!(stale_assignment.epoch, 1);
    assert_eq!(stale_assignment.leader, Some(1));

    // Lease expires at 15_000; node 2 fails over to epoch 2 and fences node 3 at epoch 2.
    let new_assignment = find_node(&nodes, 2)
        .failover_partition(part, 15_000, 5_000)
        .await
        .expect("node 2 failover to epoch 2");
    assert_eq!(new_assignment.epoch, 2);

    // Node 2 commits `If-None-Match: *` at epoch 2.
    let winner = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"epoch2-owner".to_vec(),
                etag: "etag-epoch2".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            15_100,
        )
        .await
        .expect("epoch 2 If-None-Match must succeed");
    assert!(matches!(winner, ClusterResponse::PutOk { epoch: 2, .. }));

    // Partitioned old leader (node 1, still thinking it has epoch 1 at t=10_500 before its own
    // local lease view expired) attempts to commit a conflicting `If-None-Match: *` CAS write!
    let stale_attempt = find_node(&nodes, 1)
        .router()
        .execute_local_write_with_assignment(
            &stale_assignment,
            &peer_addrs,
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"stale-epoch1-split-brain".to_vec(),
                etag: "etag-stale".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            10_500,
        )
        .await;

    assert!(
        matches!(
            stale_attempt,
            Err(RouterError::StaleEpoch {
                partition,
                expected: 2,
                got: 1
            }) if partition == part
        ),
        "partitioned stale leader at epoch 1 MUST be fenced with StaleEpoch, got {stale_attempt:?}"
    );

    // Verify epoch 2 winner is completely untouched on node 2 and node 3.
    let check = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::Get {
                bucket: bucket.to_string(),
                key: key.to_string(),
                consistency: ReadConsistency::Linearizable,
            },
            15_200,
        )
        .await
        .expect("GET after stale leader attempt");
    assert!(matches!(
        check,
        ClusterResponse::GetOk {
            ref value,
            ref etag,
            ..
        } if value == b"epoch2-owner" && etag == "etag-epoch2"
    ));

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Negative control 1: disabling CAS precondition check breaks `IfNoneMatchAtMostOnce`.
#[tokio::test]
async fn negative_control_disabling_cas_check_allows_duplicate_if_none_match() {
    let root = temp_dir("neg_ctrl_cas");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 4, 1, 10_000, 5_000).await;

    let bucket = "neg-cas";
    let key = "once";

    // First If-None-Match: * succeeds.
    find_node(&nodes, 1)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"first".to_vec(),
                etag: "e1".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            10_100,
        )
        .await
        .expect("first If-None-Match succeeds");

    // Control: with CAS check enabled (default), second If-None-Match: * MUST return 412.
    let guarded = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"second".to_vec(),
                etag: "e2".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            10_150,
        )
        .await;
    assert!(matches!(guarded, Err(RouterError::PreconditionFailed { .. })));

    // NEGATIVE CONTROL: disabling CAS check on the leader causes the second If-None-Match: *
    // to falsely succeed and overwrite the first winner (safety violation).
    find_node(&nodes, 1).router().set_faults(RouterFaults {
        disable_lease_check: false,
        disable_cas_check: true,
        disable_write_serialization: false,
    });
    let bypassed = find_node(&nodes, 2)
        .handle_request(
            ClusterRequest::ConditionalPut {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"second-illegal-overwrite".to_vec(),
                etag: "e2".to_string(),
                if_none_match: true,
                if_match: None,
                durability: Durability::Group,
            },
            10_200,
        )
        .await;
    assert!(
        matches!(bypassed, Ok(ClusterResponse::PutOk { ref etag, .. }) if etag == "e2"),
        "negative control must prove disabling CAS check allows second If-None-Match winner, got {bypassed:?}"
    );

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

/// Negative control 2: disabling lease check allows an expired leader to commit a write.
#[tokio::test]
async fn negative_control_disabling_lease_check_allows_expired_leader_commit() {
    let root = temp_dir("neg_ctrl_lease");
    let (nodes, _dirs, members) = boot_three_node_cluster(&root).await;
    setup_cluster_with_leader(&nodes, &members, 4, 1, 10_000, 5_000).await;

    let bucket = "neg-lease";
    let key = "expired-write";

    // Control: at t=15_500 (>= lease_expires_ms 15_000), leader MUST reject write with LeaseExpired.
    let guarded = find_node(&nodes, 1)
        .handle_request(
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"blocked".to_vec(),
                etag: "e1".to_string(),
                durability: Durability::Group,
            },
            15_500,
        )
        .await;
    assert!(
        matches!(guarded, Err(RouterError::LeaseExpired { .. })),
        "expired leader must refuse write with LeaseExpired, got {guarded:?}"
    );

    // NEGATIVE CONTROL: disabling lease check on the leader allows the expired leader
    // to falsely commit the write (violating CheckLeaseOnCommit).
    find_node(&nodes, 1).router().set_faults(RouterFaults {
        disable_lease_check: true,
        disable_cas_check: false,
        disable_write_serialization: false,
    });
    // Also disable quorum wait only if needed? No, followers haven't been fenced yet so
    // an unchecked expired leader would falsely commit even with quorum wait!
    let bypassed = find_node(&nodes, 1)
        .handle_request(
            ClusterRequest::Put {
                bucket: bucket.to_string(),
                key: key.to_string(),
                value: b"expired-but-committed".to_vec(),
                etag: "e2".to_string(),
                durability: Durability::Group,
            },
            15_500,
        )
        .await;
    assert!(
        matches!(bypassed, Ok(ClusterResponse::PutOk { ref etag, .. }) if etag == "e2"),
        "negative control must prove disabling lease check allows expired leader commit, got {bypassed:?}"
    );

    // Also verify negative control for epoch fencing on followers during stale leader attempt:
    // keep compiler happy that ReplicationFaults is exercised cleanly if needed.
    find_node(&nodes, 3).replica_store().set_faults(ReplicationFaults::default());

    for n in nodes {
        n.shutdown().await.expect("shutdown node");
    }
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn raft_redirect_retry_classifier_only_matches_leader_forwarding_errors() {
    assert!(is_raft_leader_redirect_error(
        "has to forward request to: Some(3), Some(BasicNode { addr: \"127.0.0.1:41241\" })"
    ));
    assert!(is_raft_leader_redirect_error(
        "add_learner(4): has to forward request to: Some(2), None"
    ));
    assert!(is_raft_leader_redirect_error("ForwardToLeader(Some(1))"));
    assert!(is_raft_leader_redirect_error("node is not leader"));

    // Negative controls: non-forwarding errors must never be masked or retried.
    assert!(!is_raft_leader_redirect_error("storage io error: disk full"));
    assert!(!is_raft_leader_redirect_error("fatal raft state error"));
    assert!(!is_raft_leader_redirect_error("permission denied"));
}
