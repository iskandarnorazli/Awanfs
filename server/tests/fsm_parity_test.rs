//! #868: FSM, TLA+, and Kani parity integration tests.

use reqwest::StatusCode;
use s3_server::attrs::{Attrs, TAG_CONTENT_TYPE, TAG_TAGGING};
use s3_server::aws_chunked::decode_aws_chunked;
use s3_server::clock::{Clock, ManualClock};
use s3_server::cluster::gossip::{ClusterMembership, HeartbeatMessage};
use s3_server::cluster::types::NodeStatus;
use s3_server::fsm::{
    chunked_step, drive_health_step, expiry_step, gossip_health_step, key_step,
    version_list_step, ChunkedEvent, ChunkedPhase, DriveHealth, DriveHealthEvent, ExpiryAction,
    ExpiryFacts, ExpiryRuleAction, GossipEvent, GossipNodeStatus, KeyObject, KeyRecord, KeyState,
    KeyVersionEntry, LifecycleTarget, Lock, RetentionMode, VersionListAction, VersionListEvent,
    VersionListPresence,
};
use s3_server::lifecycle::run_lifecycle_sweep;
use s3_server::pool::{PoolConfig, VolumePool};
use s3_server::versions::{Event as VersionEvent, Version, VersionStore};
use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_fsm_parity_{}_{}_{}",
        name,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn key_step_empty_versioned_transitions_to_absent_matching_tla() {
    let single_version = KeyState::Versioned {
        versions: vec![KeyVersionEntry::Object(KeyObject {
            version_id: 42,
            created_at_ns: 42,
            vol_offset: 100,
            flags: 0,
            updates: Vec::new(),
        })],
    };
    let after_vd = key_step(single_version, KeyRecord::VersionDelete { target_version_id: 42 })
        .expect("sole version delete must succeed");
    assert_eq!(after_vd, KeyState::Absent);

    let single_null = KeyState::Versioned {
        versions: vec![KeyVersionEntry::Object(KeyObject {
            version_id: 0,
            created_at_ns: 10,
            vol_offset: 200,
            flags: 0,
            updates: Vec::new(),
        })],
    };
    let after_tomb = key_step(
        single_null,
        KeyRecord::Tombstone {
            versioned: false,
            is_null: false,
            created_at_ns: 20,
            vol_offset: 300,
        },
    )
    .expect("sole null tombstone must succeed");
    assert_eq!(after_tomb, KeyState::Absent);
}

#[test]
fn expiry_step_honors_clock_frozen_across_all_targets() {
    let actions = [
        ExpiryRuleAction::ExpireDays(1),
        ExpiryRuleAction::NoncurrentExpiration {
            noncurrent_days: 1,
            newer_noncurrent_versions: None,
        },
        ExpiryRuleAction::ExpiredObjectDeleteMarker(true),
        ExpiryRuleAction::AbortMultipart(1),
    ];
    let compliance_lock = Lock {
        retention: Some((RetentionMode::Compliance, 500)),
        legal_hold: false,
    };

    let targets = [
        LifecycleTarget::UnversionedObject { created_sec: 100 },
        LifecycleTarget::CurrentVersion { created_sec: 100 },
        LifecycleTarget::CurrentDeleteMarker {
            created_sec: 100,
            sole_version: true,
        },
        LifecycleTarget::NoncurrentVersion {
            noncurrent_since_sec: 100,
            newer_noncurrent_count: 0,
            is_marker: false,
        },
        LifecycleTarget::MultipartUpload { initiated_sec: 100 },
    ];

    for target in targets {
        let unfrozen = expiry_step(
            ExpiryFacts {
                target,
                lock: compliance_lock,
                now_sec: 10_000,
                day_seconds: 10,
                clock_frozen: false,
            },
            &actions,
        );
        assert_ne!(
            unfrozen,
            ExpiryAction::Keep,
            "unfrozen target {:?} should expire",
            target
        );

        let frozen = expiry_step(
            ExpiryFacts {
                target,
                lock: compliance_lock,
                now_sec: 10_000,
                day_seconds: 10,
                clock_frozen: true,
            },
            &actions,
        );
        assert_eq!(
            frozen,
            ExpiryAction::Keep,
            "frozen clock must keep target {:?}",
            target
        );
    }
}

#[test]
fn explicit_fsms_drive_chunked_gossip_versions_and_pool_drive_health() {
    // 1. aws-chunked FSM + live ChunkedDecoder
    let s1 = chunked_step(ChunkedPhase::Header, ChunkedEvent::NonZeroHeader { size: 5 })
        .expect("header -> data");
    assert_eq!(s1, ChunkedPhase::Data { left: 5 });
    let s2 = chunked_step(s1, ChunkedEvent::DataBytes { count: 5 }).expect("data -> data_end");
    assert_eq!(s2, ChunkedPhase::DataEnd { seen: 0 });
    let decoded = decode_aws_chunked(b"5\r\nhello\r\n0\r\n\r\n").expect("valid chunked body");
    assert_eq!(&decoded[..], b"hello");

    // 2. Gossip health FSM + live ClusterMembership
    assert_eq!(
        gossip_health_step(GossipNodeStatus::Healthy, GossipEvent::MissedIntervals(3)),
        GossipNodeStatus::Degraded
    );
    assert_eq!(
        gossip_health_step(GossipNodeStatus::Degraded, GossipEvent::MissedIntervals(6)),
        GossipNodeStatus::Dead
    );
    assert_eq!(
        gossip_health_step(GossipNodeStatus::Dead, GossipEvent::HeartbeatReceived),
        GossipNodeStatus::Healthy
    );
    let t0 = Instant::now();
    let mut gossip = ClusterMembership::new(1, Duration::from_secs(1));
    gossip.register_peer(2, "127.0.0.1:9002".parse().unwrap(), t0);
    let tr1 = gossip.tick(t0 + Duration::from_secs(3));
    assert_eq!(tr1, vec![(2, NodeStatus::Degraded)]);
    let tr2 = gossip.tick(t0 + Duration::from_secs(6));
    assert_eq!(tr2, vec![(2, NodeStatus::Dead)]);
    assert!(gossip.receive_heartbeat(
        &HeartbeatMessage {
            sender_id: 2,
            sequence: 1,
            term: 1,
            timestamp_ms: 7_000,
        },
        t0 + Duration::from_secs(7),
    ));
    let tr3 = gossip.tick(t0 + Duration::from_secs(7));
    assert_eq!(tr3, vec![(2, NodeStatus::Healthy)]);

    // 3. Version list FSM + live VersionStore
    assert_eq!(
        version_list_step(VersionListPresence::HasNewerNull, VersionListEvent::PutNull),
        VersionListAction::DiscardIncoming
    );
    assert_eq!(
        version_list_step(
            VersionListPresence::HasOlderOrEqualNull,
            VersionListEvent::PutNull
        ),
        VersionListAction::ReplaceNullAndInsert
    );
    let mut vs = VersionStore::default();
    let v1 = Version {
        ts: 100,
        modified: 100,
        null: true,
        marker: false,
        vol_offset: 10,
        size: 5,
        etag_hi: 0,
        etag_lo: 1,
        part_count: 0,
        flags: 0,
    };
    let v_older_null = Version { ts: 50, vol_offset: 20, ..v1 };
    assert!(vs.apply(1, "k", VersionEvent::Put(v1)).is_empty());
    let gone = vs.apply(1, "k", VersionEvent::Put(v_older_null));
    assert_eq!(gone.len(), 1);
    assert_eq!(gone[0].vol_offset, 20);

    // 4. Drive health FSM + live VolumePool
    assert_eq!(
        drive_health_step(DriveHealth::Online, DriveHealthEvent::MarkOffline),
        DriveHealth::Offline
    );
    assert_eq!(
        drive_health_step(DriveHealth::Offline, DriveHealthEvent::MarkOnline),
        DriveHealth::Online
    );
    let root = temp_dir("pool_health");
    let d0 = root.join("d0");
    let d1 = root.join("d1");
    std::fs::create_dir_all(&d0).unwrap();
    std::fs::create_dir_all(&d1).unwrap();
    let cfg = PoolConfig::new(vec![d0, d1]).unwrap();
    let pool = VolumePool::new(cfg).unwrap();
    assert_eq!(pool.drives_online(), 2);
    pool.set_drive_offline(0, true);
    assert_eq!(pool.drives_online(), 1);
    pool.set_drive_offline(0, false);
    assert_eq!(pool.drives_online(), 2);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn attrs_pure_crc32c_matches_hw_and_two_tags_fit_in_16_bytes() {
    for sample in [
        &b""[..],
        &b"a"[..],
        &b"123456789"[..],
        &b"awanfs-kani-castagnoli-crc32c-parity-check"[..],
    ] {
        assert_eq!(
            s3_server::attrs::attrs_crc32c_pure(sample),
            crc32c::crc32c(sample)
        );
    }

    let mut attrs = Attrs::new();
    attrs.set(TAG_CONTENT_TYPE, b"a");
    attrs.set(TAG_TAGGING, b"b");
    let encoded = attrs.encode().expect("2-tag attrs encode");
    assert!(
        encoded.len() <= 16,
        "2-tag TLV block ({} bytes) must fit in the 16-byte Kani proof buffer",
        encoded.len()
    );
    let decoded = Attrs::decode(&encoded).expect("2-tag TLV must decode");
    assert_eq!(decoded.tags().count(), 2);
}

#[tokio::test]
async fn lifecycle_sweep_respects_live_clock_freeze_and_recovery_uses_key_step() {
    let dir = temp_dir("lc_freeze");
    let base_ns = 1_700_000_000u64 * 1_000_000_000;
    let clock = Arc::new(ManualClock::new(base_ns));
    let state = Arc::new(S3ServiceState::with_data_dir_and_clock(
        &dir,
        Arc::clone(&clock) as Arc<dyn Clock>,
    ));

    let handle = start_s3_reactor(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&state))
        .await
        .unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    assert_eq!(
        client
            .put(format!("{base_url}/lc-freeze-bkt"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .put(format!("{base_url}/lc-freeze-bkt/obj.txt"))
            .body("hello")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let b_id = state
        .engine
        .read()
        .buckets
        .iter()
        .find(|(_, b)| b.name == "lc-freeze-bkt")
        .map(|(&id, _)| id)
        .unwrap();
    let lc_xml = r#"<LifecycleConfiguration><Rule><ID>r1</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"#;
    assert_eq!(
        client
            .put(format!("{base_url}/lc-freeze-bkt?lifecycle"))
            .body(lc_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    // Jump wall clock >15m forward without monotonic advance: sweep must freeze and keep obj.txt.
    clock.jump_wall(2 * 86_400 * 1_000_000_000);
    run_lifecycle_sweep(&state, &state.lifecycle, clock.now_ns() / 1_000_000);
    assert!(state.is_clock_frozen(), "forward jump >15m must freeze clock");
    assert!(
        state.engine.read().get_object(b_id, b"obj.txt").is_ok(),
        "frozen clock must prevent lifecycle expiration"
    );

    // Delete and reopen from disk to verify recovery drives key_step on both Object and Tombstone.
    assert_eq!(
        client
            .put(format!("{base_url}/lc-freeze-bkt/live.txt"))
            .body("kept")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .delete(format!("{base_url}/lc-freeze-bkt/obj.txt"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );

    drop(handle);
    drop(state);

    let reopened =
        S3ServiceState::with_data_dir_and_clock(&dir, Arc::clone(&clock) as Arc<dyn Clock>);
    let rb_id = reopened
        .engine
        .read()
        .buckets
        .iter()
        .find(|(_, b)| b.name == "lc-freeze-bkt")
        .map(|(&id, _)| id)
        .unwrap();
    assert!(reopened.engine.read().get_object(rb_id, b"live.txt").is_ok());
    let gone_err = reopened
        .engine
        .read()
        .get_object(rb_id, b"obj.txt")
        .expect_err("deleted obj.txt must stay absent after key_step recovery");
    assert!(!format!("{:?}", gone_err).is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}
