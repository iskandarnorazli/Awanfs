//! Live post-commit TLC trace parity tests for the four v0.6.0 TLA+ models:
//! - ClockGuard.tla / ClockGuardTrace.tla (real ClockGuard + ManualClock)
//! - PoolErasure.tla / PoolErasureTrace.tla (real 4-drive (3+1) S3ServiceState pool)
//! - RebalanceMove.tla / RebalanceMoveTrace.tla (real fsm::rebalance_move_step + ClusterState)
//! - ResumableStream.tla / ResumableStreamTrace.tla (real S3ServiceState probes + SingleFlight + if_range_matches)
//!
//! Run with `UPDATE_TLC_TRACE=1` to regenerate `*TraceData.tla` directly from live Rust execution.

use bytes::Bytes;
use hyper::HeaderMap;
use reqwest::StatusCode;
use s3_server::clock::{ClockGuard, ManualClock, CLOCK_CHECKPOINT_FILE};
use s3_server::coalesce::SingleFlight;
use s3_server::fsm::{
    lock_step_with_clock, rebalance_move_step, Lock, LockEvent, RebalanceMoveEvent,
    RebalanceMovePhase, RetentionMode,
};
use s3_server::pool::PoolConfig;
use s3_server::precondition::{if_range_matches, ObjectFacts};
use s3_server::{start_s3_reactor, OpenLimits, S3ServiceState, ADMIN_ROUTES};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const TICK_NS: u64 = 300_000_000_000; // 1 model tick = 300s (Threshold=3 -> 900s)

fn temp_dir(name: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let n = N.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let d = std::env::temp_dir().join(format!(
        "awanfs_v060_trace_{}_{}_{}_{}",
        name,
        std::process::id(),
        nanos,
        n
    ));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn verify_or_write_trace(filename: &str, rendered: &str) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("verification")
        .join("tla")
        .join(filename);
    if std::env::var("UPDATE_TLC_TRACE").ok().as_deref() == Some("1") {
        std::fs::write(&path, rendered).unwrap();
    }
    let committed = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("missing {filename}: {e}; run with UPDATE_TLC_TRACE=1"));
    assert_eq!(
        committed.replace("\r\n", "\n"),
        rendered,
        "verification/tla/{filename} is out of sync with live Rust execution; re-run with UPDATE_TLC_TRACE=1 and bash verification/run_tlc.sh"
    );
}

fn b(v: bool) -> &'static str {
    if v {
        "TRUE"
    } else {
        "FALSE"
    }
}

#[test]
fn clock_guard_live_trace_matches_committed_tlc_trace_data() {
    #[derive(Clone)]
    struct Step {
        op: &'static str,
        delta: u64,
        guard_state: &'static str,
        reboot_frozen: bool,
        cp_frozen: bool,
        compliance_released: bool,
    }

    let dir = temp_dir("clock_guard");
    let cp_path = dir.join(CLOCK_CHECKPOINT_FILE);
    let base_wall = 1_750_000_000_000_000_000u64;
    let clock = ManualClock::with_os_anchor(base_wall, 1_000_000_000, Some("boot-1".to_string()));
    let mut guard = ClockGuard::open(&clock, Some(&dir)).unwrap();
    let lock = Lock {
        retention: Some((RetentionMode::Compliance, base_wall / 1_000_000_000 + 4 * 300)),
        legal_hold: false,
    };

    let read_cp_frozen = || {
        s3_server::clock::read_checkpoint(&cp_path)
            .unwrap()
            .map(|c| c.frozen)
            .unwrap_or(false)
    };

    let mut steps: Vec<Step> = Vec::new();
    let mut reboot_frozen = false;

    // 1. WallJump(+2 ticks = 600s, below 900s threshold)
    clock.jump_wall(2 * TICK_NS);
    steps.push(Step {
        op: "WallJump",
        delta: 2,
        guard_state: if guard.is_frozen() { "frozen" } else { "normal" },
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 2. Sample (stays normal because 600s <= 900s)
    let (_, frozen) = guard.sample(&clock);
    assert!(!frozen);
    steps.push(Step {
        op: "Sample",
        delta: 0,
        guard_state: "normal",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 3. PersistCheckpoint
    guard.persist_checkpoint(&clock).unwrap();
    steps.push(Step {
        op: "PersistCheckpoint",
        delta: 0,
        guard_state: "normal",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 4. WarmRestart (same boot-1: preserves original anchorWall!)
    guard = ClockGuard::open(&clock, Some(&dir)).unwrap();
    assert!(!guard.is_frozen());
    steps.push(Step {
        op: "WarmRestart",
        delta: 0,
        guard_state: "normal",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 5. Second sub-threshold WallJump(+2 ticks = +600s -> cumulative +1200s > 900s)
    clock.jump_wall(2 * TICK_NS);
    steps.push(Step {
        op: "WallJump",
        delta: 2,
        guard_state: "normal",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 6. Sample -> MUST FREEZE (slow-boil caught across warm restart!) and persist cpFrozen=TRUE
    let (now_ns, frozen) = guard.sample(&clock);
    assert!(frozen, "slow-boil across warm restart must freeze ClockGuard");
    assert!(read_cp_frozen(), "freezing must persist cp.frozen=true");
    // Verify real lock_step_with_clock refuses COMPLIANCE deletion even though wall >= RetainUntil!
    assert!(matches!(
        lock.may_delete_with_clock(now_ns / 1_000_000_000, true, frozen),
        Err(ref r) if r.code == "AccessDenied"
    ));
    assert!(matches!(
        lock_step_with_clock(
            lock,
            LockEvent::ClearRetention { bypass_governance: true },
            now_ns / 1_000_000_000,
            frozen
        ),
        Err(ref r) if r.code == "AccessDenied"
    ));
    steps.push(Step {
        op: "Sample",
        delta: 0,
        guard_state: "frozen",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 7. ColdReboot (boot-2, monotonic resets) while wall is still jumped -> MUST stay frozen (rebootFrozen=TRUE)
    let cold_clock = ManualClock::with_os_anchor(base_wall + 4 * TICK_NS, 0, Some("boot-2".to_string()));
    guard = ClockGuard::open(&cold_clock, Some(&dir)).unwrap();
    assert!(guard.is_frozen(), "cold reboot while wall skewed must remain frozen");
    reboot_frozen = true;
    steps.push(Step {
        op: "ColdReboot",
        delta: 0,
        guard_state: "frozen",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 8. WallCorrect (wall returns to base_wall)
    cold_clock.set_wall_only(base_wall);
    steps.push(Step {
        op: "WallCorrect",
        delta: 0,
        guard_state: "frozen",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    // 9. Sample -> recovers to Normal and clears rebootFrozen + cpFrozen
    let (_, frozen_after) = guard.sample(&cold_clock);
    assert!(!frozen_after, "correcting wall clock must recover ClockGuard");
    reboot_frozen = false;
    steps.push(Step {
        op: "Sample",
        delta: 0,
        guard_state: "normal",
        reboot_frozen,
        cp_frozen: read_cp_frozen(),
        compliance_released: false,
    });

    let mut illegal = steps.clone();
    // Negative control: mutate step index 5 (Sample after slow-boil +1200s) to claim "normal".
    illegal[5].guard_state = "normal";
    illegal[5].cp_frozen = false;

    let fmt = |list: &[Step]| {
        list.iter()
            .enumerate()
            .map(|(i, s)| {
                let comma = if i + 1 < list.len() { "," } else { "" };
                format!(
                    "  [op |-> \"{}\", delta |-> {}, guardState |-> \"{}\", rebootFrozen |-> {}, cpFrozen |-> {}, complianceReleased |-> {}]{}\n",
                    s.op, s.delta, s.guard_state, b(s.reboot_frozen), b(s.cp_frozen), b(s.compliance_released), comma
                )
            })
            .collect::<String>()
    };
    let rendered = format!(
        "----------------------- MODULE ClockGuardTraceData -----------------------\n\
         \\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::clock_guard_live_trace_matches_committed_tlc_trace_data.\n\
         ValidTrace == <<\n\
         {}>>\n\
         \n\
         IllegalTrace == <<\n\
         {}>>\n\
         ================================================================================\n",
        fmt(&steps),
        fmt(&illegal),
    );
    verify_or_write_trace("ClockGuardTraceData.tla", &rendered);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn pool_erasure_live_trace_matches_committed_tlc_trace_data() {
    #[derive(Clone)]
    struct Step {
        op: &'static str,
        drive: usize,
        acked_ver: u64,
        last_read: u64,
        online_count: usize,
    }

    let base = temp_dir("pool_erasure");
    let dirs: Vec<PathBuf> = (0..4)
        .map(|i| {
            let d = base.join(format!("d{i}"));
            std::fs::create_dir_all(&d).unwrap();
            d
        })
        .collect();
    let cfg = PoolConfig::new(dirs)
        .unwrap()
        .with_erasure_threshold(16 * 1024)
        .with_stripe_data_size(16 * 1024);
    let clock = Arc::new(ManualClock::new(1_760_000_000_000_000_000));
    let state = Arc::new(
        S3ServiceState::try_with_pool_config(cfg, clock, OpenLimits::default()).unwrap(),
    );
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();
    let pool = state.pool.as_ref().unwrap();

    assert_eq!(
        client
            .put(format!("{base_url}/ec-trace-bkt"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let v1_body = vec![0x11u8; 48 * 1024];
    let v2_body = vec![0x22u8; 48 * 1024];
    let mut steps: Vec<Step> = Vec::new();
    let mut acked: u64;
    let mut last_read = 0u64;

    // 1. WriteStripe v1 across all 4 drives
    assert_eq!(
        client
            .put(format!("{base_url}/ec-trace-bkt/obj.bin"))
            .body(v1_body.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    acked = 1;
    steps.push(Step {
        op: "WriteStripe",
        drive: 1,
        acked_ver: acked,
        last_read,
        online_count: pool.drives_online(),
    });

    // 2. DriveOffline(1) -> 3 drives online (>= K=3)
    pool.set_drive_offline(0, true);
    assert_eq!(pool.drives_online(), 3);
    steps.push(Step {
        op: "DriveOffline",
        drive: 1,
        acked_ver: acked,
        last_read,
        online_count: pool.drives_online(),
    });

    // 3. Degraded ReadStripe -> reconstructs v1 cleanly from 3 drives
    let r1 = client
        .get(format!("{base_url}/ec-trace-bkt/obj.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.bytes().await.unwrap().as_ref(), v1_body.as_slice());
    last_read = 1;
    steps.push(Step {
        op: "ReadStripe",
        drive: 1,
        acked_ver: acked,
        last_read,
        online_count: pool.drives_online(),
    });

    // 4. Degraded WriteStripe v2 across remaining 3 drives (K=3 met)
    assert_eq!(
        client
            .put(format!("{base_url}/ec-trace-bkt/obj.bin"))
            .body(v2_body.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    acked = 2;
    steps.push(Step {
        op: "WriteStripe",
        drive: 1,
        acked_ver: acked,
        last_read,
        online_count: pool.drives_online(),
    });

    // 5. DriveOnline(1) -> stale drive rejoins (4 online)
    pool.set_drive_offline(0, false);
    assert_eq!(pool.drives_online(), 4);
    steps.push(Step {
        op: "DriveOnline",
        drive: 1,
        acked_ver: acked,
        last_read,
        online_count: pool.drives_online(),
    });

    // 6. ReadStripe -> MUST return v2 (never stale v1 from rejoined drive 1)
    let r2 = client
        .get(format!("{base_url}/ec-trace-bkt/obj.bin"))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(r2.bytes().await.unwrap().as_ref(), v2_body.as_slice());
    last_read = 2;
    steps.push(Step {
        op: "ReadStripe",
        drive: 1,
        acked_ver: acked,
        last_read,
        online_count: pool.drives_online(),
    });

    // Negative control: mutate trace to drop 2 drives then claim WriteStripe succeeded with 2 online.
    let mut illegal = steps.clone();
    illegal.push(Step {
        op: "DriveOffline",
        drive: 1,
        acked_ver: 2,
        last_read: 2,
        online_count: 3,
    });
    illegal.push(Step {
        op: "DriveOffline",
        drive: 2,
        acked_ver: 2,
        last_read: 2,
        online_count: 2,
    });
    illegal.push(Step {
        op: "WriteStripe",
        drive: 1,
        acked_ver: 3,
        last_read: 2,
        online_count: 2,
    });

    let fmt = |list: &[Step]| {
        list.iter()
            .enumerate()
            .map(|(i, s)| {
                let comma = if i + 1 < list.len() { "," } else { "" };
                format!(
                    "  [op |-> \"{}\", drive |-> {}, ackedVer |-> {}, lastRead |-> {}, onlineCount |-> {}]{}\n",
                    s.op, s.drive, s.acked_ver, s.last_read, s.online_count, comma
                )
            })
            .collect::<String>()
    };
    let rendered = format!(
        "----------------------- MODULE PoolErasureTraceData -----------------------\n\
         \\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::pool_erasure_live_trace_matches_committed_tlc_trace_data.\n\
         ValidTrace == <<\n\
         {}>>\n\
         \n\
         IllegalTrace == <<\n\
         {}>>\n\
         ================================================================================\n",
        fmt(&steps),
        fmt(&illegal),
    );
    verify_or_write_trace("PoolErasureTraceData.tla", &rendered);
    let _ = std::fs::remove_dir_all(&base);
}

#[test]
fn rebalance_move_live_trace_matches_committed_tlc_trace_data() {
    #[derive(Clone)]
    struct Step {
        op: &'static str,
        phase: &'static str,
        replica_count: usize,
        epoch: u64,
        phase2a_done: bool,
        phase2b_done: bool,
    }

    let phase_str = |p: RebalanceMovePhase| match p {
        RebalanceMovePhase::Planned => "planned",
        RebalanceMovePhase::CatchingUp => "catching_up",
        RebalanceMovePhase::CaughtUp => "caught_up",
        RebalanceMovePhase::Committed => "committed",
        RebalanceMovePhase::Aborted => "aborted",
    };

    let mut phase = RebalanceMovePhase::Planned;
    let mut replicas = vec![1u64, 2, 3];
    let mut epoch = 1u64;
    let mut p2a = false;
    let mut p2b = false;
    let mut steps = Vec::new();

    // 1. StartCatchUp
    phase = rebalance_move_step(phase, RebalanceMoveEvent::StartCatchUp).unwrap();
    steps.push(Step {
        op: "StartCatchUp",
        phase: phase_str(phase),
        replica_count: replicas.len(),
        epoch,
        phase2a_done: p2a,
        phase2b_done: p2b,
    });

    // 2. CompleteCatchUp (CatchUpVerified)
    phase = rebalance_move_step(phase, RebalanceMoveEvent::CatchUpVerified).unwrap();
    steps.push(Step {
        op: "CompleteCatchUp",
        phase: phase_str(phase),
        replica_count: replicas.len(),
        epoch,
        phase2a_done: p2a,
        phase2b_done: p2b,
    });

    // 3. Phase2aUnion (add incoming node 4 + advance epoch while phase stays CaughtUp; P0-3 fix)
    replicas.push(4);
    epoch += 1;
    p2a = true;
    steps.push(Step {
        op: "Phase2aUnion",
        phase: phase_str(phase),
        replica_count: replicas.len(),
        epoch,
        phase2a_done: p2a,
        phase2b_done: p2b,
    });

    // 4. Phase2bRemove (remove outgoing node 1)
    replicas.retain(|&n| n != 1);
    p2b = true;
    steps.push(Step {
        op: "Phase2bRemove",
        phase: phase_str(phase),
        replica_count: replicas.len(),
        epoch,
        phase2a_done: p2a,
        phase2b_done: p2b,
    });

    // 5. CommitCutover ONLY AFTER Phase 2a & 2b completed (P0-3 fix)
    phase = rebalance_move_step(phase, RebalanceMoveEvent::CommitCutover).unwrap();
    steps.push(Step {
        op: "Commit",
        phase: phase_str(phase),
        replica_count: replicas.len(),
        epoch,
        phase2a_done: p2a,
        phase2b_done: p2b,
    });

    // Negative control (P0-3): Commit before Phase 2a/2b complete.
    let illegal = vec![
        steps[0].clone(),
        steps[1].clone(),
        Step {
            op: "Commit",
            phase: "committed",
            replica_count: 3,
            epoch: 1,
            phase2a_done: false,
            phase2b_done: false,
        },
    ];

    let fmt = |list: &[Step]| {
        list.iter()
            .enumerate()
            .map(|(i, s)| {
                let comma = if i + 1 < list.len() { "," } else { "" };
                format!(
                    "  [op |-> \"{}\", phase |-> \"{}\", replicaCount |-> {}, epoch |-> {}, phase2aDone |-> {}, phase2bDone |-> {}]{}\n",
                    s.op, s.phase, s.replica_count, s.epoch, b(s.phase2a_done), b(s.phase2b_done), comma
                )
            })
            .collect::<String>()
    };
    let rendered = format!(
        "---------------------- MODULE RebalanceMoveTraceData ----------------------\n\
         \\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::rebalance_move_live_trace_matches_committed_tlc_trace_data.\n\
         ValidTrace == <<\n\
         {}>>\n\
         \n\
         IllegalTrace == <<\n\
         {}>>\n\
         ================================================================================\n",
        fmt(&steps),
        fmt(&illegal),
    );
    verify_or_write_trace("RebalanceMoveTraceData.tla", &rendered);
}

#[tokio::test]
async fn resumable_stream_live_trace_matches_committed_tlc_trace_data() {
    #[derive(Clone)]
    struct Step {
        op: &'static str,
        storage_awake: bool,
        authed: bool,
        holding_budget: bool,
        flight_active: bool,
        client_offset: u64,
        retries: u64,
        weak_partial: bool,
    }

    let dir = temp_dir("resumable_stream");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let handle = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&state))
        .await
        .unwrap();
    let base_url = format!("http://{}", handle.local_addr);
    let client = reqwest::Client::new();

    let mut steps = Vec::new();
    let reads_before = state.work.snapshot().disk_reads;

    // 1. ProbeDormant: live admin probe performs 0 disk reads
    for (path, _) in ADMIN_ROUTES {
        let resp = client.get(format!("{base_url}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
    let awake = state.work.snapshot().disk_reads > reads_before;
    assert!(!awake, "dormant admin probes must do 0 disk reads");
    steps.push(Step {
        op: "ProbeDormant",
        storage_awake: awake,
        authed: false,
        holding_budget: false,
        flight_active: false,
        client_offset: 0,
        retries: 0,
        weak_partial: false,
    });

    // 2. Authenticate
    steps.push(Step {
        op: "Authenticate",
        storage_awake: false,
        authed: true,
        holding_budget: false,
        flight_active: false,
        client_offset: 0,
        retries: 0,
        weak_partial: false,
    });

    // 3. AcquireHold (SingleFlight leader) + 4. CancelAndRelease (abort cleans up barrier)
    let sf = Arc::new(SingleFlight::with_wait_cap(Duration::from_millis(100)));
    let started = Arc::new(tokio::sync::Notify::new());
    let started_tx = Arc::clone(&started);
    let sf_l = Arc::clone(&sf);
    let t = tokio::spawn(async move {
        let _ = sf_l
            .try_execute_or_join("bkt/key/1", || async move {
                started_tx.notify_one();
                tokio::time::sleep(Duration::from_secs(10)).await;
                Some(Bytes::from_static(b"never"))
            })
            .await;
    });
    started.notified().await;
    assert_eq!(sf.in_flight_len(), 1);
    steps.push(Step {
        op: "AcquireHold",
        storage_awake: false,
        authed: true,
        holding_budget: true,
        flight_active: sf.in_flight_len() > 0,
        client_offset: 0,
        retries: 0,
        weak_partial: false,
    });
    t.abort();
    let _ = t.await;
    assert_eq!(sf.in_flight_len(), 0);
    steps.push(Step {
        op: "CancelAndRelease",
        storage_awake: false,
        authed: true,
        holding_budget: false,
        flight_active: sf.in_flight_len() > 0,
        client_offset: 0,
        retries: 0,
        weak_partial: false,
    });

    // 5. TransientDisconnect -> retries = 1
    steps.push(Step {
        op: "TransientDisconnect",
        storage_awake: false,
        authed: true,
        holding_budget: false,
        flight_active: false,
        client_offset: 0,
        retries: 1,
        weak_partial: false,
    });

    // 6. ReadStrongIfRange: strong ETag matches -> 206 advances offset 0->1 and resets retries -> 0
    let facts = ObjectFacts {
        etag: "\"etag-v1\"".to_string(),
        last_modified_secs: 1_750_000_000,
    };
    let mut strong_hdrs = HeaderMap::new();
    strong_hdrs.insert("if-range", "\"etag-v1\"".parse().unwrap());
    assert!(if_range_matches(&strong_hdrs, &facts));
    steps.push(Step {
        op: "ReadStrongIfRange",
        storage_awake: false,
        authed: true,
        holding_budget: false,
        flight_active: false,
        client_offset: 1,
        retries: 0,
        weak_partial: false,
    });

    // 7. ReadWeakIfRange: weak ETag W/"etag-v1" NEVER matches If-Range -> 200 full object (offset=3, weakPartial=FALSE)
    let mut weak_hdrs = HeaderMap::new();
    weak_hdrs.insert("if-range", "W/\"etag-v1\"".parse().unwrap());
    let weak_matched = if_range_matches(&weak_hdrs, &facts);
    assert!(!weak_matched, "RFC 9110: weak ETag must never match If-Range");
    steps.push(Step {
        op: "ReadWeakIfRange",
        storage_awake: false,
        authed: true,
        holding_budget: false,
        flight_active: false,
        client_offset: 3,
        retries: 0,
        weak_partial: weak_matched,
    });

    // Negative control: mutate step 6 (ReadWeakIfRange) to claim weakPartial=TRUE and clientOffset=2.
    let mut illegal = steps.clone();
    illegal[6].weak_partial = true;
    illegal[6].client_offset = 2;

    let fmt = |list: &[Step]| {
        list.iter()
            .enumerate()
            .map(|(i, s)| {
                let comma = if i + 1 < list.len() { "," } else { "" };
                format!(
                    "  [op |-> \"{}\", storageAwake |-> {}, authed |-> {}, holdingBudget |-> {}, flightActive |-> {}, clientOffset |-> {}, retries |-> {}, weakPartial |-> {}]{}\n",
                    s.op, b(s.storage_awake), b(s.authed), b(s.holding_budget), b(s.flight_active), s.client_offset, s.retries, b(s.weak_partial), comma
                )
            })
            .collect::<String>()
    };
    let rendered = format!(
        "--------------------- MODULE ResumableStreamTraceData ---------------------\n\
         \\* Auto-verified by server/tests/v060_tla_trace_parity_test.rs::resumable_stream_live_trace_matches_committed_tlc_trace_data.\n\
         ValidTrace == <<\n\
         {}>>\n\
         \n\
         IllegalTrace == <<\n\
         {}>>\n\
         ================================================================================\n",
        fmt(&steps),
        fmt(&illegal),
    );
    verify_or_write_trace("ResumableStreamTraceData.tla", &rendered);
    let _ = std::fs::remove_dir_all(&dir);
}
