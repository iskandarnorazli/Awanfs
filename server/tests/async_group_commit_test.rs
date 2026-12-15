//! #557: Async group commit waits on targeted Tokio wakers instead of blocking-pool threads and
//! `Condvar::notify_all()`.

use reqwest::StatusCode;
use s3_server::clock::{Clock, SystemClock};
use s3_server::fsm::VolumePhase;
use s3_server::sim::{SimFault, SimFs, SimOp};
use s3_server::{start_s3_reactor, Durability, S3ServiceState, VolumeError, VolumeManager};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct CountWake(AtomicUsize);

impl CountWake {
    fn new() -> Arc<Self> {
        Arc::new(Self(AtomicUsize::new(0)))
    }

    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn sim_group_volume(dir: &Path) -> (SimFs, Arc<VolumeManager<SimFs>>) {
    let fs = SimFs::new();
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let vm = Arc::new(VolumeManager::open_with(&fs, dir, 1, false, clock).unwrap());
    vm.set_durability(Durability::Group);
    (fs, vm)
}

fn poll_once<F: Future + Unpin>(fut: &mut F, counter: &Arc<CountWake>) -> Poll<F::Output> {
    let waker = Waker::from(Arc::clone(counter));
    let mut cx = Context::from_waker(&waker);
    Pin::new(fut).poll(&mut cx)
}

#[tokio::test]
async fn grouped_commit_wakes_only_covered_waiters_and_one_next_syncer() {
    let dir = Path::new("sim/async_group_targeted");
    let (fs, vm) = sim_group_volume(dir);
    let data = fs.file(&dir.join("volume_0001.dat")).unwrap();

    let seq_a = vm.write_needle(1, "a", b"payload-a", 1, 0, 0).unwrap().seq;
    let seq_b = vm.write_needle(1, "b", b"payload-b", 1, 0, 0).unwrap().seq;

    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    data.after_next_sync(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    }));

    let vm1 = Arc::clone(&vm);
    let h1 = tokio::spawn(async move { vm1.make_durable_async(seq_a).await });
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap()).await.unwrap();

    // Sync #1 took target = 2 (covers seq_a and seq_b). Poll seq_b while Sync #1 is paused.
    let wake_cov = CountWake::new();
    let mut fut_cov = Box::pin(vm.make_durable_async(seq_b));
    assert!(matches!(poll_once(&mut fut_cov, &wake_cov), Poll::Pending));

    // Writes arriving while Sync #1 is paused are not covered by target = 2.
    let mut uncov_futs = Vec::new();
    let mut uncov_wakes = Vec::new();
    for i in 0..8 {
        let s = vm.write_needle(1, &format!("c{}", i), b"uncovered", 1, 0, 0).unwrap().seq;
        let w = CountWake::new();
        let mut fut = Box::pin(vm.make_durable_async(s));
        assert!(matches!(poll_once(&mut fut, &w), Poll::Pending));
        uncov_wakes.push(w);
        uncov_futs.push(Some(fut));
    }

    // Prepare Sync #2 pause before releasing Sync #1.
    let (entered2_tx, entered2_rx) = mpsc::sync_channel(1);
    let (release2_tx, release2_rx) = mpsc::sync_channel(1);
    data.after_next_sync(Box::new(move || {
        entered2_tx.send(()).unwrap();
        release2_rx.recv().unwrap();
    }));

    release_tx.send(()).unwrap();
    h1.await.unwrap().unwrap();

    // Covered waiter was woken and finishes immediately; among 8 uncovered waiters, ONLY ONE was woken.
    assert_eq!(wake_cov.count(), 1, "covered waiter should be woken exactly once");
    assert!(matches!(poll_once(&mut fut_cov, &wake_cov), Poll::Ready(Ok(()))));

    let woken: Vec<usize> = uncov_wakes
        .iter()
        .enumerate()
        .filter_map(|(i, w)| (w.count() > 0).then_some(i))
        .collect();
    assert_eq!(woken.len(), 1, "only one uncovered waiter should be woken to start the next sync");
    let elected = woken[0];
    assert_eq!(uncov_wakes[elected].count(), 1);

    // Poll the elected waiter to start Sync #2 and wait until Sync #2 is inside sync_data().
    let mut elected_fut = uncov_futs[elected].take().unwrap();
    assert!(matches!(poll_once(&mut elected_fut, &uncov_wakes[elected]), Poll::Pending));
    tokio::task::spawn_blocking(move || entered2_rx.recv().unwrap()).await.unwrap();

    for (i, w) in uncov_wakes.iter().enumerate() {
        if i != elected {
            assert_eq!(w.count(), 0, "other uncovered waiter {} must remain asleep until Sync #2 finishes", i);
        }
    }

    release2_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), elected_fut).await.unwrap().unwrap();

    for (i, slot) in uncov_futs.iter_mut().enumerate() {
        if let Some(ref mut fut) = slot {
            assert_eq!(uncov_wakes[i].count(), 1, "waiter {} woken after Sync #2 covers it", i);
            assert!(matches!(poll_once(fut, &uncov_wakes[i]), Poll::Ready(Ok(()))));
        }
    }
    assert_eq!(data.calls(SimOp::Sync), 2);

    // Also verify a 64-task concurrent batch completes in a single group sync.
    let dir_batch = Path::new("sim/async_group_batch64");
    let (fs_b, vm_b) = sim_group_volume(dir_batch);
    let data_b = fs_b.file(&dir_batch.join("volume_0001.dat")).unwrap();
    let seqs: Vec<u64> = (0..64)
        .map(|i| vm_b.write_needle(1, &format!("k{}", i), b"batch", 1, 0, 0).unwrap().seq)
        .collect();
    let handles: Vec<_> = seqs
        .into_iter()
        .map(|s| {
            let vm_b = Arc::clone(&vm_b);
            tokio::spawn(async move { vm_b.make_durable_async(s).await })
        })
        .collect();
    for h in handles {
        h.await.unwrap().unwrap();
    }
    assert_eq!(data_b.calls(SimOp::Sync), 1, "64 concurrent async waiters share one volume sync");
    assert_eq!(vm_b.work_counters().snapshot().disk_syncs, 2, "one volume sync and one journal sync");
}

#[tokio::test]
async fn dropped_elected_waiter_hands_off_without_deadlocking_remaining_waiters() {
    let dir = Path::new("sim/async_group_drop_handoff");
    let (fs, vm) = sim_group_volume(dir);
    let data = fs.file(&dir.join("volume_0001.dat")).unwrap();

    let seq1 = vm.write_needle(1, "s1", b"one", 1, 0, 0).unwrap().seq;
    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    data.after_next_sync(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    }));

    let vm1 = Arc::clone(&vm);
    let h1 = tokio::spawn(async move { vm1.make_durable_async(seq1).await });
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap()).await.unwrap();

    let mut wakes = Vec::new();
    let mut futs = Vec::new();
    for i in 0..3 {
        let s = vm.write_needle(1, &format!("w{}", i), b"wait", 1, 0, 0).unwrap().seq;
        let w = CountWake::new();
        let mut fut = Box::pin(vm.make_durable_async(s));
        assert!(matches!(poll_once(&mut fut, &w), Poll::Pending));
        wakes.push(w);
        futs.push(Some(fut));
    }

    release_tx.send(()).unwrap();
    h1.await.unwrap().unwrap();

    let woken: Vec<usize> = wakes
        .iter()
        .enumerate()
        .filter_map(|(i, w)| (w.count() > 0).then_some(i))
        .collect();
    assert_eq!(woken.len(), 1);
    let elected = woken[0];

    // Drop the elected future without polling it again; another queued waiter must be woken at once.
    drop(futs[elected].take().unwrap());
    let next_woken: Vec<usize> = wakes
        .iter()
        .enumerate()
        .filter_map(|(i, w)| (i != elected && w.count() > 0).then_some(i))
        .collect();
    assert_eq!(next_woken.len(), 1, "dropping elected waiter hands off to one remaining waiter");

    for slot in futs.into_iter().flatten() {
        tokio::time::timeout(Duration::from_secs(5), slot)
            .await
            .expect("remaining waiter must not deadlock")
            .unwrap();
    }
}

#[tokio::test]
async fn elected_waiter_covered_by_sneaking_sync_still_wakes_newer_waiters() {
    let dir = Path::new("sim/async_group_sneak_sync");
    let (fs, vm) = sim_group_volume(dir);
    let data = fs.file(&dir.join("volume_0001.dat")).unwrap();

    let seq1 = vm.write_needle(1, "s1", b"one", 1, 0, 0).unwrap().seq;
    let (entered1_tx, entered1_rx) = mpsc::sync_channel(1);
    let (release1_tx, release1_rx) = mpsc::sync_channel(1);
    data.after_next_sync(Box::new(move || {
        entered1_tx.send(()).unwrap();
        release1_rx.recv().unwrap();
    }));

    let vm1 = Arc::clone(&vm);
    let h1 = tokio::spawn(async move { vm1.make_durable_async(seq1).await });
    tokio::task::spawn_blocking(move || entered1_rx.recv().unwrap()).await.unwrap();

    // W1 (seq = 2) parks while Sync #1 runs.
    let seq2 = vm.write_needle(1, "w1", b"w1", 1, 0, 0).unwrap().seq;
    let wake1 = CountWake::new();
    let mut fut1 = Box::pin(vm.make_durable_async(seq2));
    assert!(matches!(poll_once(&mut fut1, &wake1), Poll::Pending));

    // Sync #1 finishes and elects W1 (wake1 == 1), but W1 has not polled yet.
    release1_tx.send(()).unwrap();
    h1.await.unwrap().unwrap();
    assert_eq!(wake1.count(), 1);

    // W2 (seq = 3) arrives first and starts Sync #2 (`target = 3`, covering W1).
    let seq3 = vm.write_needle(1, "w2", b"w2", 1, 0, 0).unwrap().seq;
    let (entered2_tx, entered2_rx) = mpsc::sync_channel(1);
    let (release2_tx, release2_rx) = mpsc::sync_channel(1);
    data.after_next_sync(Box::new(move || {
        entered2_tx.send(()).unwrap();
        release2_rx.recv().unwrap();
    }));
    let vm2 = Arc::clone(&vm);
    let h2 = tokio::spawn(async move { vm2.make_durable_async(seq3).await });
    tokio::task::spawn_blocking(move || entered2_rx.recv().unwrap()).await.unwrap();

    // W3 (seq = 4) parks while Sync #2 is in flight.
    let seq4 = vm.write_needle(1, "w3", b"w3", 1, 0, 0).unwrap().seq;
    let wake3 = CountWake::new();
    let fut3 = Box::pin(vm.make_durable_async(seq4));
    let mut fut3 = fut3;
    assert!(matches!(poll_once(&mut fut3, &wake3), Poll::Pending));

    // Sync #2 finishes: even though W1 hasn't polled yet, W3 must be woken!
    release2_tx.send(()).unwrap();
    h2.await.unwrap().unwrap();
    assert_eq!(wake3.count(), 1, "newer uncovered waiter must be woken after sneaking sync covers stale elected waiter");
    assert!(matches!(poll_once(&mut fut1, &wake1), Poll::Ready(Ok(()))));

    tokio::time::timeout(Duration::from_secs(5), fut3)
        .await
        .expect("W3 must not be stranded after W1 turns out Durable")
        .unwrap();
}

#[tokio::test]
async fn poisoned_volume_wakes_all_async_waiters_with_error() {
    let dir = Path::new("sim/async_group_poison");
    let (fs, vm) = sim_group_volume(dir);
    let data = fs.file(&dir.join("volume_0001.dat")).unwrap();
    let journal = fs.file(&dir.join("volume_0001.idx")).unwrap();

    let durable = vm.write_needle(1, "before", b"ok", 1, 0, 0).unwrap().seq;
    vm.make_durable_async(durable).await.unwrap();

    let s2 = vm.write_needle(1, "lost2", b"two", 1, 0, 0).unwrap().seq;
    let s3 = vm.write_needle(1, "lost3", b"three", 1, 0, 0).unwrap().seq;
    let s4 = vm.write_needle(1, "lost4", b"four", 1, 0, 0).unwrap().seq;

    let (entered_tx, entered_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    data.after_next_sync(Box::new(move || {
        entered_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    }));

    let vm_sync = Arc::clone(&vm);
    let h_sync = tokio::spawn(async move { vm_sync.make_durable_async(s2).await });
    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap()).await.unwrap();

    let vm3 = Arc::clone(&vm);
    let vm4 = Arc::clone(&vm);
    let w3 = CountWake::new();
    let w4 = CountWake::new();
    let mut fut3 = Box::pin(vm3.make_durable_async(s3));
    let mut fut4 = Box::pin(vm4.make_durable_async(s4));
    assert!(matches!(poll_once(&mut fut3, &w3), Poll::Pending));
    assert!(matches!(poll_once(&mut fut4, &w4), Poll::Pending));

    // Fail the journal sync of the in-flight sync so it poisons the volume.
    journal.arm(SimOp::Sync, SimFault::Eio);
    release_tx.send(()).unwrap();

    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), h_sync).await.unwrap().unwrap(),
        Err(VolumeError::Io(_))
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), fut3).await.unwrap(),
        Err(VolumeError::Io(_))
    ));
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(5), fut4).await.unwrap(),
        Err(VolumeError::Io(_))
    ));
    assert_eq!(vm.phase(), VolumePhase::Poisoned);
    assert!(vm.make_durable_async(durable).await.is_ok(), "already durable write stays durable");
    assert!(
        matches!(vm.make_durable_async(s3).await, Err(VolumeError::Io(_))),
        "poisoned volume refuses later waits"
    );
}

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_async_gc_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[tokio::test]
async fn poisoned_volume_rolls_over_and_surfaces_errors_over_s3_state() {
    let dir = temp_dir("rollover");
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert_eq!(c.put(format!("{}/gc-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
    let one = vec![1u8; 2048];
    let three = vec![3u8; 2048];
    assert_eq!(
        c.put(format!("{}/gc-bkt/one", url)).body(one.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );

    let first = state.active_volume_id.load(Ordering::SeqCst);
    state.volume_manager.read().clone().unwrap().fail_next_sync();

    let res = c.put(format!("{}/gc-bkt/two", url)).body(vec![2u8; 2048]).send().await.unwrap();
    assert_eq!(res.status(), StatusCode::INTERNAL_SERVER_ERROR, "failed async sync surfaces 500");
    assert_ne!(state.active_volume_id.load(Ordering::SeqCst), first, "poisoned volume rolls over at once");

    assert_eq!(
        c.put(format!("{}/gc-bkt/three", url)).body(three.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    let g1 = c.get(format!("{}/gc-bkt/one", url)).send().await.unwrap();
    assert_eq!(g1.status(), StatusCode::OK);
    assert_eq!(g1.bytes().await.unwrap().as_ref(), one.as_slice());

    let g3 = c.get(format!("{}/gc-bkt/three", url)).send().await.unwrap();
    assert_eq!(g3.status(), StatusCode::OK);
    assert_eq!(g3.bytes().await.unwrap().as_ref(), three.as_slice());

    handle.shutdown();
    drop(state);
    let _ = std::fs::remove_dir_all(&dir);
}
