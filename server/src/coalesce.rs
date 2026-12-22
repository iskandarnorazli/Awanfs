//! awan-storage/server/src/coalesce.rs
//! Single-Flight Read Coalescing Engine (Thundering Herd Defense)
//! Reference: awan-storage/EDGE_CASES_AND_CONTRACTS.md Section 1 Contract 3

use crate::fsm::{single_flight_step, SingleFlightAction, SingleFlightEvent, SingleFlightPhase};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;

/// Default bounded hold cap for a follower waiting on an in-flight leader read.
pub const DEFAULT_SINGLE_FLIGHT_WAIT: Duration = Duration::from_secs(30);

/// Explicit outcome of a fallible single-flight coalesced read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SingleFlightError {
    /// The underlying loader returned `None` (I/O error or checksum failure).
    ReadFailed,
    /// The leader future was cancelled/dropped before delivering a result.
    LeaderCancelled,
    /// Follower exceeded the bounded wait cap waiting for the leader.
    WaitTimeout,
}

#[derive(Clone)]
pub struct SingleFlight {
    in_flight: Arc<Mutex<HashMap<String, broadcast::Sender<Option<Bytes>>>>>,
    pub disk_read_count: Arc<AtomicUsize>,
    wait_cap: Duration,
}

/// RAII guard ensuring a cancelled or panicked leader ALWAYS removes its key from
/// `in_flight` and drops the sender so subsequent GETs never hit a stranded entry.
struct LeaderGuard {
    in_flight: Arc<Mutex<HashMap<String, broadcast::Sender<Option<Bytes>>>>>,
    key: String,
    armed: bool,
}

impl LeaderGuard {
    fn complete(mut self, value: Option<Bytes>) {
        self.armed = false;
        let mut map = self.in_flight.lock();
        let phase = if map.contains_key(&self.key) {
            SingleFlightPhase::InFlight
        } else {
            SingleFlightPhase::Absent
        };
        let (next, action) = single_flight_step(phase, SingleFlightEvent::LeaderFinished);
        debug_assert_eq!(next, SingleFlightPhase::Absent);
        if action == SingleFlightAction::CompleteAndBroadcast {
            if let Some(sender) = map.remove(&self.key) {
                let _ = sender.send(value);
            }
        }
    }
}

impl Drop for LeaderGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut map = self.in_flight.lock();
        let phase = if map.contains_key(&self.key) {
            SingleFlightPhase::InFlight
        } else {
            SingleFlightPhase::Absent
        };
        let (next, action) = single_flight_step(phase, SingleFlightEvent::LeaderCancelled);
        debug_assert_eq!(next, SingleFlightPhase::Absent);
        if action == SingleFlightAction::CleanupOnCancel {
            map.remove(&self.key);
        }
    }
}

impl SingleFlight {
    pub fn new() -> Self {
        Self::with_wait_cap(DEFAULT_SINGLE_FLIGHT_WAIT)
    }

    pub fn with_wait_cap(wait_cap: Duration) -> Self {
        Self {
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            disk_read_count: Arc::new(AtomicUsize::new(0)),
            wait_cap,
        }
    }

    /// Number of currently tracked in-flight keys (diagnostic/test hook).
    pub fn in_flight_len(&self) -> usize {
        self.in_flight.lock().len()
    }

    /// Fallible coalesced read with RAII cancel-cleanup and bounded follower hold cap.
    /// Unlike `execute_or_join`, a `None` read failure is preserved distinctly from a 0-byte
    /// payload `Some(Bytes::new())`.
    pub async fn try_execute_or_join<F, Fut>(
        &self,
        key: &str,
        fetch_fn: F,
    ) -> Result<Bytes, SingleFlightError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Option<Bytes>>,
    {
        let (action, maybe_rx) = {
            let mut map = self.in_flight.lock();
            let phase = if map.contains_key(key) {
                SingleFlightPhase::InFlight
            } else {
                SingleFlightPhase::Absent
            };
            let (next, action) = single_flight_step(phase, SingleFlightEvent::Enter);
            debug_assert_eq!(next, SingleFlightPhase::InFlight);
            match action {
                SingleFlightAction::BecomeLeader => {
                    let (tx, _rx) = broadcast::channel(1);
                    map.insert(key.to_string(), tx);
                    (action, None)
                }
                SingleFlightAction::SubscribeFollower => {
                    let rx = map.get(key).expect("in_flight entry present").subscribe();
                    (action, Some(rx))
                }
                _ => unreachable!("Enter only produces BecomeLeader or SubscribeFollower"),
            }
        };

        match action {
            SingleFlightAction::BecomeLeader => {
                let guard = LeaderGuard {
                    in_flight: Arc::clone(&self.in_flight),
                    key: key.to_string(),
                    armed: true,
                };
                self.disk_read_count.fetch_add(1, Ordering::SeqCst);
                let result = fetch_fn().await;
                guard.complete(result.clone());
                result.ok_or(SingleFlightError::ReadFailed)
            }
            SingleFlightAction::SubscribeFollower => {
                let mut rx = maybe_rx.expect("follower has receiver");
                match tokio::time::timeout(self.wait_cap, rx.recv()).await {
                    Ok(Ok(Some(bytes))) => Ok(bytes),
                    Ok(Ok(None)) => Err(SingleFlightError::ReadFailed),
                    Ok(Err(_)) => Err(SingleFlightError::LeaderCancelled),
                    Err(_) => Err(SingleFlightError::WaitTimeout),
                }
            }
            _ => unreachable!(),
        }
    }

    /// Infallible convenience wrapper preserved for existing callers; still enforces cancel-cleanup
    /// and bounded follower waits via [`Self::try_execute_or_join`].
    pub async fn execute_or_join<F, Fut>(&self, key: &str, fetch_fn: F) -> Bytes
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Bytes>,
    {
        self.try_execute_or_join(key, || async move { Some(fetch_fn().await) })
            .await
            .unwrap_or_default()
    }
}

impl Default for SingleFlight {
    fn default() -> Self {
        Self::new()
    }
}
