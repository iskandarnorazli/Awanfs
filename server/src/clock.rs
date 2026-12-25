//! One clock for the whole server (#158).
//!
//! Production code reads the wall clock only through [`Clock`]; tests inject
//! [`ManualClock`] so time-dependent behaviour never sleeps.

use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::fsm::{
    clock_guard_step, ClockGuardEvent, ClockGuardState, CLOCK_JUMP_THRESHOLD_NS,
};

/// File name of the atomic clock checkpoint inside `--data-dir` (#800).
pub const CLOCK_CHECKPOINT_FILE: &str = "clock.checkpoint";
/// Current schema version of [`ClockCheckpoint`].
pub const CLOCK_CHECKPOINT_VERSION: u32 = 1;

fn process_monotonic_ns() -> u64 {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    let origin = ORIGIN.get_or_init(Instant::now);
    origin.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

#[cfg(all(windows, not(miri)))]
extern "system" {
    fn GetTickCount64() -> u64;
}

fn system_os_monotonic_ns() -> Option<u64> {
    #[cfg(all(target_os = "linux", not(miri)))]
    {
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `ts` is a valid out-pointer for `clock_gettime`.
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) };
        if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
            return Some(
                (ts.tv_sec as u64)
                    .saturating_mul(1_000_000_000)
                    .saturating_add(ts.tv_nsec as u64),
            );
        }
        None
    }
    #[cfg(all(unix, not(target_os = "linux"), not(miri)))]
    {
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: `ts` is a valid out-pointer for `clock_gettime`.
        let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
        if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
            return Some(
                (ts.tv_sec as u64)
                    .saturating_mul(1_000_000_000)
                    .saturating_add(ts.tv_nsec as u64),
            );
        }
        None
    }
    #[cfg(all(windows, not(miri)))]
    {
        // SAFETY: `GetTickCount64` takes no arguments and returns ms since system boot.
        let ms = unsafe { GetTickCount64() };
        Some(ms.saturating_mul(1_000_000))
    }
    #[cfg(any(miri, not(any(unix, windows))))]
    {
        None
    }
}

fn system_os_boot_id() -> Option<String> {
    #[cfg(all(target_os = "linux", not(miri)))]
    {
        fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }
    #[cfg(all(target_os = "macos", not(miri)))]
    {
        let mut buf = [0u8; 64];
        let mut len: libc::size_t = buf.len();
        // SAFETY: `sysctlbyname` writes at most `len` bytes into `buf` and updates `len`.
        let rc = unsafe {
            libc::sysctlbyname(
                c"kern.bootsessionuuid".as_ptr(),
                buf.as_mut_ptr().cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc == 0 && len > 0 && len <= buf.len() {
            let s = String::from_utf8_lossy(&buf[..len])
                .trim_end_matches('\0')
                .trim()
                .to_string();
            if !s.is_empty() {
                return Some(s);
            }
        }
        None
    }
    #[cfg(all(windows, not(miri)))]
    {
        use windows_sys::Win32::Foundation::{ERROR_SUCCESS, FILETIME};
        use windows_sys::Win32::System::Registry::{
            RegCloseKey, RegGetValueW, RegOpenKeyExW, RegQueryInfoKeyW, HKEY, HKEY_LOCAL_MACHINE,
            KEY_READ, RRF_RT_REG_DWORD, RRF_RT_REG_SZ,
        };

        fn wide(s: &str) -> Vec<u16> {
            s.encode_utf16().chain(std::iter::once(0)).collect()
        }

        // 1. Read volatile HKLM\HARDWARE creation timestamp: recreated in RAM by ntoskrnl on
        //    every cold boot across all Windows Desktop and Windows Server SKUs (even when
        //    EnablePrefetcher == 0) and unaffected by post-boot wall-clock jumps (F-03, #884).
        let hw_subkey = wide("HARDWARE");
        let mut hkey: HKEY = std::ptr::null_mut();
        let hw_ft: Option<u64> = {
            // SAFETY: `hw_subkey` is NUL-terminated UTF-16 and `hkey` is a valid out-pointer.
            let open_rc = unsafe {
                RegOpenKeyExW(HKEY_LOCAL_MACHINE, hw_subkey.as_ptr(), 0, KEY_READ, &mut hkey)
            };
            if open_rc == ERROR_SUCCESS && !hkey.is_null() {
                let mut ft = FILETIME {
                    dwLowDateTime: 0,
                    dwHighDateTime: 0,
                };
                // SAFETY: `hkey` is an open HKEY; optional pointers are null; `ft` is valid out-pointer.
                let q_rc = unsafe {
                    RegQueryInfoKeyW(
                        hkey,
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        std::ptr::null_mut(),
                        &mut ft,
                    )
                };
                // SAFETY: `hkey` was opened by RegOpenKeyExW above and is closed once.
                unsafe {
                    RegCloseKey(hkey);
                }
                let raw = ((ft.dwHighDateTime as u64) << 32) | (ft.dwLowDateTime as u64);
                if q_rc == ERROR_SUCCESS && raw != 0 {
                    Some(raw)
                } else {
                    None
                }
            } else {
                None
            }
        };

        // 2. Also read PrefetchParameters\BootId when present (monotonic counter on Windows
        //    Desktop; complements hw_ft even if wall clock were rewound across a reboot).
        let subkey = wide(r"SYSTEM\CurrentControlSet\Control\Session Manager\Memory Management\PrefetchParameters");
        let value = wide("BootId");
        let mut boot_id_val: u32 = 0;
        let mut cb: u32 = std::mem::size_of::<u32>() as u32;
        // SAFETY: `boot_id_val` is a valid 4-byte out-buffer with `cb == 4` and NUL-terminated UTF-16 keys.
        let rc = unsafe {
            RegGetValueW(
                HKEY_LOCAL_MACHINE,
                subkey.as_ptr(),
                value.as_ptr(),
                RRF_RT_REG_DWORD,
                std::ptr::null_mut(),
                (&mut boot_id_val as *mut u32).cast(),
                &mut cb,
            )
        };
        let boot_id = if rc == ERROR_SUCCESS && boot_id_val != 0 {
            Some(boot_id_val)
        } else {
            None
        };

        if hw_ft.is_none() && boot_id.is_none() {
            return None;
        }

        let crypto_subkey = wide(r"SOFTWARE\Microsoft\Cryptography");
        let guid_value = wide("MachineGuid");
        let mut guid_buf = [0u16; 128];
        let mut guid_cb: u32 = (guid_buf.len() * std::mem::size_of::<u16>()) as u32;
        // SAFETY: `guid_buf` is a valid wide buffer of `guid_cb` bytes and NUL-terminated UTF-16 keys.
        let guid_rc = unsafe {
            RegGetValueW(
                HKEY_LOCAL_MACHINE,
                crypto_subkey.as_ptr(),
                guid_value.as_ptr(),
                RRF_RT_REG_SZ,
                std::ptr::null_mut(),
                guid_buf.as_mut_ptr().cast(),
                &mut guid_cb,
            )
        };
        let host = if guid_rc == ERROR_SUCCESS && guid_cb >= 2 {
            let units = ((guid_cb as usize) / 2).min(guid_buf.len());
            let guid = String::from_utf16_lossy(&guid_buf[..units])
                .trim_end_matches('\0')
                .trim()
                .to_string();
            if !guid.is_empty() {
                guid
            } else {
                "boot".to_string()
            }
        } else {
            "boot".to_string()
        };

        match (boot_id, hw_ft) {
            (Some(b), Some(hw)) => Some(format!("win:{host}:{b}:{hw}")),
            (None, Some(hw)) => Some(format!("win:{host}:hw:{hw}")),
            (Some(b), None) => Some(format!("win:{host}:{b}")),
            (None, None) => None,
        }
    }
    #[cfg(any(
        miri,
        not(any(target_os = "linux", target_os = "macos", windows))
    ))]
    {
        None
    }
}

/// Source of wall-clock nanoseconds since the Unix epoch, paired with a monotonic clock
/// for forward wall-clock jump detection (#158, #800).
pub trait Clock: Send + Sync {
    fn now_ns(&self) -> u64;

    /// Process-local monotonic nanoseconds (never goes backward, unaffected by wall-clock jumps).
    fn monotonic_ns(&self) -> u64 {
        process_monotonic_ns()
    }

    /// Optional OS-wide monotonic nanoseconds since host boot (for warm-restart jump detection).
    fn os_monotonic_ns(&self) -> Option<u64> {
        None
    }

    /// Optional OS boot identifier (e.g. Linux `/proc/sys/kernel/random/boot_id`).
    /// Present only when the OS guarantees uniqueness per boot so cold reboots never false-positive.
    fn os_boot_id(&self) -> Option<String> {
        None
    }
}

/// Real system wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ns(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64
    }

    fn monotonic_ns(&self) -> u64 {
        process_monotonic_ns()
    }

    fn os_monotonic_ns(&self) -> Option<u64> {
        system_os_monotonic_ns()
    }

    fn os_boot_id(&self) -> Option<String> {
        system_os_boot_id()
    }
}

/// Deterministic clock controlled by tests.
#[derive(Debug)]
pub struct ManualClock {
    now_ns: AtomicU64,
    monotonic_ns: AtomicU64,
    os_monotonic_ns: Option<AtomicU64>,
    os_boot_id: Option<String>,
}

impl ManualClock {
    pub fn new(initial_ns: u64) -> Self {
        Self {
            now_ns: AtomicU64::new(initial_ns),
            monotonic_ns: AtomicU64::new(0),
            os_monotonic_ns: None,
            os_boot_id: None,
        }
    }

    /// Creates a deterministic clock with an explicit OS-wide monotonic counter and boot ID,
    /// allowing restart/replay tests to simulate warm restarts (same boot ID) and cold reboots
    /// (different boot ID).
    pub fn with_os_anchor(
        initial_wall_ns: u64,
        initial_os_mono_ns: u64,
        os_boot_id: Option<String>,
    ) -> Self {
        Self {
            now_ns: AtomicU64::new(initial_wall_ns),
            monotonic_ns: AtomicU64::new(0),
            os_monotonic_ns: Some(AtomicU64::new(initial_os_mono_ns)),
            os_boot_id,
        }
    }

    /// Advances both wall clock and monotonic clock(s) by `delta_ns` (normal passage of time).
    pub fn advance(&self, delta_ns: u64) -> u64 {
        self.monotonic_ns.fetch_add(delta_ns, Ordering::SeqCst);
        if let Some(ref os_mono) = self.os_monotonic_ns {
            os_mono.fetch_add(delta_ns, Ordering::SeqCst);
        }
        self.now_ns.fetch_add(delta_ns, Ordering::SeqCst) + delta_ns
    }

    /// Sets wall clock to `ns`. If `ns` moves forward, advances monotonic clock(s) by the same
    /// delta so existing tests that fast-forward simulated time via `set` do not simulate a jump.
    pub fn set(&self, ns: u64) {
        let prev = self.now_ns.swap(ns, Ordering::SeqCst);
        if ns > prev {
            let delta = ns - prev;
            self.monotonic_ns.fetch_add(delta, Ordering::SeqCst);
            if let Some(ref os_mono) = self.os_monotonic_ns {
                os_mono.fetch_add(delta, Ordering::SeqCst);
            }
        }
    }

    /// Jumps ONLY the wall clock forward by `delta_ns`, leaving monotonic clocks unchanged
    /// (simulates an NTP step, VM resume skew, or malicious host clock jump).
    pub fn jump_wall(&self, delta_ns: u64) -> u64 {
        self.now_ns.fetch_add(delta_ns, Ordering::SeqCst) + delta_ns
    }

    /// Sets ONLY the wall clock to `ns`, leaving monotonic clocks unchanged
    /// (simulates jumping forward or stepping the wall clock back into alignment).
    pub fn set_wall_only(&self, ns: u64) {
        self.now_ns.store(ns, Ordering::SeqCst);
    }

    /// Advances ONLY the monotonic clock(s) by `delta_ns`, leaving the wall clock unchanged.
    pub fn advance_monotonic(&self, delta_ns: u64) -> u64 {
        if let Some(ref os_mono) = self.os_monotonic_ns {
            os_mono.fetch_add(delta_ns, Ordering::SeqCst);
        }
        self.monotonic_ns.fetch_add(delta_ns, Ordering::SeqCst) + delta_ns
    }
}

impl Clock for ManualClock {
    fn now_ns(&self) -> u64 {
        self.now_ns.load(Ordering::SeqCst)
    }

    fn monotonic_ns(&self) -> u64 {
        self.monotonic_ns.load(Ordering::SeqCst)
    }

    fn os_monotonic_ns(&self) -> Option<u64> {
        self.os_monotonic_ns.as_ref().map(|a| a.load(Ordering::SeqCst))
    }

    fn os_boot_id(&self) -> Option<String> {
        self.os_boot_id.clone()
    }
}

/// Persisted monotonic-anchored clock checkpoint stored atomically in `<data-dir>/clock.checkpoint` (#800).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClockCheckpoint {
    pub version: u32,
    pub last_persisted_wall_ns: u64,
    pub monotonic_uptime_delta: u64,
    /// Matched same-boot wall-clock anchor paired with `anchor_os_monotonic_ns`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_wall_ns: Option<u64>,
    /// Matched same-boot OS monotonic anchor paired with `anchor_wall_ns`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor_os_monotonic_ns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os_boot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub os_monotonic_ns: Option<u64>,
    #[serde(default)]
    pub frozen: bool,
}

/// Atomically writes `cp` to `path` via `tmp + fsync + rename` (#800).
pub fn write_checkpoint(path: &Path, cp: &ClockCheckpoint) -> io::Result<()> {
    let mut bytes = serde_json::to_vec_pretty(cp)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    bytes.push(b'\n');
    let tmp_path = path.with_extension("checkpoint.tmp");
    let mut f = File::create(&tmp_path)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    drop(f);
    fs::rename(&tmp_path, path)?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        if let Ok(dir_f) = File::open(parent) {
            let _ = dir_f.sync_all();
        }
    }
    Ok(())
}

/// Reads `clock.checkpoint` from `path`. Returns `Ok(None)` if absent; returns `Err` if unreadable
/// or corrupt (fail-safe so corrupting the checkpoint cannot silently bypass a persisted freeze).
pub fn read_checkpoint(path: &Path) -> io::Result<Option<ClockCheckpoint>> {
    match fs::read(path) {
        Ok(bytes) => {
            let cp: ClockCheckpoint = serde_json::from_slice(&bytes)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("corrupt {}: {}", path.display(), e)))?;
            if cp.version != CLOCK_CHECKPOINT_VERSION {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unsupported {} version {}", path.display(), cp.version),
                ));
            }
            Ok(Some(cp))
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

struct GuardInner {
    anchored: bool,
    state: ClockGuardState,
    /// Trusted wall-clock anchor (ns). Never overwritten with an untrusted jumped wall clock.
    anchor_wall_ns: u64,
    /// Process-local monotonic anchor (ns) corresponding to `anchor_wall_ns`.
    anchor_mono_ns: u64,
    /// Process start monotonic reading (ns) for computing `monotonic_uptime_delta`.
    process_start_mono_ns: u64,
    /// Optional OS-wide monotonic anchor (ns) from boot/checkpoint when `os_boot_id` matches.
    anchor_os_mono_ns: Option<u64>,
    /// Optional OS boot identifier.
    os_boot_id: Option<String>,
    /// Last trusted wall_ns observed while Normal (persisted in `clock.checkpoint`).
    last_trusted_wall_ns: u64,
    /// True if restored as Frozen from a checkpoint without a same-boot OS monotonic anchor.
    reboot_frozen: bool,
    /// Path to `<data-dir>/clock.checkpoint` when backed by a data directory.
    checkpoint_path: Option<PathBuf>,
}

/// Runtime and boot-time forward wall-clock jump guard (#800).
///
/// Tracks wall-clock advancement relative to a monotonic anchor using [`crate::fsm::clock_guard_step`].
/// When forward wall-clock skew exceeds `900s`, enters `Frozen` (suspending lifecycle expiration and
/// Object Lock COMPLIANCE release), logs a structured warning on stderr, updates Prometheus metrics,
/// and persists `frozen: true` in `<data-dir>/clock.checkpoint` without overwriting the last trusted
/// wall-clock timestamp.
pub struct ClockGuard {
    inner: Mutex<GuardInner>,
    /// Serializes checkpoint snapshot+write so concurrent callers never race on
    /// `clock.checkpoint.tmp` or overwrite a newer `Frozen` state with an older `Normal` snapshot.
    /// Lock order: always acquire `write_lock` before `inner`.
    write_lock: Mutex<()>,
    frozen: AtomicBool,
    jump_events_total: AtomicU64,
}

impl ClockGuard {
    /// Creates an unanchored in-memory guard that anchors lazily on the first `sample(clock)` call.
    /// Used by `S3ServiceState::new()` where callers may swap `state.clock` immediately after construction.
    pub fn lazy() -> Self {
        Self {
            inner: Mutex::new(GuardInner {
                anchored: false,
                state: ClockGuardState::Normal,
                anchor_wall_ns: 0,
                anchor_mono_ns: 0,
                process_start_mono_ns: 0,
                anchor_os_mono_ns: None,
                os_boot_id: None,
                last_trusted_wall_ns: 0,
                reboot_frozen: false,
                checkpoint_path: None,
            }),
            write_lock: Mutex::new(()),
            frozen: AtomicBool::new(false),
            jump_events_total: AtomicU64::new(0),
        }
    }

    /// Opens and evaluates `clock.checkpoint` (when `data_dir` is `Some`) at server boot (#800).
    ///
    /// Boot-time semantics:
    /// - Warm restart on the same OS boot (`os_boot_id` matches and `cur_os_mono >= saved_anchor_os_mono`):
    ///   compares `wall_now - saved_anchor_wall` against `cur_os_mono - saved_anchor_os_mono` via
    ///   `clock_guard_step`. Normal overnight stops on a running host have matching wall and
    ///   monotonic deltas (skew ~ 0, no false positive); a >900s forward clock jump while stopped
    ///   is caught immediately on boot. While `Normal`, the original same-boot anchor pair
    ///   `(saved_anchor_wall, saved_anchor_os_mono)` is preserved across warm restarts so multi-step
    ///   slow-boil jumps (e.g. +600s -> restart -> +600s) cannot reset accumulated skew.
    /// - Cold reboot or platforms without a per-boot `os_boot_id`:
    ///   - If `saved.frozen == false`: starts `Normal` with a fresh anchor (no false positive on
    ///     normal overnight power-off/restart).
    ///   - If `saved.frozen == true`: checks `wall_now - last_persisted_wall_ns` against `0` so an
    ///     attacker cannot bypass an active freeze by rebooting while the clock is still jumped.
    ///     Once the clock is corrected back within 900s, recovers to `Normal`.
    pub fn open(clock: &dyn Clock, data_dir: Option<&Path>) -> Result<Self, String> {
        let wall_now = clock.now_ns();
        let mono_now = clock.monotonic_ns();
        let os_mono_now = clock.os_monotonic_ns();
        let boot_id_now = clock.os_boot_id();
        let checkpoint_path = data_dir.map(|d| d.join(CLOCK_CHECKPOINT_FILE));

        let saved = match checkpoint_path.as_deref() {
            Some(p) => read_checkpoint(p).map_err(|e| format!("clock checkpoint: {}", e))?,
            None => None,
        };

        let mut state = ClockGuardState::Normal;
        let mut anchor_wall_ns = wall_now;
        let mut anchor_mono_ns = mono_now;
        let mut anchor_os_mono_ns = os_mono_now;
        let mut last_trusted_wall_ns = wall_now;
        let mut reboot_frozen = false;
        let mut boot_jump_events = 0u64;

        if let Some(cp) = saved {
            let saved_anchor_wall = cp.anchor_wall_ns.unwrap_or(cp.last_persisted_wall_ns);
            let saved_anchor_os_mono = cp.anchor_os_monotonic_ns.or(cp.os_monotonic_ns);
            let same_boot_mono = match (
                cp.os_boot_id.as_deref(),
                boot_id_now.as_deref(),
                saved_anchor_os_mono,
                os_mono_now,
            ) {
                (Some(saved_id), Some(cur_id), Some(saved_os), Some(cur_os))
                    if saved_id == cur_id && cur_os >= saved_os =>
                {
                    Some((saved_os, cur_os))
                }
                _ => None,
            };

            if let Some((saved_os_mono, cur_os_mono)) = same_boot_mono {
                let wall_delta_ns = wall_now.saturating_sub(saved_anchor_wall);
                let mono_delta_ns = cur_os_mono.saturating_sub(saved_os_mono);
                let prev = if cp.frozen {
                    ClockGuardState::Frozen
                } else {
                    ClockGuardState::Normal
                };
                let next = clock_guard_step(
                    prev,
                    ClockGuardEvent::Sample {
                        wall_delta_ns,
                        mono_delta_ns,
                    },
                );
                state = next;
                if next == ClockGuardState::Frozen {
                    anchor_wall_ns = saved_anchor_wall;
                    anchor_os_mono_ns = Some(saved_os_mono);
                    last_trusted_wall_ns = cp.last_persisted_wall_ns;
                    if prev == ClockGuardState::Normal {
                        boot_jump_events = 1;
                    }
                    let skew_ns = wall_delta_ns.saturating_sub(mono_delta_ns);
                    eprintln!(
                        "{{\"level\":\"WARN\",\"event\":\"clock_jump_freeze_on_boot\",\"skew_secs\":{},\"wall_delta_secs\":{},\"monotonic_delta_secs\":{},\"threshold_secs\":{},\"persisted_frozen\":{},\"message\":\"forward wall-clock jump detected on boot; freezing lifecycle expiration and Object Lock COMPLIANCE release\"}}",
                        skew_ns / 1_000_000_000,
                        wall_delta_ns / 1_000_000_000,
                        mono_delta_ns / 1_000_000_000,
                        CLOCK_JUMP_THRESHOLD_NS / 1_000_000_000,
                        cp.frozen,
                    );
                } else if prev == ClockGuardState::Frozen {
                    // Recovered on same-boot warm restart from Frozen -> Normal: preserve the
                    // original same-boot anchor pair so freeze-bounce cannot ratchet the anchor
                    // forward by +899s per bounce.
                    anchor_wall_ns = saved_anchor_wall;
                    anchor_os_mono_ns = Some(saved_os_mono);
                    last_trusted_wall_ns = wall_now.min(saved_anchor_wall.saturating_add(mono_delta_ns));
                    eprintln!(
                        "{{\"level\":\"INFO\",\"event\":\"clock_jump_recovered_on_boot\",\"wall_delta_secs\":{},\"monotonic_delta_secs\":{},\"message\":\"wall clock returned within 900s of monotonic anchor on boot; resuming normal operation\"}}",
                        wall_delta_ns / 1_000_000_000,
                        mono_delta_ns / 1_000_000_000,
                    );
                } else {
                    // Warm restart while Normal: preserve original same-boot anchor pair so
                    // sub-threshold jumps (+600s -> restart -> +600s) accumulate and cannot bypass,
                    // and cap last_trusted_wall_ns by anchor + elapsed monotonic time so a cold
                    // reboot after slow-boil freeze cannot clear the freeze early.
                    anchor_wall_ns = saved_anchor_wall;
                    anchor_os_mono_ns = Some(saved_os_mono);
                    last_trusted_wall_ns = wall_now.min(saved_anchor_wall.saturating_add(mono_delta_ns));
                }
            } else if cp.frozen {
                let wall_delta_ns = wall_now.saturating_sub(cp.last_persisted_wall_ns);
                let next = clock_guard_step(
                    ClockGuardState::Frozen,
                    ClockGuardEvent::Sample {
                        wall_delta_ns,
                        mono_delta_ns: 0,
                    },
                );
                state = next;
                if next == ClockGuardState::Frozen {
                    anchor_wall_ns = cp.last_persisted_wall_ns;
                    anchor_mono_ns = mono_now;
                    anchor_os_mono_ns = None;
                    last_trusted_wall_ns = cp.last_persisted_wall_ns;
                    reboot_frozen = true;
                    eprintln!(
                        "{{\"level\":\"WARN\",\"event\":\"clock_jump_freeze_persisted\",\"wall_delta_secs\":{},\"threshold_secs\":{},\"message\":\"clock.checkpoint recorded frozen state and wall clock remains skewed; keeping lifecycle expiration and Object Lock COMPLIANCE release frozen\"}}",
                        wall_delta_ns / 1_000_000_000,
                        CLOCK_JUMP_THRESHOLD_NS / 1_000_000_000,
                    );
                } else {
                    // Recovered from persisted freeze after cold reboot: cap fresh anchor by
                    // last_persisted_wall_ns so pulling back inside 900s cannot ratchet anchor forward.
                    anchor_wall_ns = wall_now.min(cp.last_persisted_wall_ns);
                    last_trusted_wall_ns = anchor_wall_ns;
                    eprintln!(
                        "{{\"level\":\"INFO\",\"event\":\"clock_jump_recovered_on_boot\",\"wall_delta_secs\":{},\"message\":\"wall clock returned within 900s of last trusted checkpoint; clearing persisted freeze\"}}",
                        wall_delta_ns / 1_000_000_000,
                    );
                }
            }
        }

        let guard = Self {
            inner: Mutex::new(GuardInner {
                anchored: true,
                state,
                anchor_wall_ns,
                anchor_mono_ns,
                process_start_mono_ns: mono_now,
                anchor_os_mono_ns,
                os_boot_id: boot_id_now,
                last_trusted_wall_ns,
                reboot_frozen,
                checkpoint_path,
            }),
            write_lock: Mutex::new(()),
            frozen: AtomicBool::new(state == ClockGuardState::Frozen),
            jump_events_total: AtomicU64::new(boot_jump_events),
        };
        if let Err(e) = guard.persist_current_checkpoint(clock) {
            return Err(format!("clock checkpoint: {}", e));
        }
        Ok(guard)
    }

    /// Atomically reads `wall_now = clock.now_ns()`, evaluates `fsm::clock_guard_step` against
    /// that exact `wall_now`, updates metrics/logs/checkpoint on transition, and returns
    /// `(wall_now, is_frozen)` so callers never suffer a TOCTOU race between reading the wall
    /// clock and checking the freeze guard (#800).
    pub fn sample(&self, clock: &dyn Clock) -> (u64, bool) {
        let wall_now = clock.now_ns();
        let mono_now = clock.monotonic_ns();
        let os_mono_now = clock.os_monotonic_ns();

        let (next, persist_now) = {
            let mut inner = self.inner.lock();
            if !inner.anchored {
                inner.anchored = true;
                inner.anchor_wall_ns = wall_now;
                inner.anchor_mono_ns = mono_now;
                inner.process_start_mono_ns = mono_now;
                inner.anchor_os_mono_ns = os_mono_now;
                inner.os_boot_id = clock.os_boot_id();
                inner.last_trusted_wall_ns = wall_now;
                return (wall_now, false);
            }

            let wall_delta_ns = wall_now.saturating_sub(inner.anchor_wall_ns);
            let mono_delta_ns = if inner.reboot_frozen {
                0
            } else if let (Some(anchor_os), Some(cur_os)) = (inner.anchor_os_mono_ns, os_mono_now) {
                if cur_os >= anchor_os {
                    cur_os - anchor_os
                } else {
                    mono_now.saturating_sub(inner.anchor_mono_ns)
                }
            } else {
                mono_now.saturating_sub(inner.anchor_mono_ns)
            };

            let prev = inner.state;
            let next = clock_guard_step(
                prev,
                ClockGuardEvent::Sample {
                    wall_delta_ns,
                    mono_delta_ns,
                },
            );
            inner.state = next;

            let mut persist_now = false;
            match (prev, next) {
                (ClockGuardState::Normal, ClockGuardState::Frozen) => {
                    self.frozen.store(true, Ordering::Release);
                    self.jump_events_total.fetch_add(1, Ordering::Relaxed);
                    let skew_ns = wall_delta_ns.saturating_sub(mono_delta_ns);
                    eprintln!(
                        "{{\"level\":\"WARN\",\"event\":\"clock_jump_freeze\",\"skew_secs\":{},\"wall_delta_secs\":{},\"monotonic_delta_secs\":{},\"threshold_secs\":{},\"message\":\"forward wall-clock jump exceeded 900s; freezing lifecycle expiration and Object Lock COMPLIANCE release\"}}",
                        skew_ns / 1_000_000_000,
                        wall_delta_ns / 1_000_000_000,
                        mono_delta_ns / 1_000_000_000,
                        CLOCK_JUMP_THRESHOLD_NS / 1_000_000_000,
                    );
                    persist_now = true;
                }
                (ClockGuardState::Frozen, ClockGuardState::Normal) => {
                    self.frozen.store(false, Ordering::Release);
                    if inner.reboot_frozen {
                        // Recovering from a persisted cold-reboot freeze: cap new boot anchor
                        // by last_trusted_wall_ns so freeze-bounce cannot ratchet anchor forward.
                        inner.reboot_frozen = false;
                        inner.anchor_wall_ns = wall_now.min(inner.last_trusted_wall_ns);
                        inner.anchor_mono_ns = mono_now;
                        inner.anchor_os_mono_ns = os_mono_now;
                        inner.last_trusted_wall_ns = inner.anchor_wall_ns;
                    } else {
                        // Same-boot recovery: preserve original (anchor_wall_ns, anchor_mono_ns)
                        // so bouncing jump -> partial pullback -> jump cannot ratchet anchor forward.
                        let mono_bounded_wall = inner.anchor_wall_ns.saturating_add(mono_delta_ns);
                        inner.last_trusted_wall_ns = wall_now.min(mono_bounded_wall);
                    }
                    eprintln!(
                        "{{\"level\":\"INFO\",\"event\":\"clock_jump_recovered\",\"wall_delta_secs\":{},\"monotonic_delta_secs\":{},\"message\":\"wall clock returned within 900s of monotonic anchor; resuming lifecycle expiration and Object Lock COMPLIANCE release\"}}",
                        wall_delta_ns / 1_000_000_000,
                        mono_delta_ns / 1_000_000_000,
                    );
                    persist_now = true;
                }
                (ClockGuardState::Normal, ClockGuardState::Normal) => {
                    // Cap last_trusted_wall_ns by anchor_wall_ns + mono_delta_ns so a sub-threshold
                    // forward jump (+600s) cannot inflate the persisted baseline and clear a
                    // subsequent freeze across a cold reboot.
                    let mono_bounded_wall = inner.anchor_wall_ns.saturating_add(mono_delta_ns);
                    inner.last_trusted_wall_ns = wall_now.min(mono_bounded_wall);
                }
                (ClockGuardState::Frozen, ClockGuardState::Frozen) => {}
            }
            (next, persist_now)
        };

        if persist_now {
            if let Err(e) = self.persist_current_checkpoint(clock) {
                eprintln!("clock checkpoint write failed: {}", e);
            }
        }
        (wall_now, next == ClockGuardState::Frozen)
    }

    /// Samples `clock` and returns `true` iff the guard is currently `Frozen`.
    pub fn check(&self, clock: &dyn Clock) -> bool {
        self.sample(clock).1
    }

    /// Samples `clock` and atomically persists `<data-dir>/clock.checkpoint`.
    pub fn persist_checkpoint(&self, clock: &dyn Clock) -> io::Result<()> {
        let _ = self.sample(clock);
        self.persist_current_checkpoint(clock)
    }

    /// Serializes snapshot + atomic write under `write_lock` so concurrent callers cannot race
    /// on `clock.checkpoint.tmp` or overwrite a newer `Frozen` state with an older `Normal` snapshot.
    fn persist_current_checkpoint(&self, clock: &dyn Clock) -> io::Result<()> {
        let _write_guard = self.write_lock.lock();
        let cp_write = {
            let inner = self.inner.lock();
            inner
                .checkpoint_path
                .clone()
                .map(|p| (p, Self::build_checkpoint(&inner, clock)))
        };
        if let Some((path, cp)) = cp_write {
            write_checkpoint(&path, &cp)?;
        }
        Ok(())
    }

    fn build_checkpoint(inner: &GuardInner, clock: &dyn Clock) -> ClockCheckpoint {
        let frozen = inner.state == ClockGuardState::Frozen;
        ClockCheckpoint {
            version: CLOCK_CHECKPOINT_VERSION,
            last_persisted_wall_ns: inner.last_trusted_wall_ns,
            monotonic_uptime_delta: clock
                .monotonic_ns()
                .saturating_sub(inner.process_start_mono_ns),
            anchor_wall_ns: Some(inner.anchor_wall_ns),
            anchor_os_monotonic_ns: inner.anchor_os_mono_ns,
            os_boot_id: inner.os_boot_id.clone(),
            os_monotonic_ns: clock.os_monotonic_ns(),
            frozen,
        }
    }

    /// Samples `clock` first and returns a fresh [`ClockCheckpoint`] snapshot for WORM notary
    /// receipt anchoring without modifying any AST-hashed `ClockGuard` method (#900).
    pub fn current_checkpoint_snapshot(&self, clock: &dyn Clock) -> ClockCheckpoint {
        let _ = self.sample(clock);
        let inner = self.inner.lock();
        Self::build_checkpoint(&inner, clock)
    }

    /// Explicitly resets the guard to `Normal` and re-anchors to `clock` (`ClockGuardEvent::Reset`).
    pub fn reset(&self, clock: &dyn Clock) -> io::Result<()> {
        let wall_now = clock.now_ns();
        let mono_now = clock.monotonic_ns();
        let os_mono_now = clock.os_monotonic_ns();
        {
            let mut inner = self.inner.lock();
            inner.state = clock_guard_step(inner.state, ClockGuardEvent::Reset);
            inner.anchored = true;
            inner.anchor_wall_ns = wall_now;
            inner.anchor_mono_ns = mono_now;
            inner.anchor_os_mono_ns = os_mono_now;
            inner.os_boot_id = clock.os_boot_id();
            inner.last_trusted_wall_ns = wall_now;
            inner.reboot_frozen = false;
            self.frozen.store(false, Ordering::Release);
        }
        self.persist_current_checkpoint(clock)
    }

    /// Returns whether the guard is currently `Frozen`.
    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::Acquire)
    }

    /// Total number of `> 900s` forward wall-clock jump freeze transitions detected.
    pub fn jump_events_total(&self) -> u64 {
        self.jump_events_total.load(Ordering::Relaxed)
    }

    /// Renders `awanfs_clock_jump_frozen` and `awanfs_clock_jump_events_total` in Prometheus format.
    pub fn render_metrics(&self, out: &mut String) {
        let frozen_val = u8::from(self.is_frozen());
        let events = self.jump_events_total();
        let _ = writeln!(
            out,
            "# HELP awanfs_clock_jump_frozen Whether lifecycle expiration and Object Lock COMPLIANCE release are frozen due to a > 900s forward wall-clock jump (1 = frozen, 0 = normal).\n\
             # TYPE awanfs_clock_jump_frozen gauge\n\
             awanfs_clock_jump_frozen {frozen_val}\n\
             # HELP awanfs_clock_jump_events_total Total number of > 900s forward wall-clock jump freeze transitions detected.\n\
             # TYPE awanfs_clock_jump_events_total counter\n\
             awanfs_clock_jump_events_total {events}"
        );
    }
}

const WEEKDAYS: [&[u8; 3]; 7] = [b"Sun", b"Mon", b"Tue", b"Wed", b"Thu", b"Fri", b"Sat"];
const MONTHS: [&[u8; 3]; 12] = [
    b"Jan", b"Feb", b"Mar", b"Apr", b"May", b"Jun", b"Jul", b"Aug", b"Sep", b"Oct", b"Nov", b"Dec",
];

#[inline]
fn civil_date_parts(ns: u64) -> (usize, i64, usize, i64, u64) {
    let secs = ns / 1_000_000_000;
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // 1970-01-01 was a Thursday (index 4).
    let wday = ((days + 4).rem_euclid(7)) as usize;

    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    (wday, d, m as usize, y, rem)
}

#[inline]
fn write_2d(buf: &mut [u8], pos: usize, val: u64) {
    buf[pos] = b'0' + (val / 10) as u8;
    buf[pos + 1] = b'0' + (val % 10) as u8;
}

/// Formats `ns` since the Unix epoch into a 29-byte RFC 7231 IMF-fixdate buffer
/// (`"Thu, 01 Jan 1970 00:00:00 GMT"`) without allocating. Returns `None` outside 0..=9999.
pub fn format_http_date_buf(ns: u64) -> Option<[u8; 29]> {
    let (wday, d, m, y, rem) = civil_date_parts(ns);
    if !(0..=9999).contains(&y) {
        return None;
    }
    let y = y as u64;
    let mut buf = *b"Thu, 01 Jan 1970 00:00:00 GMT";
    buf[0..3].copy_from_slice(WEEKDAYS[wday]);
    write_2d(&mut buf, 5, d as u64);
    buf[8..11].copy_from_slice(MONTHS[m - 1]);
    buf[12] = b'0' + (y / 1000) as u8;
    buf[13] = b'0' + ((y / 100) % 10) as u8;
    buf[14] = b'0' + ((y / 10) % 10) as u8;
    buf[15] = b'0' + (y % 10) as u8;
    write_2d(&mut buf, 17, rem / 3600);
    write_2d(&mut buf, 20, (rem / 60) % 60);
    write_2d(&mut buf, 23, rem % 60);
    Some(buf)
}

/// Formats milliseconds since the Unix epoch into a 29-byte RFC 7231 IMF-fixdate buffer.
pub fn format_http_date_ms_buf(ms: u64) -> Option<[u8; 29]> {
    format_http_date_buf(ms.saturating_mul(1_000_000))
}

/// Formats `ns` since the Unix epoch as an RFC 7231 IMF-fixdate HTTP-date
/// (`"Thu, 01 Jan 1970 00:00:00 GMT"`).
pub fn format_http_date(ns: u64) -> String {
    if let Some(buf) = format_http_date_buf(ns) {
        return std::str::from_utf8(&buf).expect("ASCII HTTP date").to_owned();
    }
    let (wday, d, m, y, rem) = civil_date_parts(ns);
    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        std::str::from_utf8(WEEKDAYS[wday]).unwrap(),
        d,
        std::str::from_utf8(MONTHS[m - 1]).unwrap(),
        y,
        rem / 3600,
        (rem / 60) % 60,
        rem % 60
    )
}

/// Formats milliseconds since the Unix epoch as an HTTP-date.
pub fn format_http_date_ms(ms: u64) -> String {
    format_http_date(ms.saturating_mul(1_000_000))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_date_matches_known_instants() {
        assert_eq!(format_http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        // 1994-11-06 08:49:37 GMT = 784111777 s
        assert_eq!(
            format_http_date(784_111_777 * 1_000_000_000),
            "Sun, 06 Nov 1994 08:49:37 GMT"
        );
        // 2000-02-29 00:00:00 GMT = 951782400 s
        assert_eq!(
            format_http_date(951_782_400 * 1_000_000_000),
            "Tue, 29 Feb 2000 00:00:00 GMT"
        );
    }

    fn test_temp_dir(name: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "awanfs_clock_{}_{}_{}",
            name,
            std::process::id(),
            nanos
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn clock_guard_detects_forward_jump_freezes_and_recovers() {
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let clock = ManualClock::new(t0);
        let guard = ClockGuard::open(&clock, None).unwrap();

        assert!(!guard.is_frozen());
        assert_eq!(guard.jump_events_total(), 0);

        // Normal passage of 1 hour (wall + monotonic both advance): stays normal.
        clock.advance(3600 * sec);
        assert!(!guard.check(&clock));
        assert_eq!(guard.jump_events_total(), 0);

        // Exactly 900s wall-only jump: at threshold, not strictly > 900s -> still normal.
        clock.jump_wall(900 * sec);
        assert!(!guard.check(&clock));
        assert_eq!(guard.jump_events_total(), 0);

        // 1 more nanosecond of wall-only jump -> > 900s -> FROZEN!
        clock.jump_wall(1);
        assert!(guard.check(&clock));
        assert!(guard.is_frozen());
        assert_eq!(guard.jump_events_total(), 1);

        // Subsequent ticks while still skewed remain frozen and do not double-count the same event.
        clock.advance(60 * sec);
        assert!(guard.check(&clock));
        assert!(guard.is_frozen());
        assert_eq!(guard.jump_events_total(), 1);

        // Wall clock steps back into alignment with monotonic anchor -> recovers!
        clock.set_wall_only(t0 + 3660 * sec);
        assert!(!guard.check(&clock));
        assert!(!guard.is_frozen());
        assert_eq!(guard.jump_events_total(), 1);

        // Metrics output matches Prometheus format.
        let mut out = String::new();
        guard.render_metrics(&mut out);
        assert!(out.contains("awanfs_clock_jump_frozen 0"));
        assert!(out.contains("awanfs_clock_jump_events_total 1"));
    }

    #[test]
    fn clock_guard_catches_multi_step_slow_boil_jump() {
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let clock = ManualClock::new(t0);
        let guard = ClockGuard::open(&clock, None).unwrap();

        // Two separate +600s wall-only jumps (1200s total) across two ticks must still trigger freeze.
        clock.jump_wall(600 * sec);
        assert!(!guard.check(&clock));
        clock.advance(10 * sec);
        clock.jump_wall(600 * sec);
        assert!(guard.check(&clock));
        assert!(guard.is_frozen());
        assert_eq!(guard.jump_events_total(), 1);
    }

    #[test]
    fn clock_checkpoint_warm_restart_overnight_and_cold_reboot_replay() {
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let dir = test_temp_dir("cp_replay");

        // 1. Initial boot & 120s normal uptime, then persist checkpoint.
        let clock1 = ManualClock::with_os_anchor(t0, 1000 * sec, Some("boot-1".to_string()));
        let guard1 = ClockGuard::open(&clock1, Some(&dir)).unwrap();
        clock1.advance(120 * sec);
        guard1.persist_checkpoint(&clock1).unwrap();

        let cp = read_checkpoint(&dir.join(CLOCK_CHECKPOINT_FILE))
            .unwrap()
            .expect("checkpoint written");
        assert_eq!(cp.last_persisted_wall_ns, t0 + 120 * sec);
        assert_eq!(cp.monotonic_uptime_delta, 120 * sec);
        assert!(!cp.frozen);

        // 2. Normal overnight stop on same boot (8 hours wall + 8 hours OS monotonic): NO false positive.
        let clock_overnight = ManualClock::with_os_anchor(
            t0 + 120 * sec + 8 * 3600 * sec,
            1120 * sec + 8 * 3600 * sec,
            Some("boot-1".to_string()),
        );
        let guard_overnight = ClockGuard::open(&clock_overnight, Some(&dir)).unwrap();
        assert!(!guard_overnight.is_frozen());
        assert_eq!(guard_overnight.jump_events_total(), 0);

        // 3. Warm restart on same boot where wall jumped +20 min while OS monotonic only moved +5s -> FROZEN on boot!
        let clock_jump_boot = ManualClock::with_os_anchor(
            t0 + 120 * sec + 8 * 3600 * sec + 1200 * sec,
            1120 * sec + 8 * 3600 * sec + 5 * sec,
            Some("boot-1".to_string()),
        );
        let guard_jump_boot = ClockGuard::open(&clock_jump_boot, Some(&dir)).unwrap();
        assert!(guard_jump_boot.is_frozen());
        assert_eq!(guard_jump_boot.jump_events_total(), 1);

        // Persisted checkpoint must record frozen=true and preserve last trusted wall time (NOT jumped time).
        let cp_frozen = read_checkpoint(&dir.join(CLOCK_CHECKPOINT_FILE))
            .unwrap()
            .unwrap();
        assert!(cp_frozen.frozen);
        assert_eq!(
            cp_frozen.last_persisted_wall_ns,
            t0 + 120 * sec + 8 * 3600 * sec
        );

        // 4. Cold reboot while still frozen and wall clock still jumped -> stays FROZEN!
        let clock_reboot_still_skewed = ManualClock::with_os_anchor(
            t0 + 120 * sec + 8 * 3600 * sec + 1200 * sec,
            10 * sec,
            Some("boot-2".to_string()),
        );
        let guard_reboot_frozen =
            ClockGuard::open(&clock_reboot_still_skewed, Some(&dir)).unwrap();
        assert!(guard_reboot_frozen.is_frozen());

        // 5. Cold reboot after operator fixes wall clock back within 900s -> recovers to Normal!
        let clock_reboot_fixed = ManualClock::with_os_anchor(
            t0 + 120 * sec + 8 * 3600 * sec + 30 * sec,
            10 * sec,
            Some("boot-3".to_string()),
        );
        let guard_reboot_fixed = ClockGuard::open(&clock_reboot_fixed, Some(&dir)).unwrap();
        assert!(!guard_reboot_fixed.is_frozen());

        // 6. Normal cold reboot overnight (not frozen, different boot_id, +12 hours) -> NO false positive!
        let clock_cold_overnight = ManualClock::with_os_anchor(
            t0 + 120 * sec + 20 * 3600 * sec,
            15 * sec,
            Some("boot-4".to_string()),
        );
        let guard_cold_overnight = ClockGuard::open(&clock_cold_overnight, Some(&dir)).unwrap();
        assert!(!guard_cold_overnight.is_frozen());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_clock_checkpoint_fails_safe() {
        let dir = test_temp_dir("cp_corrupt");
        fs::write(dir.join(CLOCK_CHECKPOINT_FILE), b"{not valid json").unwrap();
        let clock = ManualClock::new(1_750_000_000 * 1_000_000_000);
        let err = ClockGuard::open(&clock, Some(&dir)).err().expect("must fail on corrupt checkpoint");
        assert!(err.contains("corrupt"), "unexpected error: {err}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn warm_restart_after_long_uptime_and_runtime_jump_stays_frozen() {
        // Regression test for BLOCKING #1:
        // U = 24h normal uptime -> runtime +2h wall jump (Frozen) -> warm restart on same
        // os_boot_id while still jumped MUST remain Frozen (matched anchor pair).
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let m0 = 1_000 * sec;
        let dir = test_temp_dir("cp_uptime_jump_warm");

        let clock1 = ManualClock::with_os_anchor(t0, m0, Some("boot-1".to_string()));
        let guard1 = ClockGuard::open(&clock1, Some(&dir)).unwrap();

        // 24h of normal uptime (wall + monotonic advance together) with periodic checks.
        clock1.advance(24 * 3600 * sec);
        assert!(!guard1.check(&clock1));
        guard1.persist_checkpoint(&clock1).unwrap();

        // Runtime +2h wall-only jump -> Frozen!
        clock1.jump_wall(2 * 3600 * sec);
        assert!(guard1.check(&clock1));
        assert!(guard1.is_frozen());

        // Warm restart 5s later on the same boot while wall clock is still +2h ahead.
        let clock2 = ManualClock::with_os_anchor(
            t0 + 26 * 3600 * sec + 5 * sec,
            m0 + 24 * 3600 * sec + 5 * sec,
            Some("boot-1".to_string()),
        );
        let guard2 = ClockGuard::open(&clock2, Some(&dir)).unwrap();
        assert!(
            guard2.is_frozen(),
            "warm restart after 24h uptime + 2h jump must remain Frozen"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn slow_boil_across_warm_restarts_accumulates_and_freezes() {
        // Regression test for BLOCKING #2:
        // +600s wall jump (Normal) -> warm restart on same os_boot_id -> +600s wall jump
        // MUST accumulate to +1200s > 900s and freeze.
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let m0 = 1_000 * sec;
        let dir = test_temp_dir("cp_slow_boil_warm");

        let clock1 = ManualClock::with_os_anchor(t0, m0, Some("boot-1".to_string()));
        let guard1 = ClockGuard::open(&clock1, Some(&dir)).unwrap();

        // Step 1: +600s wall-only jump (<= 900s, still Normal) then persist checkpoint.
        clock1.jump_wall(600 * sec);
        assert!(!guard1.check(&clock1));
        guard1.persist_checkpoint(&clock1).unwrap();

        // Warm restart 10s later on the same boot: still +600s skewed (Normal), anchor preserved.
        let clock2 = ManualClock::with_os_anchor(
            t0 + 610 * sec,
            m0 + 10 * sec,
            Some("boot-1".to_string()),
        );
        let guard2 = ClockGuard::open(&clock2, Some(&dir)).unwrap();
        assert!(!guard2.is_frozen());

        // Step 2: another +600s wall-only jump -> cumulative +1200s > 900s -> FROZEN!
        clock2.jump_wall(600 * sec);
        let (sampled_wall, frozen) = guard2.sample(&clock2);
        assert_eq!(sampled_wall, t0 + 1210 * sec);
        assert!(
            frozen && guard2.is_frozen(),
            "cumulative +1200s across warm restart must freeze"
        );
        assert_eq!(guard2.jump_events_total(), 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_checkpoint_persistence_never_races_or_loses_freeze() {
        // Hardening #1: concurrent threads calling sample/persist_checkpoint never fail on
        // clock.checkpoint.tmp or overwrite a newer Frozen state with an older Normal snapshot.
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let dir = test_temp_dir("cp_concurrent");
        let clock = std::sync::Arc::new(ManualClock::new(t0));
        let guard = std::sync::Arc::new(ClockGuard::open(&*clock, Some(&dir)).unwrap());

        let handles: Vec<_> = (0..4)
            .map(|i| {
                let c = std::sync::Arc::clone(&clock);
                let g = std::sync::Arc::clone(&guard);
                std::thread::spawn(move || {
                    for iter in 0..20 {
                        if i == 0 && iter == 10 {
                            c.jump_wall(1200 * sec);
                        }
                        g.persist_checkpoint(&*c).unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert!(guard.is_frozen());
        let cp = read_checkpoint(&dir.join(CLOCK_CHECKPOINT_FILE))
            .unwrap()
            .expect("checkpoint readable");
        assert!(cp.frozen, "persisted checkpoint must record frozen=true");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn freeze_bounce_cannot_ratchet_anchor_forward() {
        // Discovered by ClockGuard.tla: jumping past threshold (freezing), pulling back inside
        // 900s to recover, and jumping again must NEVER ratchet anchor_wall_ns forward.
        let sec = 1_000_000_000u64;
        let t0 = 1_750_000_000 * sec;
        let dir = test_temp_dir("freeze_bounce");
        let clock = ManualClock::with_os_anchor(t0, 100 * sec, Some("boot-1".to_string()));
        let guard = ClockGuard::open(&clock, Some(&dir)).unwrap();

        // Jump +1200s -> freezes.
        clock.jump_wall(1200 * sec);
        assert!(guard.sample(&clock).1);

        // Pull back to +600s -> recovers to Normal, MUST preserve original anchor t0.
        clock.set_wall_only(t0 + 600 * sec);
        assert!(!guard.sample(&clock).1);

        // Jump again to +1200s (only +600s above pullback, but +1200s above t0!) -> MUST freeze!
        clock.set_wall_only(t0 + 1200 * sec);
        assert!(
            guard.sample(&clock).1,
            "freeze-bounce must not ratchet anchor_wall_ns forward"
        );

        // Cold reboot while frozen after slow-boil/bounce -> MUST stay frozen.
        let cold = ManualClock::with_os_anchor(t0 + 1200 * sec, 0, Some("boot-2".to_string()));
        let guard_cold = ClockGuard::open(&cold, Some(&dir)).unwrap();
        assert!(
            guard_cold.is_frozen(),
            "cold reboot while wall remains +1200s above pre-jump baseline must stay frozen"
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
