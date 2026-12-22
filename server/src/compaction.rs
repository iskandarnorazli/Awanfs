//! awan-storage/server/src/compaction.rs
//! Background Copy-on-Compact Volume Garbage Collector (#470)

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use crate::volume::{NeedleLocation, VolumeError, VolumeManager};

#[derive(Debug, Default)]
pub struct CompactionReport {
    pub live_needles_copied: usize,
    /// Subset of `live_needles_copied` relocated via copy-on-write cloning (`FICLONERANGE`).
    pub live_needles_cloned: usize,
    pub dead_needles_reclaimed: usize,
    /// Bytes the compaction paid to its `--compaction-rate` throttle (#28, #361).
    pub bytes_copied: u64,
    pub new_locations: HashMap<String, NeedleLocation>,
    /// The compacted volume's data file was deleted.
    pub volume_removed: bool,
    /// Nothing was done: a write was still landing in the oldest volume (#167). The volume is
    /// sealed, so the next pass finds it quiet once that write ends.
    pub busy: bool,
}

pub fn compact_volume(
    dir: &Path,
    source_volume_id: u32,
    target_volume_id: u32,
    live_keys: &HashSet<String>,
) -> Result<CompactionReport, VolumeError> {
    let source_dat = dir.join(format!("volume_{:04}.dat", source_volume_id));
    let source_idx = dir.join(format!("volume_{:04}.idx", source_volume_id));

    let src_mgr = VolumeManager::open(dir, source_volume_id)?;
    src_mgr.sync_now()?;
    let target_mgr = VolumeManager::open(dir, target_volume_id)?;

    let mut scanned = Vec::new();
    src_mgr.scan_needles(|n| scanned.push(n))?;

    let mut report = CompactionReport::default();
    for n in scanned {
        if live_keys.contains(&n.key) {
            let (new_loc, cloned) = target_mgr.copy_needle_from(&src_mgr, n.offset, &n.header)?;
            report.new_locations.insert(n.key, new_loc);
            report.live_needles_copied += 1;
            if cloned {
                report.live_needles_cloned += 1;
            }
        } else {
            report.dead_needles_reclaimed += 1;
        }
    }

    // The copies must be on disk before the source goes.
    target_mgr.sync_now()?;
    // Drop source handle before unlinking.
    drop(src_mgr);

    // Unlink old volume files
    report.volume_removed = fs::remove_file(&source_dat).is_ok();
    let _ = fs::remove_file(&source_idx);

    Ok(report)
}

/// `--reclaim-within` (#361): a duration with a unit, `s`, `m`, `h` or `d` (`30d`, `12h`).
pub fn parse_reclaim_within(raw: &str) -> Result<std::time::Duration, String> {
    let s = raw.trim();
    let (num, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = num.parse().map_err(|_| format!("--reclaim-within: {:?} is not a number with a unit such as 30d", raw))?;
    let secs = match unit {
        "s" => Some(n),
        "m" => n.checked_mul(60),
        "h" => n.checked_mul(3600),
        "d" => n.checked_mul(86_400),
        _ => return Err(format!("--reclaim-within: {:?} needs a unit: s, m, h or d", raw)),
    }
    .ok_or_else(|| format!("--reclaim-within: {:?} is too large", raw))?;
    if secs == 0 {
        return Err("--reclaim-within must be greater than zero".to_string());
    }
    Ok(std::time::Duration::from_secs(secs))
}

/// How often auto-compaction looks with `--reclaim-within`: a tenth of the bound, between 1 s
/// and the 600 s it uses without it. The bound then holds within one such pass.
pub fn reclaim_pass_period(within: std::time::Duration) -> std::time::Duration {
    (within / 10).clamp(std::time::Duration::from_secs(1), std::time::Duration::from_secs(600))
}

#[cfg(test)]
mod reclaim_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn reclaim_within_takes_a_number_and_a_unit() {
        assert_eq!(parse_reclaim_within("30d").unwrap(), Duration::from_secs(30 * 86_400));
        assert_eq!(parse_reclaim_within("12h").unwrap(), Duration::from_secs(12 * 3600));
        assert_eq!(parse_reclaim_within("15m").unwrap(), Duration::from_secs(900));
        assert_eq!(parse_reclaim_within("90s").unwrap(), Duration::from_secs(90));
        for bad in ["", "30", "d", "0d", "3w", "-1d", "1.5d"] {
            let err = parse_reclaim_within(bad).expect_err(bad);
            assert!(!err.is_empty(), "empty error for {:?}", bad);
        }
    }

    #[test]
    fn the_pass_period_is_a_tenth_of_the_bound_within_limits() {
        assert_eq!(reclaim_pass_period(Duration::from_secs(5)), Duration::from_secs(1));
        assert_eq!(reclaim_pass_period(Duration::from_secs(3600)), Duration::from_secs(360));
        assert_eq!(reclaim_pass_period(Duration::from_secs(30 * 86_400)), Duration::from_secs(600));
    }
}
