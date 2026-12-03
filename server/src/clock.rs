//! One clock for the whole server (#158).
//!
//! Production code reads the wall clock only through [`Clock`]; tests inject
//! [`ManualClock`] so time-dependent behaviour never sleeps.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Source of wall-clock nanoseconds since the Unix epoch.
pub trait Clock: Send + Sync {
    fn now_ns(&self) -> u64;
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
}

/// Deterministic clock controlled by tests.
#[derive(Debug)]
pub struct ManualClock {
    now_ns: AtomicU64,
}

impl ManualClock {
    pub fn new(initial_ns: u64) -> Self {
        Self {
            now_ns: AtomicU64::new(initial_ns),
        }
    }

    pub fn advance(&self, delta_ns: u64) -> u64 {
        self.now_ns.fetch_add(delta_ns, Ordering::SeqCst) + delta_ns
    }

    pub fn set(&self, ns: u64) {
        self.now_ns.store(ns, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_ns(&self) -> u64 {
        self.now_ns.load(Ordering::SeqCst)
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
}
