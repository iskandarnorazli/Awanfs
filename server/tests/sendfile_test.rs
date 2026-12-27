//! Production tests and negative controls for Linux `sendfile(2)` zero-copy GETs (#767,
//! Owner Decision Option B: https://github.com/iskandarnorazli/Awanfs/issues/767#issuecomment-8115252406).
//!
//! Verifies:
//! 1. Default-on Range GETs > 4 MiB (single-extent and multi-extent multipart) use Linux
//!    `sendfile(2)` zero-copy, while Range GETs <= 4 MiB (including 4 MiB exact and 1 MiB)
//!    and Full GETs > 4 MiB stay off `sendfile(2)` by default (preserving Decision 46
//!    per-read payload CRC32C verification and catching corrupt payloads on Full GETs).
//! 2. Opt-in `--sendfile-min <size>` / `AWAN_SENDFILE_MIN` (> 4 MiB) enables `sendfile(2)`
//!    on unencrypted plain-HTTP/1.1 Full GETs (single-extent and multi-extent multipart),
//!    preserving keep-alive framing, `TCP_CORK` uncorking (no 200ms stall on trailing small
//!    GETs), concurrency, and client mid-stream disconnect recovery.
//! 3. Strict eligibility bypass on all non-eligible paths: `<= 4 MiB`, `HEAD`, SSE-C, SSE-S3,
//!    SSE-KMS, compressed buckets, TLS, HTTP/2 (`h2c`), erasure-coded pool objects,
//!    `--website-listen` ineligible requests (`HEAD`, `ErrorDocument`, `<= 4 MiB`, default
//!    Full GET), `scrub.is_bad` needles, `direct_read_min` override, and corrupt needle headers.
//! 4. Mid-flight volume fd pinning (`Arc<DiskFile>`) across `perform_online_compaction()` with
//!    16 KiB `SO_RCVBUF`: `volume_0001.dat` is unlinked while `sendfile_hits() == 0`, and the
//!    in-flight transfer drains byte-exact to completion.
//! 5. CLI/env fail-closed validation (`<= 4 MiB`, `0`, invalid, empty, missing value exit `2`
//!    in both `awanfs check-config` and live `awanfs`), `--help` coverage, and live binary E2E.

use reqwest::{Certificate, StatusCode};
use s3_server::reactor::{
    start_s3_reactor, start_s3_reactor_with_config, ListenerRole, ReactorConfig, ServerHandle,
};
use s3_server::sse::{
    SseKmsStore, SseMasterKey, HDR_SSE, HDR_SSE_C_ALGO, HDR_SSE_C_KEY, HDR_SSE_C_KEY_MD5,
    HDR_SSE_KMS_KEY_ID,
};
use s3_server::{split_offset, S3ServiceState};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};

const MIB: usize = 1024 * 1024;
static SEQ: AtomicU32 = AtomicU32::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let seq = SEQ.fetch_add(1, Ordering::SeqCst);
    let dir = std::env::temp_dir().join(format!(
        "awanfs_sendfile_{}_{}_{}_{}",
        name,
        std::process::id(),
        seq,
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Non-repeating xorshift64 payload so any offset/framing mistake fails byte comparison.
fn noise(len: usize, seed: u64) -> Vec<u8> {
    let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 24) as u8
        })
        .collect()
}

fn tls_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/tls")
        .join(name)
}

fn base64_std(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

async fn start_default(name: &str) -> (PathBuf, Arc<S3ServiceState>, String, ServerHandle) {
    let dir = temp_dir(name);
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    // Ensure default state leaves Full GET sendfile disabled.
    state.sendfile_min.store(u64::MAX, Ordering::SeqCst);
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let url = format!("http://{}", handle.local_addr);
    assert_eq!(
        reqwest::Client::new()
            .put(format!("{}/sf-bkt", url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    (dir, state, url, handle)
}

async fn start_with_sendfile_min(
    name: &str,
    min_bytes: u64,
) -> (PathBuf, Arc<S3ServiceState>, String, ServerHandle) {
    let (dir, state, url, handle) = start_default(name).await;
    state.sendfile_min.store(min_bytes, Ordering::SeqCst);
    (dir, state, url, handle)
}

async fn upload_multipart(
    c: &reqwest::Client,
    url: &str,
    bucket: &str,
    key: &str,
    parts: &[Vec<u8>],
) {
    let init = c
        .post(format!("{}/{}/{}?uploads", url, bucket, key))
        .send()
        .await
        .unwrap();
    assert_eq!(init.status(), StatusCode::OK);
    let init_xml = init.text().await.unwrap();
    let upload_id = init_xml
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();

    let mut xml = String::from("<CompleteMultipartUpload>");
    for (idx, body) in parts.iter().enumerate() {
        let pn = idx + 1;
        let r = c
            .put(format!(
                "{}/{}/{}?partNumber={}&uploadId={}",
                url, bucket, key, pn, upload_id
            ))
            .body(body.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "part {}", pn);
        let etag = r.headers()["etag"].to_str().unwrap().to_string();
        xml.push_str(&format!(
            "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
            pn, etag
        ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    let done = c
        .post(format!("{}/{}/{}?uploadId={}", url, bucket, key, upload_id))
        .body(xml)
        .send()
        .await
        .unwrap();
    assert_eq!(done.status(), StatusCode::OK);
}

/// Reads one HTTP/1.1 response (status line, headers, and exact Content-Length body) from a raw
/// TCP stream, preserving any pipelined tail bytes in `buf`.
async fn read_http1_response(
    stream: &mut TcpStream,
    buf: &mut Vec<u8>,
) -> (u16, Vec<(String, String)>, Vec<u8>) {
    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let mut tmp = [0u8; 4096];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "unexpected EOF while reading HTTP/1.1 headers");
        buf.extend_from_slice(&tmp[..n]);
    };
    let head_bytes = buf.drain(..header_end).collect::<Vec<u8>>();
    let head_str = std::str::from_utf8(&head_bytes).unwrap();
    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = Vec::new();
    let mut content_len: Option<usize> = None;
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (k, v) = line.split_once(':').unwrap();
        let kl = k.trim().to_ascii_lowercase();
        let vt = v.trim().to_string();
        if kl == "content-length" {
            content_len = Some(vt.parse().unwrap());
        }
        headers.push((kl, vt));
    }
    let need = content_len.expect("Content-Length header present");
    let mut body = Vec::with_capacity(need);
    let take_from_buf = buf.len().min(need);
    body.extend_from_slice(&buf[..take_from_buf]);
    buf.drain(..take_from_buf);
    while body.len() < need {
        let mut tmp = vec![0u8; (need - body.len()).min(256 * 1024)];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(
            n > 0,
            "unexpected EOF in HTTP/1.1 body: got {} of {} bytes",
            body.len(),
            need
        );
        body.extend_from_slice(&tmp[..n]);
    }
    (status, headers, body)
}

fn awanfs_cmd(args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    c.args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("AWANFS_")
            || k.starts_with("S3_")
            || k.starts_with("AWAN_")
            || k == "OTEL_EXPORTER_OTLP_ENDPOINT"
        {
            c.env_remove(k);
        }
    }
    c.env("AWANFS_LOG", "off");
    for (k, v) in env {
        c.env(k, v);
    }
    c
}

fn run_to_exit(mut cmd: Command) -> (Option<i32>, String, String) {
    let dir = temp_dir("proc");
    let out_path = dir.join("stdout.log");
    let err_path = dir.join("stderr.log");
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&out_path).unwrap())
        .stderr(std::fs::File::create(&err_path).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let code = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s.code();
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let out = std::fs::read_to_string(&out_path).unwrap_or_default();
    let err = std::fs::read_to_string(&err_path).unwrap_or_default();
    let _ = std::fs::remove_dir_all(&dir);
    (code, out, err)
}

fn metric_value(metrics: &str, name: &str) -> Option<u64> {
    metrics.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        let k = parts.next()?;
        let v = parts.next()?;
        if k == name {
            v.parse::<u64>().ok()
        } else {
            None
        }
    })
}

/// Option B default behavior:
/// - Range GET > 4 MiB (single-extent and multi-extent multipart) uses `sendfile(2)` by default.
/// - Range GET <= 4 MiB (exact 4 MiB and 1 MiB) bypasses `sendfile(2)`.
/// - Full GET > 4 MiB stays OFF `sendfile(2)` by default so Decision 46 read-CRC catches corruption!
#[tokio::test]
async fn range_get_over_4mib_uses_sendfile_by_default_and_full_get_preserves_decision_46_crc() {
    let (dir, state, url, _h) = start_default("default_opt_b").await;
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    // Single-extent 6 MiB + 321 B object
    let single = noise(6 * MIB + 321, 101);
    let single_url = format!("{}/sf-bkt/single6m", url);
    let put_res = c
        .put(&single_url)
        .header("content-type", "application/octet-stream")
        .body(single.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_res.status(), StatusCode::OK);
    let single_etag = put_res.headers()["etag"].to_str().unwrap().to_string();

    // Multi-extent multipart 11 MiB object (5 MiB + 5 MiB + 1 MiB)
    let p1 = noise(5 * MIB, 102);
    let p2 = noise(5 * MIB, 103);
    let p3 = noise(MIB, 104);
    let mut mp_full = Vec::with_capacity(11 * MIB);
    mp_full.extend_from_slice(&p1);
    mp_full.extend_from_slice(&p2);
    mp_full.extend_from_slice(&p3);
    upload_multipart(&c, &url, "sf-bkt", "mp11m", &[p1, p2, p3]).await;
    let mp_url = format!("{}/sf-bkt/mp11m", url);

    // 1. Default-on Range GET > 4 MiB on single-extent (exact 4 MiB + 1 byte boundary!).
    let r_start = 12_345usize;
    let r_len = 4 * MIB + 1;
    let r_end = r_start + r_len - 1;
    let h0 = state.work.sendfile_hits();
    let b0 = state.work.sendfile_bytes();
    let v0 = state.work.payload_verified();
    let res = c
        .get(&single_url)
        .header("range", format!("bytes={}-{}", r_start, r_end))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        res.headers()["content-range"].to_str().unwrap(),
        format!("bytes {}-{}/{}", r_start, r_end, single.len())
    );
    let got = res.bytes().await.unwrap();
    assert_eq!(got.len(), r_len);
    assert!(got[..] == single[r_start..=r_end]);
    assert_eq!(state.work.payload_verified(), v0, "Range > 4 MiB must not verify payload CRC");
    #[cfg(target_os = "linux")]
    {
        assert_eq!(state.work.sendfile_hits() - h0, 1, "Range > 4 MiB must use sendfile by default");
        assert_eq!(state.work.sendfile_bytes() - b0, r_len as u64);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (h0, b0);
        assert_eq!(state.work.sendfile_hits(), 0);
    }

    // 2. Default-on Range GET > 4 MiB across multipart part boundary (6 MiB spanning parts 1 & 2).
    let mr_start = 2 * MIB + 513;
    let mr_len = 6 * MIB + 77;
    let mr_end = mr_start + mr_len - 1;
    let h0 = state.work.sendfile_hits();
    let b0 = state.work.sendfile_bytes();
    let res = c
        .get(&mp_url)
        .header("range", format!("bytes={}-{}", mr_start, mr_end))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
    let got = res.bytes().await.unwrap();
    assert_eq!(got.len(), mr_len);
    assert!(got[..] == mp_full[mr_start..=mr_end]);
    #[cfg(target_os = "linux")]
    {
        assert_eq!(
            state.work.sendfile_hits() - h0,
            1,
            "multipart Range > 4 MiB must use sendfile by default"
        );
        assert_eq!(state.work.sendfile_bytes() - b0, mr_len as u64);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (h0, b0);

    // 3. Range GET <= 4 MiB (exact 4 MiB boundary AND 1 MiB) MUST bypass sendfile.
    for (label, a, b) in [
        ("exact-4mib-range", 0usize, 4 * MIB - 1),
        ("1mib-range", 1024usize, 1024 + MIB - 1),
    ] {
        let h0 = state.work.sendfile_hits();
        let res = c
            .get(&single_url)
            .header("range", format!("bytes={}-{}", a, b))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT, "{}", label);
        let got = res.bytes().await.unwrap();
        assert!(got[..] == single[a..=b], "{}", label);
        assert_eq!(
            state.work.sendfile_hits(),
            h0,
            "{} (<= 4 MiB) must bypass sendfile",
            label
        );
    }

    // 4. If-Range matching strong ETag on > 4 MiB Range uses sendfile; mismatching If-Range
    //    falls back to Full GET (200 OK) which MUST NOT use sendfile by default.
    let h0 = state.work.sendfile_hits();
    let res_ir_ok = c
        .get(&single_url)
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .header("if-range", &single_etag)
        .send()
        .await
        .unwrap();
    assert_eq!(res_ir_ok.status(), StatusCode::PARTIAL_CONTENT);
    assert!(res_ir_ok.bytes().await.unwrap()[..] == single[..5 * MIB]);
    #[cfg(target_os = "linux")]
    assert_eq!(state.work.sendfile_hits() - h0, 1);
    #[cfg(not(target_os = "linux"))]
    let _ = h0;

    let h0 = state.work.sendfile_hits();
    let v0 = state.work.payload_verified();
    let res_ir_miss = c
        .get(&single_url)
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .header("if-range", "\"wrong-etag\"")
        .send()
        .await
        .unwrap();
    assert_eq!(res_ir_miss.status(), StatusCode::OK);
    assert!(res_ir_miss.bytes().await.unwrap()[..] == single[..]);
    assert_eq!(
        state.work.sendfile_hits(),
        h0,
        "If-Range mismatch becomes Full GET and must not use sendfile by default"
    );
    assert_eq!(state.work.payload_verified() - v0, single.len() as u64);

    // 5. Default-OFF Full GET > 4 MiB (single-extent AND multipart): hits == 0, full CRC verified.
    let h0 = state.work.sendfile_hits();
    let v0 = state.work.payload_verified();
    let got_single = c.get(&single_url).send().await.unwrap().bytes().await.unwrap();
    assert!(got_single[..] == single[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "Full GET must NOT use sendfile by default");
    assert_eq!(
        state.work.payload_verified() - v0,
        single.len() as u64,
        "Full GET must verify every payload byte by default (Decision 46)"
    );

    let h0 = state.work.sendfile_hits();
    let d0 = state.work.snapshot().disk_reads;
    let got_mp = c.get(&mp_url).send().await.unwrap().bytes().await.unwrap();
    assert!(got_mp[..] == mp_full[..]);
    assert_eq!(
        state.work.sendfile_hits(),
        h0,
        "Multipart Full GET must NOT use sendfile by default"
    );
    assert!(
        state.work.snapshot().disk_reads > d0,
        "Multipart Full GET must stream via PreadBody positioned reads when sendfile is off"
    );

    // 6. Prometheus metrics match work counters.
    let metrics = c
        .get(format!("{}/_awanfs/metrics", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(
        metric_value(&metrics, "awanfs_sendfile_hits_total"),
        Some(state.work.sendfile_hits()),
        "metrics:\n{}",
        metrics
    );
    assert_eq!(
        metric_value(&metrics, "awanfs_sendfile_bytes_total"),
        Some(state.work.sendfile_bytes()),
        "metrics:\n{}",
        metrics
    );

    // 7. Strict Decision 46 negative control: flip 1 payload byte in volume_0001.dat on single6m.
    //    Default Full GET MUST detect corruption, abort/truncate the response, and count the failure!
    let b_id = state.engine.read().lookup_bucket("sf-bkt").unwrap();
    let meta = state.engine.read().get_object(b_id, b"single6m").unwrap();
    let (_, local) = split_offset(meta.vol_offset);
    let flip_pos = local + 64 + "single6m".len() as u64 + (3 * MIB + 17) as u64;
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("volume_0001.dat"))
        .unwrap();
    f.seek(SeekFrom::Start(flip_pos)).unwrap();
    let mut orig = [0u8; 1];
    std::io::Read::read_exact(&mut f, &mut orig).unwrap();
    f.seek(SeekFrom::Start(flip_pos)).unwrap();
    f.write_all(&[orig[0] ^ 0xFF]).unwrap();
    f.sync_all().unwrap();

    let h0 = state.work.sendfile_hits();
    let f0 = state.read_checksum_failures.load(Ordering::SeqCst);
    let corrupt_resp = c.get(&single_url).send().await.unwrap();
    assert_eq!(corrupt_resp.status(), StatusCode::OK);
    match corrupt_resp.bytes().await {
        Err(err) => {
            assert!(
                err.is_body() || err.is_decode() || err.is_request(),
                "expected body/stream abort error on corrupt payload, got {:?}",
                err
            );
        }
        Ok(b) => panic!(
            "corrupt payload on default Full GET was delivered complete ({} bytes, equal={})",
            b.len(),
            b[..] == single[..]
        ),
    }
    assert_eq!(state.work.sendfile_hits(), h0, "corrupt default Full GET must never hit sendfile");
    assert_eq!(
        state.read_checksum_failures.load(Ordering::SeqCst) - f0,
        1,
        "Decision 46 read checksum failure must be counted"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Opt-in `--sendfile-min 5MiB` enables Full GET `sendfile(2)` for single-extent and
/// multi-extent multipart objects, cleanly uncorks `TCP_CORK` on keep-alive connections
/// (zero 200ms Nagle/cork delay on trailing small GETs), handles concurrent 16 MiB GETs,
/// and survives mid-stream client aborts.
#[tokio::test]
async fn opt_in_sendfile_min_enables_full_get_single_and_multipart_with_keep_alive_and_cork() {
    let (dir, state, url, handle) = start_with_sendfile_min("opt_in_full", 5 * MIB as u64).await;
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    let tiny = noise(17, 200);
    let four_mib = noise(4 * MIB, 201);
    let five_mib = noise(5 * MIB, 202);
    let sixteen_mib = noise(16 * MIB + 519, 203);
    let mp_p1 = noise(5 * MIB, 204);
    let mp_p2 = noise(5 * MIB, 205);
    let mp_p3 = noise(2 * MIB + 777, 206);
    let mut mp_full = Vec::with_capacity(12 * MIB + 777);
    mp_full.extend_from_slice(&mp_p1);
    mp_full.extend_from_slice(&mp_p2);
    mp_full.extend_from_slice(&mp_p3);

    for (k, body) in [
        ("tiny", &tiny),
        ("four", &four_mib),
        ("five", &five_mib),
        ("big16", &sixteen_mib),
    ] {
        assert_eq!(
            c.put(format!("{}/sf-bkt/{}", url, k))
                .body(body.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }
    upload_multipart(&c, &url, "sf-bkt", "mp12", &[mp_p1, mp_p2, mp_p3]).await;

    // 1. Interleaved keep-alive requests on a single raw TCP connection.
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let _ = stream.set_nodelay(true);
    let mut rbuf = Vec::new();
    let host = handle.local_addr.to_string();

    let h0 = state.work.sendfile_hits();
    let b0 = state.work.sendfile_bytes();

    // 4 MiB (below 5 MiB min -> normal path)
    stream
        .write_all(format!("GET /sf-bkt/four HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host).as_bytes())
        .await
        .unwrap();
    let (st, _, b) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st, 200);
    assert!(b == four_mib);
    assert_eq!(state.work.sendfile_hits(), h0, "4 MiB must not use sendfile with min=5MiB");

    // 5 MiB (at min -> sendfile)
    stream
        .write_all(format!("GET /sf-bkt/five HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host).as_bytes())
        .await
        .unwrap();
    let (st, _, b) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st, 200);
    assert!(b == five_mib);

    // Immediate trailing tiny GET on the same keep-alive socket: verifies TCP_CORK was uncorked
    // immediately at end of sendfile (a forgotten uncork causes a 200ms kernel cork timeout).
    let t_tiny = Instant::now();
    stream
        .write_all(format!("GET /sf-bkt/tiny HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host).as_bytes())
        .await
        .unwrap();
    let (st, _, b) = read_http1_response(&mut stream, &mut rbuf).await;
    let tiny_elapsed = t_tiny.elapsed();
    assert_eq!(st, 200);
    assert!(b == tiny);
    assert!(
        tiny_elapsed < Duration::from_millis(150),
        "trailing small GET after sendfile stalled {:?} (possible un-cleared TCP_CORK)",
        tiny_elapsed
    );

    // 16 MiB + 519 B single-extent sendfile
    stream
        .write_all(format!("GET /sf-bkt/big16 HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host).as_bytes())
        .await
        .unwrap();
    let (st, _, b) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st, 200);
    assert!(b == sixteen_mib);

    // 12 MiB + 777 B multi-extent multipart sendfile
    stream
        .write_all(format!("GET /sf-bkt/mp12 HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host).as_bytes())
        .await
        .unwrap();
    let (st, _, b) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st, 200);
    assert!(b == mp_full);

    // Trailing tiny GET after multi-extent sendfile
    let t_tiny2 = Instant::now();
    stream
        .write_all(format!("GET /sf-bkt/tiny HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", host).as_bytes())
        .await
        .unwrap();
    let (st, _, b) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st, 200);
    assert!(b == tiny);
    assert!(
        t_tiny2.elapsed() < Duration::from_millis(150),
        "trailing small GET after multipart sendfile stalled {:?}",
        t_tiny2.elapsed()
    );

    #[cfg(target_os = "linux")]
    {
        assert_eq!(state.work.sendfile_hits() - h0, 3);
        assert_eq!(
            state.work.sendfile_bytes() - b0,
            (five_mib.len() + sixteen_mib.len() + mp_full.len()) as u64
        );
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (h0, b0);

    // 2. 8 concurrent clients x 2 keep-alive 16 MiB GETs.
    let h_conc = state.work.sendfile_hits();
    let big16_arc = Arc::new(sixteen_mib);
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let client = c.clone();
        let target = format!("{}/sf-bkt/big16", url);
        let expected = Arc::clone(&big16_arc);
        tasks.push(tokio::spawn(async move {
            for _ in 0..2 {
                let res = client.get(&target).send().await.unwrap();
                assert_eq!(res.status(), StatusCode::OK);
                let got = res.bytes().await.unwrap();
                assert_eq!(got.len(), expected.len());
                assert!(got[..] == expected[..]);
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    #[cfg(target_os = "linux")]
    assert_eq!(state.work.sendfile_hits() - h_conc, 16);
    #[cfg(not(target_os = "linux"))]
    let _ = h_conc;

    // 3. Client mid-stream disconnect does not stall server or leak connection state.
    {
        let mut s = TcpStream::connect(handle.local_addr).await.unwrap();
        let req = format!(
            "GET /sf-bkt/big16 HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            handle.local_addr
        );
        s.write_all(req.as_bytes()).await.unwrap();
        let mut head = [0u8; 512];
        let n = s.read(&mut head).await.unwrap();
        assert!(n > 0);
    }
    let got_after = c
        .get(format!("{}/sf-bkt/big16", url))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(got_after[..] == big16_arc[..]);

    let _ = std::fs::remove_dir_all(&dir);
}

/// Every non-eligible path must strictly bypass `sendfile(2)` (hits == 0 delta):
/// - <= 4 MiB (1 MiB, 4 MiB exact)
/// - HEAD
/// - SSE-C, SSE-S3, SSE-KMS (Full and Range > 4 MiB)
/// - Compressed bucket (Full and Range > 4 MiB)
/// - TLS (Full and Range > 4 MiB)
/// - HTTP/2 h2c (Full and Range > 4 MiB)
/// - Erasure-coded pool object (Full and Range > 4 MiB)
/// - --website-listen ineligible paths (HEAD, ErrorDocument, <= 4 MiB, default Full GET)
/// - scrub.is_bad marker
/// - direct_read_min override
/// - Corrupt needle header (500 before sending headers)
/// - Versioned bucket semantics (Range > 4 MiB default ON, Full GET default OFF, Full GET opt-in ON)
#[tokio::test]
async fn non_eligible_paths_strictly_bypass_sendfile() {
    let dir = temp_dir("eligibility");
    let cfg_path = dir.join("buckets.toml");
    std::fs::write(&cfg_path, "[[buckets]]\nname = \"comp-bkt\"\ncompression = \"zstd\"\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let mut st = S3ServiceState::with_data_dir(&dir);
    st.sse_master_key = Some(Arc::new(SseMasterKey::from_raw([0x33u8; 32])));
    let mut kms_map = BTreeMap::new();
    kms_map.insert("test-kms-key".to_string(), SseMasterKey::from_raw([0x44u8; 32]));
    st.sse_kms_store = Some(Arc::new(SseKmsStore::from_map(kms_map)));
    st.sendfile_min.store(5 * MIB as u64, Ordering::SeqCst);
    let state = Arc::new(st);
    *state.iam.write() = Some(s3_server::iam::ReloadingIam::open(&cfg_path).unwrap());

    let handle = start_s3_reactor_with_config(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&state),
        ReactorConfig {
            allow_ssec_over_http: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let url = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    for b in ["plain-bkt", "comp-bkt", "ver-bkt", "web-bkt"] {
        assert_eq!(c.put(format!("{}/{}", url, b)).send().await.unwrap().status(), StatusCode::OK);
    }

    // 1. <= 4 MiB objects (1 MiB and exact 4 MiB)
    for (k, sz, seed) in [("one", MIB, 301u64), ("four", 4 * MIB, 302u64)] {
        let data = noise(sz, seed);
        assert_eq!(
            c.put(format!("{}/plain-bkt/{}", url, k)).body(data.clone()).send().await.unwrap().status(),
            StatusCode::OK
        );
        state.payload_cache.clear();
        let h0 = state.work.sendfile_hits();
        let got = c.get(format!("{}/plain-bkt/{}", url, k)).send().await.unwrap().bytes().await.unwrap();
        assert!(got[..] == data[..]);
        assert_eq!(state.work.sendfile_hits(), h0, "{} (<= 4 MiB) must not use sendfile", k);
    }

    // 2. HEAD on 6 MiB object
    let six = noise(6 * MIB + 111, 303);
    assert_eq!(
        c.put(format!("{}/plain-bkt/six", url)).body(six.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    let head = c.head(format!("{}/plain-bkt/six", url)).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()["content-length"], six.len().to_string());
    assert!(head.bytes().await.unwrap().is_empty());
    assert_eq!(state.work.sendfile_hits(), h0, "HEAD must not use sendfile");

    // 3. SSE-C encrypted 6 MiB object (Full + Range > 4 MiB)
    let raw_key = b"0123456789abcdef0123456789abcdef";
    let key_b64 = base64_std(raw_key);
    let key_md5 = {
        use md5::{Digest, Md5};
        base64_std(&Md5::digest(raw_key))
    };
    assert_eq!(
        c.put(format!("{}/plain-bkt/ssec", url))
            .header(HDR_SSE_C_ALGO, "AES256")
            .header(HDR_SSE_C_KEY, &key_b64)
            .header(HDR_SSE_C_KEY_MD5, &key_md5)
            .body(six.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    let got_ssec = c
        .get(format!("{}/plain-bkt/ssec", url))
        .header(HDR_SSE_C_ALGO, "AES256")
        .header(HDR_SSE_C_KEY, &key_b64)
        .header(HDR_SSE_C_KEY_MD5, &key_md5)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(got_ssec[..] == six[..]);
    let got_ssec_r = c
        .get(format!("{}/plain-bkt/ssec", url))
        .header(HDR_SSE_C_ALGO, "AES256")
        .header(HDR_SSE_C_KEY, &key_b64)
        .header(HDR_SSE_C_KEY_MD5, &key_md5)
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(got_ssec_r.status(), StatusCode::PARTIAL_CONTENT);
    assert!(got_ssec_r.bytes().await.unwrap()[..] == six[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "SSE-C Full and Range > 4 MiB must bypass sendfile");

    // 4. SSE-S3 encrypted 6 MiB object (Full + Range > 4 MiB)
    assert_eq!(
        c.put(format!("{}/plain-bkt/sses3", url))
            .header(HDR_SSE, "AES256")
            .body(six.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    assert!(c.get(format!("{}/plain-bkt/sses3", url)).send().await.unwrap().bytes().await.unwrap()[..] == six[..]);
    let r_s3 = c
        .get(format!("{}/plain-bkt/sses3", url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_s3.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_s3.bytes().await.unwrap()[..] == six[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "SSE-S3 Full and Range > 4 MiB must bypass sendfile");

    // 5. SSE-KMS encrypted 6 MiB object (Full + Range > 4 MiB)
    assert_eq!(
        c.put(format!("{}/plain-bkt/ssekms", url))
            .header(HDR_SSE, "aws:kms")
            .header(HDR_SSE_KMS_KEY_ID, "test-kms-key")
            .body(six.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    assert!(c.get(format!("{}/plain-bkt/ssekms", url)).send().await.unwrap().bytes().await.unwrap()[..] == six[..]);
    let r_kms = c
        .get(format!("{}/plain-bkt/ssekms", url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_kms.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_kms.bytes().await.unwrap()[..] == six[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "SSE-KMS Full and Range > 4 MiB must bypass sendfile");

    // 6. Compressed bucket 6 MiB object (Full + Range > 4 MiB).
    // Streamed PutObject (> 4 MiB) does not zstd-compress on ingest, while CopyObject into a
    // compressed bucket (`stream_copy_compressed_object`) stores a true > 4 MiB FLAG_COMPRESSED
    // AWZ1 object; assert FLAG_COMPRESSED is actually set so this check is a real control.
    let compressible = vec![b'Z'; 6 * MIB];
    assert_eq!(
        c.put(format!("{}/plain-bkt/comp-src", url))
            .body(compressible.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/comp-bkt/z6m", url))
            .header("x-amz-copy-source", "/plain-bkt/comp-src")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    {
        let eng = state.engine.read();
        let cb_id = eng.lookup_bucket("comp-bkt").unwrap();
        let meta_z = eng.get_object(cb_id, b"z6m").unwrap();
        assert_ne!(
            s3_server::unpack_flags(meta_z.bucket_flags) & s3_server::FLAG_COMPRESSED,
            0,
            "comp-bkt/z6m must actually carry FLAG_COMPRESSED"
        );
    }
    let h0 = state.work.sendfile_hits();
    assert!(c.get(format!("{}/comp-bkt/z6m", url)).send().await.unwrap().bytes().await.unwrap()[..] == compressible[..]);
    let r_z = c
        .get(format!("{}/comp-bkt/z6m", url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_z.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_z.bytes().await.unwrap()[..] == compressible[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "Compressed 6 MiB object must bypass sendfile");

    // 7. TLS listener (Full + Range > 4 MiB)
    let cert_path = tls_fixture("cert.pem");
    let key_path = dir.join("tls_key.pem");
    std::fs::copy(tls_fixture("key.pem"), &key_path).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let tls_cfg = s3_server::tls::server_config(
        s3_server::tls::ReloadingCert::open(&cert_path, &key_path).unwrap(),
    );
    let tls_handle = start_s3_reactor_with_config(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&state),
        ReactorConfig {
            tls: Some(tls_cfg),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let pem = std::fs::read(&cert_path).unwrap();
    let tls_c = reqwest::Client::builder()
        .http1_only()
        .add_root_certificate(Certificate::from_pem(&pem).unwrap())
        .build()
        .unwrap();
    let h0 = state.work.sendfile_hits();
    assert!(
        tls_c
            .get(format!("https://localhost:{}/plain-bkt/six", tls_handle.local_addr.port()))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()[..]
            == six[..]
    );
    let r_tls = tls_c
        .get(format!("https://localhost:{}/plain-bkt/six", tls_handle.local_addr.port()))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_tls.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_tls.bytes().await.unwrap()[..] == six[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "TLS must bypass sendfile");

    // 8. HTTP/2 (h2c prior knowledge) over plain HTTP (Full + Range > 4 MiB)
    let h2_c = reqwest::Client::builder().http2_prior_knowledge().build().unwrap();
    let h0 = state.work.sendfile_hits();
    let r_h2 = h2_c.get(format!("{}/plain-bkt/six", url)).send().await.unwrap();
    assert_eq!(r_h2.version(), reqwest::Version::HTTP_2);
    assert!(r_h2.bytes().await.unwrap()[..] == six[..]);
    let r_h2_rng = h2_c
        .get(format!("{}/plain-bkt/six", url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_h2_rng.version(), reqwest::Version::HTTP_2);
    assert_eq!(r_h2_rng.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_h2_rng.bytes().await.unwrap()[..] == six[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "HTTP/2 must bypass sendfile");

    // 9. Erasure-coded / striped pool object (6 drives, Full + Range > 4 MiB)
    let pool_root = temp_dir("ec_pool");
    let pool_dirs: Vec<PathBuf> = (0..6)
        .map(|i| {
            let d = pool_root.join(format!("d{}", i));
            std::fs::create_dir_all(&d).unwrap();
            d
        })
        .collect();
    let pool_state = Arc::new(S3ServiceState::try_with_pool_dirs(&pool_dirs).unwrap());
    pool_state.sendfile_min.store(5 * MIB as u64, Ordering::SeqCst);
    let pool_h = start_s3_reactor("127.0.0.1:0".parse().unwrap(), Arc::clone(&pool_state))
        .await
        .unwrap();
    let pool_url = format!("http://{}", pool_h.local_addr);
    assert_eq!(c.put(format!("{}/ec-bkt", pool_url)).send().await.unwrap().status(), StatusCode::OK);
    assert_eq!(
        c.put(format!("{}/ec-bkt/big", pool_url)).body(six.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    let h0 = pool_state.work.sendfile_hits();
    assert!(c.get(format!("{}/ec-bkt/big", pool_url)).send().await.unwrap().bytes().await.unwrap()[..] == six[..]);
    let r_ec = c
        .get(format!("{}/ec-bkt/big", pool_url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ec.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_ec.bytes().await.unwrap()[..] == six[..5 * MIB]);
    assert_eq!(
        pool_state.work.sendfile_hits(),
        h0,
        "EC/striped pool objects must strictly bypass sendfile"
    );
    pool_h.shutdown();
    let _ = std::fs::remove_dir_all(&pool_root);

    // 10. --website-listen (WebsiteOnly listener): ineligible requests bypass sendfile.
    //     Configure public-read policy + website config on web-bkt.
    assert_eq!(
        c.delete(format!("{}/web-bkt?publicAccessBlock", url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let public_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::web-bkt/*"}]}"#;
    assert_eq!(
        c.put(format!("{}/web-bkt?policy", url))
            .body(public_policy)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let web_cfg = r#"<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><ErrorDocument><Key>err.html</Key></ErrorDocument></WebsiteConfiguration>"#;
    assert_eq!(
        c.put(format!("{}/web-bkt?website", url))
            .body(web_cfg)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/web-bkt/err.html", url))
            .body("<h1>custom 404</h1>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/web-bkt/asset.bin", url))
            .body(six.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let web_h = start_s3_reactor_with_config(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&state),
        ReactorConfig {
            role: ListenerRole::WebsiteOnly,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let web_url = format!("http://{}", web_h.local_addr);
    // Disable opt-in Full GET sendfile and verify website Full GET, HEAD, and ErrorDocument bypass sendfile.
    state.sendfile_min.store(u64::MAX, Ordering::SeqCst);
    let h0 = state.work.sendfile_hits();
    let w_full = c.get(format!("{}/web-bkt/asset.bin", web_url)).send().await.unwrap();
    assert_eq!(w_full.status(), StatusCode::OK);
    assert!(w_full.bytes().await.unwrap()[..] == six[..]);
    let w_head = c.head(format!("{}/web-bkt/asset.bin", web_url)).send().await.unwrap();
    assert_eq!(w_head.status(), StatusCode::OK);
    let w_err = c.get(format!("{}/web-bkt/missing.html", web_url)).send().await.unwrap();
    assert_eq!(w_err.status(), StatusCode::NOT_FOUND);
    assert_eq!(w_err.text().await.unwrap(), "<h1>custom 404</h1>");
    assert_eq!(
        state.work.sendfile_hits(),
        h0,
        "--website-listen ineligible requests (default Full GET, HEAD, ErrorDocument) must bypass sendfile"
    );
    // Re-enable 5 MiB min for remaining checks.
    state.sendfile_min.store(5 * MIB as u64, Ordering::SeqCst);
    web_h.shutdown();

    // 11. Scrub-marked bad needle falls back out of sendfile to CRC-verifying PreadBody.
    let b_id = state.engine.read().lookup_bucket("plain-bkt").unwrap();
    let meta = state.engine.read().get_object(b_id, b"six").unwrap();
    let (vol_id, local) = split_offset(meta.vol_offset);
    state.scrub.mark_bad(vol_id, local, "plain-bkt/six", "test mark".into());
    let h0 = state.work.sendfile_hits();
    let v0 = state.work.payload_verified();
    assert!(c.get(format!("{}/plain-bkt/six", url)).send().await.unwrap().bytes().await.unwrap()[..] == six[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "scrub-bad needle must bypass sendfile");
    assert_eq!(state.work.payload_verified() - v0, six.len() as u64);

    // 12. direct_read_min override bypasses sendfile.
    let six2 = noise(6 * MIB + 222, 304);
    assert_eq!(
        c.put(format!("{}/plain-bkt/six2", url)).body(six2.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    state.direct_read_min.store(0, Ordering::SeqCst);
    let h0 = state.work.sendfile_hits();
    assert!(c.get(format!("{}/plain-bkt/six2", url)).send().await.unwrap().bytes().await.unwrap()[..] == six2[..]);
    let r_dio = c
        .get(format!("{}/plain-bkt/six2", url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_dio.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_dio.bytes().await.unwrap()[..] == six2[..5 * MIB]);
    assert_eq!(state.work.sendfile_hits(), h0, "direct_read_min=0 must bypass sendfile");
    state.direct_read_min.store(u64::MAX, Ordering::SeqCst);

    // 13. Versioned bucket: default Range > 4 MiB ON, default Full GET OFF, opt-in Full GET ON.
    assert_eq!(
        c.put(format!("{}/ver-bkt?versioning", url))
            .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let v1 = noise(6 * MIB + 77, 305);
    let v2 = noise(6 * MIB + 99, 306);
    let put1 = c.put(format!("{}/ver-bkt/k", url)).body(v1.clone()).send().await.unwrap();
    assert_eq!(put1.status(), StatusCode::OK);
    let vid1 = put1.headers()["x-amz-version-id"].to_str().unwrap().to_string();
    assert_eq!(
        c.put(format!("{}/ver-bkt/k", url)).body(v2.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );

    // Default (sendfile_min = OFF): versioned Full GET bypasses sendfile, Range > 4 MiB uses it!
    state.sendfile_min.store(u64::MAX, Ordering::SeqCst);
    let h0 = state.work.sendfile_hits();
    let v0 = state.work.payload_verified();
    let got_v1 = c.get(format!("{}/ver-bkt/k?versionId={}", url, vid1)).send().await.unwrap().bytes().await.unwrap();
    assert!(got_v1[..] == v1[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "versioned default Full GET must bypass sendfile");
    assert_eq!(state.work.payload_verified() - v0, v1.len() as u64);

    let r_v2 = c
        .get(format!("{}/ver-bkt/k", url))
        .header("range", format!("bytes=1000-{}", 1000 + 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(r_v2.status(), StatusCode::PARTIAL_CONTENT);
    assert!(r_v2.bytes().await.unwrap()[..] == v2[1000..1000 + 5 * MIB]);
    #[cfg(target_os = "linux")]
    assert_eq!(state.work.sendfile_hits() - h0, 1, "versioned Range > 4 MiB uses sendfile by default");

    // Opt-in (sendfile_min = 5 MiB): versioned Full GET uses sendfile!
    state.sendfile_min.store(5 * MIB as u64, Ordering::SeqCst);
    let h0 = state.work.sendfile_hits();
    let got_v1_opt = c.get(format!("{}/ver-bkt/k?versionId={}", url, vid1)).send().await.unwrap().bytes().await.unwrap();
    assert!(got_v1_opt[..] == v1[..]);
    #[cfg(target_os = "linux")]
    assert_eq!(state.work.sendfile_hits() - h0, 1, "versioned opt-in Full GET uses sendfile");
    #[cfg(not(target_os = "linux"))]
    let _ = h0;

    // 14. Corrupted needle header returns 500 before sending headers on BOTH Full and Range > 4 MiB.
    let meta2 = state.engine.read().get_object(b_id, b"six2").unwrap();
    let (_, local2) = split_offset(meta2.vol_offset);
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("volume_0001.dat"))
        .unwrap();
    f.seek(SeekFrom::Start(local2)).unwrap();
    f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF]).unwrap();
    f.sync_all().unwrap();

    let h0 = state.work.sendfile_hits();
    let bad_full = c.get(format!("{}/plain-bkt/six2", url)).send().await.unwrap();
    assert_eq!(bad_full.status(), StatusCode::INTERNAL_SERVER_ERROR, "corrupt header Full GET must 500");
    let bad_range = c
        .get(format!("{}/plain-bkt/six2", url))
        .header("range", format!("bytes=0-{}", 5 * MIB - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_range.status(), StatusCode::INTERNAL_SERVER_ERROR, "corrupt header Range GET must 500");
    assert_eq!(state.work.sendfile_hits(), h0);

    tls_handle.shutdown();
    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// Mid-flight volume fd pinning (`Arc<DiskFile>`) under `perform_online_compaction()`:
/// Uses a 16 KiB `SO_RCVBUF` TCP socket and a `16 MiB + 123 B` payload spanning a 20 MiB volume.
/// Verifies `sendfile_hits() == 0` both before and immediately after `volume_0001.dat` is unlinked
/// by online compaction, then drains the entire transfer byte-exact (`sendfile_hits() == 1` on Linux).
#[tokio::test]
async fn sendfile_pins_volume_fd_across_rollover_and_compaction() {
    let (dir, state, url, handle) = start_default("pin_compact").await;
    // 20 MiB volume span so a 16 MiB target + 512 KiB dead needle fill volume 1 and a 6 MiB
    // filler rolls over to volume 2; 16 MiB exceeds Linux loopback socket buffers so sendfile(2)
    // is guaranteed to remain mid-flight across online compaction and unlink.
    state.set_volume_span(20 * MIB as u64);
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    let payload = noise(16 * MIB + 123, 401);
    assert_eq!(
        c.put(format!("{}/sf-bkt/target", url))
            .body(payload.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    // Delete a temporary object in volume 1 and roll over into volume 2 so compaction can reclaim vol 1.
    assert_eq!(
        c.put(format!("{}/sf-bkt/dead", url))
            .body(noise(512 * 1024, 402))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        c.delete(format!("{}/sf-bkt/dead", url))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    let filler = noise(6 * MIB, 403);
    assert_eq!(
        c.put(format!("{}/sf-bkt/roll", url))
            .body(filler)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let vol1_path = dir.join("volume_0001.dat");
    assert!(vol1_path.exists(), "volume_0001.dat must exist before compaction");
    assert!(dir.join("volume_0002.dat").exists(), "rollover must create volume_0002.dat");

    // Open raw TCP socket with tiny 16 KiB SO_RCVBUF so the 16 MiB + 123 B sendfile stalls mid-flight.
    let sock = TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(16 * 1024).unwrap();
    let mut stream = sock.connect(handle.local_addr).await.unwrap();
    let req = format!(
        "GET /sf-bkt/target HTTP/1.1\r\nHost: {}\r\nRange: bytes=0-{}\r\nConnection: close\r\n\r\n",
        handle.local_addr,
        payload.len() - 1
    );
    stream.write_all(req.as_bytes()).await.unwrap();

    // Read ONLY up to the end of HTTP response headers.
    let mut raw = Vec::new();
    let header_end = loop {
        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
        let mut tmp = [0u8; 512];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0);
        raw.extend_from_slice(&tmp[..n]);
    };
    let head = std::str::from_utf8(&raw[..header_end]).unwrap();
    assert!(head.starts_with("HTTP/1.1 206 Partial Content"), "head={}", head);

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        state.work.sendfile_hits(),
        0,
        "sendfile must still be mid-flight before compaction starts"
    );

    // Compact volume_0001.dat and unlink it while sendfile(2) is still streaming from its pinned fd.
    let report = state.perform_online_compaction().await.unwrap();
    assert!(report.volume_removed, "volume 1 must be unlinked by compaction: {:?}", report);
    assert!(!vol1_path.exists(), "volume_0001.dat must be unlinked from filesystem");
    assert_eq!(
        state.work.sendfile_hits(),
        0,
        "sendfile must still be mid-flight immediately after volume_0001.dat is unlinked"
    );

    // Drain the full 16 MiB + 123 B response and verify byte-exact delivery.
    let mut body = raw.split_off(header_end);
    while body.len() < payload.len() {
        let mut tmp = vec![0u8; 64 * 1024];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "truncated body at {} / {}", body.len(), payload.len());
        body.extend_from_slice(&tmp[..n]);
    }
    assert_eq!(body.len(), payload.len());
    assert!(body == payload, "pinned volume fd must deliver byte-exact payload after unlink");
    #[cfg(target_os = "linux")]
    assert_eq!(
        state.work.sendfile_hits(),
        1,
        "pinned volume fd transfer must complete via sendfile after unlink"
    );

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}

/// CLI and environment variable validation for `--sendfile-min` / `AWAN_SENDFILE_MIN`:
/// - `--help` documents `--sendfile-min` and `AWAN_SENDFILE_MIN`.
/// - `check-config` accepts default, `off`, `4194305`, `5MiB`, `16MiB`, and CLI override over env.
/// - `check-config` and live `awanfs` binary fail closed with exit `2` on `<= 4 MiB`, `0`,
///   empty, invalid, or missing value.
/// - Live `awanfs` binary E2E proves default (Range > 4 MiB ON, Full GET OFF) and opt-in
///   `--sendfile-min 5MiB` / `AWAN_SENDFILE_MIN=5MiB` (Full GET ON on Linux).
#[tokio::test]
async fn cli_and_env_sendfile_min_fail_closed_and_live_binary_e2e() {
    // 1. --help documents --sendfile-min and AWAN_SENDFILE_MIN.
    let (help_code, help_out, help_err) = run_to_exit(awanfs_cmd(&["--help"], &[]));
    assert_eq!(help_code, Some(0), "help stderr={}", help_err);
    assert!(help_out.contains("--sendfile-min"), "--help missing --sendfile-min:\n{}", help_out);
    assert!(
        help_out.contains("AWAN_SENDFILE_MIN"),
        "--help missing AWAN_SENDFILE_MIN:\n{}",
        help_out
    );

    // 2. Valid check-config cases exit 0.
    for (name, args, env) in [
        ("default", vec!["check-config", "--allow-anonymous"], vec![]),
        ("flag_off", vec!["check-config", "--allow-anonymous", "--sendfile-min", "off"], vec![]),
        ("flag_4mib_plus_1", vec!["check-config", "--allow-anonymous", "--sendfile-min", "4194305"], vec![]),
        ("flag_5mib", vec!["check-config", "--allow-anonymous", "--sendfile-min", "5MiB"], vec![]),
        ("env_16mib", vec!["check-config", "--allow-anonymous"], vec![("AWAN_SENDFILE_MIN", "16MiB")]),
        ("env_off", vec!["check-config", "--allow-anonymous"], vec![("AWAN_SENDFILE_MIN", "off")]),
        (
            "flag_overrides_bad_env",
            vec!["check-config", "--allow-anonymous", "--sendfile-min", "8MiB"],
            vec![("AWAN_SENDFILE_MIN", "1MiB")],
        ),
    ] {
        let (code, out, err) = run_to_exit(awanfs_cmd(&args, &env));
        assert_eq!(code, Some(0), "{}: stdout={}\nstderr={}", name, out, err);
    }

    // 3. Invalid or <= 4 MiB values fail closed with exit 2 in check-config.
    for (name, args, env) in [
        ("flag_zero", vec!["check-config", "--allow-anonymous", "--sendfile-min", "0"], vec![]),
        ("flag_1b", vec!["check-config", "--allow-anonymous", "--sendfile-min", "1B"], vec![]),
        ("flag_1mib", vec!["check-config", "--allow-anonymous", "--sendfile-min", "1MiB"], vec![]),
        ("flag_4mib_exact", vec!["check-config", "--allow-anonymous", "--sendfile-min", "4MiB"], vec![]),
        ("flag_4194304", vec!["check-config", "--allow-anonymous", "--sendfile-min", "4194304"], vec![]),
        ("flag_bogus", vec!["check-config", "--allow-anonymous", "--sendfile-min", "bogus"], vec![]),
        ("flag_empty", vec!["check-config", "--allow-anonymous", "--sendfile-min", ""], vec![]),
        ("flag_missing", vec!["check-config", "--allow-anonymous", "--sendfile-min"], vec![]),
        (
            "flag_missing_before_flag",
            vec!["check-config", "--sendfile-min", "--allow-anonymous"],
            vec![],
        ),
        ("env_zero", vec!["check-config", "--allow-anonymous"], vec![("AWAN_SENDFILE_MIN", "0")]),
        ("env_4mib", vec!["check-config", "--allow-anonymous"], vec![("AWAN_SENDFILE_MIN", "4MiB")]),
        ("env_bogus", vec!["check-config", "--allow-anonymous"], vec![("AWAN_SENDFILE_MIN", "nope")]),
        ("env_empty", vec!["check-config", "--allow-anonymous"], vec![("AWAN_SENDFILE_MIN", "")]),
    ] {
        let (code, out, err) = run_to_exit(awanfs_cmd(&args, &env));
        assert_eq!(code, Some(2), "{}: expected exit 2, stdout={}\nstderr={}", name, out, err);
        assert!(
            out.contains("error: sendfile-min:"),
            "{}: expected sendfile-min diagnostic, stdout={}\nstderr={}",
            name,
            out,
            err
        );
    }

    // 4. Live daemon also refuses <= 4 MiB with exit 2 and diagnostic on stderr.
    let (bad_code, _, bad_err) = run_to_exit(awanfs_cmd(
        &["--port", "0", "--allow-anonymous", "--sendfile-min", "4MiB"],
        &[],
    ));
    assert_eq!(bad_code, Some(2), "daemon must exit 2 on --sendfile-min 4MiB, stderr={}", bad_err);
    assert!(
        bad_err.contains("4MiB") || bad_err.contains("--sendfile-min"),
        "daemon stderr missing diagnostic: {}",
        bad_err
    );

    // 5. Live binary E2E: spawn real `awanfs` at default, then with `--sendfile-min 5MiB`,
    //    then with `AWAN_SENDFILE_MIN=5MiB`.
    async fn run_live_case(
        case_name: &str,
        extra_args: &[&str],
        extra_env: &[(&str, &str)],
        expect_full_sendfile: bool,
    ) {
        let data = temp_dir(case_name);
        let err_log = data.join("server.stderr");
        let mut args = vec![
            "--port",
            "0",
            "--allow-anonymous",
            "--data-dir",
            data.to_str().unwrap(),
        ];
        args.extend_from_slice(extra_args);
        let mut child = awanfs_cmd(&args, extra_env)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(std::fs::File::create(&err_log).unwrap())
            .spawn()
            .unwrap();
        let mut reader = BufReader::new(child.stdout.take().unwrap());
        let mut addr_url = None;
        let deadline = Instant::now() + Duration::from_secs(30);
        let mut line = String::new();
        while Instant::now() < deadline {
            line.clear();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                break;
            }
            if let Some(pos) = line.find("http://") {
                let rest = &line[pos..];
                let url = rest.split_whitespace().next().unwrap().to_string();
                addr_url = Some(url);
                break;
            }
        }
        let url = match addr_url {
            Some(u) => u,
            None => {
                let _ = child.kill();
                let _ = child.wait();
                let stderr = std::fs::read_to_string(&err_log).unwrap_or_default();
                panic!("{}: awanfs failed to print listen URL; stderr={}", case_name, stderr);
            }
        };

        let c = reqwest::Client::builder().http1_only().build().unwrap();
        assert_eq!(c.put(format!("{}/bin-bkt", url)).send().await.unwrap().status(), StatusCode::OK);
        let six = noise(6 * MIB + 55, 501);
        assert_eq!(
            c.put(format!("{}/bin-bkt/obj6m", url))
                .body(six.clone())
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );

        // Range > 4 MiB (5 MiB) -> always sendfile on Linux
        let r = c
            .get(format!("{}/bin-bkt/obj6m", url))
            .header("range", format!("bytes=0-{}", 5 * MIB - 1))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::PARTIAL_CONTENT);
        assert!(r.bytes().await.unwrap()[..] == six[..5 * MIB]);

        // Full GET (6 MiB + 55 B) -> sendfile ONLY when expect_full_sendfile is true on Linux
        let f = c.get(format!("{}/bin-bkt/obj6m", url)).send().await.unwrap();
        assert_eq!(f.status(), StatusCode::OK);
        assert!(f.bytes().await.unwrap()[..] == six[..]);

        let metrics = c
            .get(format!("{}/_awanfs/metrics", url))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let hits = metric_value(&metrics, "awanfs_sendfile_hits_total")
            .unwrap_or_else(|| panic!("{}: missing awanfs_sendfile_hits_total:\n{}", case_name, metrics));
        let bytes = metric_value(&metrics, "awanfs_sendfile_bytes_total")
            .unwrap_or_else(|| panic!("{}: missing awanfs_sendfile_bytes_total:\n{}", case_name, metrics));

        #[cfg(target_os = "linux")]
        {
            if expect_full_sendfile {
                assert_eq!(hits, 2, "{}: expected 2 sendfile hits (Range + Full)", case_name);
                assert_eq!(bytes, (5 * MIB + six.len()) as u64, "{}", case_name);
            } else {
                assert_eq!(hits, 1, "{}: expected 1 sendfile hit (Range only, Full GET OFF)", case_name);
                assert_eq!(bytes, (5 * MIB) as u64, "{}", case_name);
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = expect_full_sendfile;
            assert_eq!(hits, 0, "{}: non-Linux must have 0 sendfile hits", case_name);
            assert_eq!(bytes, 0, "{}: non-Linux must have 0 sendfile bytes", case_name);
        }

        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_dir_all(&data);
    }

    run_live_case("live_default", &[], &[], false).await;
    run_live_case("live_flag_5m", &["--sendfile-min", "5MiB"], &[], true).await;
    run_live_case("live_env_5m", &[], &[("AWAN_SENDFILE_MIN", "5MiB")], true).await;
}
