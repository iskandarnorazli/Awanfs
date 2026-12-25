//! Experiment #767: Linux `sendfile(2)` zero-copy fast path for large plain-HTTP/1.1 GETs.
//!
//! Covers:
//! - Exact byte match on 1 MiB, 4 MiB, 5 MiB, and 16 MiB full GETs and Range GETs (>= 1 MiB and < 1 MiB)
//! - Multi-extent Linux `sendfile(2)` on unencrypted uncompressed multipart full GET and cross-part Range GET
//! - HTTP/1.1 keep-alive back-to-back GETs and pipelined GETs on one TCP socket
//! - Mid-flight volume fd pinning across volume rollover and online compaction/unlinking
//!   (bounded SO_RCVBUF + 16 MiB payload, proving `sendfile_hits() == 0` across unlink)
//! - Strict fallback to normal path on small objects, HEAD, SSE-C, zstd compression,
//!   TLS (HTTPS), HTTP/2 (h2c), disabled threshold (`u64::MAX`), scrub-marked needles, and
//!   corrupted needle headers
//! - Mechanism-fired proof via `WorkCounters` and `/_awanfs/metrics`

use reqwest::{Certificate, StatusCode};
use s3_server::reactor::{start_s3_reactor_with_config, ReactorConfig};
use s3_server::tls::{server_config, ReloadingCert};
use s3_server::{split_offset, start_s3_reactor, start_s3_reactor_with, S3ServiceState};
use std::io::{Seek, SeekFrom, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};

const MIB: usize = 1024 * 1024;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "awanfs_sendfile_{}_{}_{}",
        name,
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Non-repeating pseudo-random payload (xorshift64) so offset/framing bugs cannot match by accident.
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

async fn start_with_sendfile(
    name: &str,
    sendfile_min: u64,
) -> (PathBuf, Arc<S3ServiceState>, String, s3_server::ServerHandle) {
    let dir = temp_dir(name);
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    state.sendfile_min.store(sendfile_min, Ordering::SeqCst);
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

/// Reads one HTTP/1.1 response (status line, headers, and exact Content-Length body) from a raw
/// TCP stream, retaining any pipelined tail bytes in `buf`.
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

#[tokio::test]
async fn sendfile_exact_bytes_on_1mib_4mib_5mib_and_range_gets() {
    let (_dir, state, url, _h) = start_with_sendfile("exact", MIB as u64).await;
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    for (name, len, seed) in [
        ("one-mib", MIB, 1u64),
        ("four-mib", 4 * MIB, 2u64),
        ("five-mib-unaligned", 5 * MIB + 137, 3u64),
    ] {
        let data = noise(len, seed);
        let key_url = format!("{}/sf-bkt/{}", url, name);
        let put = c
            .put(&key_url)
            .header("content-type", "application/octet-stream")
            .body(data.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::OK);

        let hits_before = state.work.sendfile_hits();
        let bytes_before = state.work.sendfile_bytes();
        let verified_before = state.work.payload_verified();

        let res = c.get(&key_url).send().await.unwrap();
        assert_eq!(res.status(), StatusCode::OK, "{}", name);
        assert_eq!(
            res.headers().get("content-length").unwrap().to_str().unwrap(),
            len.to_string()
        );
        let got = res.bytes().await.unwrap();
        assert_eq!(got.len(), data.len(), "length mismatch for {}", name);
        assert!(got[..] == data[..], "payload mismatch for {}", name);

        #[cfg(target_os = "linux")]
        {
            assert_eq!(
                state.work.sendfile_hits() - hits_before,
                1,
                "{} must fire Linux sendfile fast path",
                name
            );
            assert_eq!(
                state.work.sendfile_bytes() - bytes_before,
                len as u64,
                "{} must count exact sendfile bytes",
                name
            );
            assert_eq!(
                state.work.payload_verified() - verified_before,
                0,
                "{} sendfile fast path bypasses userspace CRC32C",
                name
            );
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (hits_before, bytes_before, verified_before);
            assert_eq!(state.work.sendfile_hits(), 0);
        }
    }

    // Large Range GET (>= 1 MiB, unaligned start & end across 4096B sector boundaries).
    let big = noise(6 * MIB + 55, 4);
    let big_url = format!("{}/sf-bkt/range-src", url);
    assert_eq!(
        c.put(&big_url).body(big.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );

    let r_start = 12_345usize;
    let r_len = 2 * MIB + 777;
    let r_end = r_start + r_len - 1;
    let hits_before = state.work.sendfile_hits();
    let bytes_before = state.work.sendfile_bytes();
    let res = c
        .get(&big_url)
        .header("range", format!("bytes={}-{}", r_start, r_end))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        res.headers().get("content-range").unwrap().to_str().unwrap(),
        format!("bytes {}-{}/{}", r_start, r_end, big.len())
    );
    let got = res.bytes().await.unwrap();
    assert_eq!(got.len(), r_len);
    assert!(got[..] == big[r_start..=r_end]);
    #[cfg(target_os = "linux")]
    {
        assert_eq!(state.work.sendfile_hits() - hits_before, 1);
        assert_eq!(state.work.sendfile_bytes() - bytes_before, r_len as u64);
    }

    // Small Range GET (< 1 MiB) falls back to normal path.
    let hits_before = state.work.sendfile_hits();
    let res = c
        .get(&big_url)
        .header("range", "bytes=100-4195")
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
    let got = res.bytes().await.unwrap();
    assert!(got[..] == big[100..=4195]);
    assert_eq!(state.work.sendfile_hits(), hits_before, "4 KiB range must not use sendfile");

    // Metrics endpoint exports sendfile counters.
    let metrics = c
        .get(format!("{}/_awanfs/metrics", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    #[cfg(target_os = "linux")]
    {
        assert!(
            metrics.lines().any(|l| l == "awanfs_sendfile_hits_total 4"),
            "expected awanfs_sendfile_hits_total 4 in metrics:\n{}",
            metrics
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        assert!(metrics.lines().any(|l| l == "awanfs_sendfile_hits_total 0"));
    }
}

#[tokio::test]
async fn sendfile_keepalive_back_to_back_and_pipelined_http1_framing() {
    let (_dir, state, url, handle) = start_with_sendfile("keepalive", MIB as u64).await;
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    let one_mib = noise(MIB, 10);
    let four_mib = noise(4 * MIB + 333, 11);
    let small = noise(8 * 1024, 12);

    assert_eq!(
        c.put(format!("{}/sf-bkt/one", url)).body(one_mib.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/sf-bkt/four", url)).body(four_mib.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/sf-bkt/small", url)).body(small.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );

    // 1. Back-to-back mixed requests on ONE raw HTTP/1.1 keep-alive TCP socket.
    let mut stream = TcpStream::connect(handle.local_addr).await.unwrap();
    let mut rbuf = Vec::new();
    let host = handle.local_addr.to_string();

    let hits_before = state.work.sendfile_hits();
    let req1 = format!("GET /sf-bkt/one HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host);
    stream.write_all(req1.as_bytes()).await.unwrap();
    let (st1, _, b1) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st1, 200);
    assert!(b1 == one_mib);

    let r_start = 777usize;
    let r_end = 777 + MIB + 500_000 - 1;
    let req2 = format!(
        "GET /sf-bkt/four HTTP/1.1\r\nHost: {}\r\nRange: bytes={}-{}\r\nConnection: keep-alive\r\n\r\n",
        host, r_start, r_end
    );
    stream.write_all(req2.as_bytes()).await.unwrap();
    let (st2, _, b2) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st2, 206);
    assert!(b2 == four_mib[r_start..=r_end]);

    let req3 = format!("GET /sf-bkt/small HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\n", host);
    stream.write_all(req3.as_bytes()).await.unwrap();
    let (st3, _, b3) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st3, 200);
    assert!(b3 == small);

    let req4 = format!("GET /sf-bkt/four HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n", host);
    stream.write_all(req4.as_bytes()).await.unwrap();
    let (st4, _, b4) = read_http1_response(&mut stream, &mut rbuf).await;
    assert_eq!(st4, 200);
    assert!(b4 == four_mib);

    // After Connection: close, socket reaches clean EOF.
    let mut tail = [0u8; 16];
    let n = stream.read(&mut tail).await.unwrap();
    assert_eq!(n, 0, "expected clean EOF after Connection: close");

    #[cfg(target_os = "linux")]
    assert_eq!(
        state.work.sendfile_hits() - hits_before,
        3,
        "req1, req2 (range>=1MiB), and req4 should use sendfile; req3 (8KiB) should not"
    );

    // 2. Pipelined HTTP/1.1 GETs in one TCP write.
    let mut pstream = TcpStream::connect(handle.local_addr).await.unwrap();
    let mut pbuf = Vec::new();
    let pipelined = format!(
        "GET /sf-bkt/one HTTP/1.1\r\nHost: {}\r\nConnection: keep-alive\r\n\r\nGET /sf-bkt/one HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        host, host
    );
    pstream.write_all(pipelined.as_bytes()).await.unwrap();
    let (pst1, _, pb1) = read_http1_response(&mut pstream, &mut pbuf).await;
    let (pst2, _, pb2) = read_http1_response(&mut pstream, &mut pbuf).await;
    assert_eq!((pst1, pst2), (200, 200));
    assert!(pb1 == one_mib);
    assert!(pb2 == one_mib);
    let _ = hits_before;
}

#[tokio::test]
async fn sendfile_pins_volume_fd_across_rollover_and_compaction() {
    let (dir, state, url, handle) = start_with_sendfile("pinfd", MIB as u64).await;
    // 20 MiB volume span so a 16 MiB target + 512 KiB dead needle fill volume 1 and a 6 MiB
    // filler rolls over to volume 2; 16 MiB exceeds Linux loopback socket buffers so sendfile(2)
    // is guaranteed to remain mid-flight across online compaction and unlink.
    state.set_volume_span(20 * MIB as u64);
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    let payload = noise(16 * MIB + 123, 21);
    let filler = noise(6 * MIB, 22);
    assert_eq!(
        c.put(format!("{}/sf-bkt/target", url)).body(payload.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    // Delete a temporary object in volume 1 and roll over into volume 2 so compaction can reclaim vol 1.
    assert_eq!(
        c.put(format!("{}/sf-bkt/dead", url)).body(noise(512 * 1024, 23)).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.delete(format!("{}/sf-bkt/dead", url)).send().await.unwrap().status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        c.put(format!("{}/sf-bkt/filler", url)).body(filler).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert!(
        state.volume_ids().len() >= 2,
        "expected rollover to >=2 volumes, got {:?}",
        state.volume_ids()
    );
    let vol1_path = dir.join("volume_0001.dat");
    assert!(vol1_path.exists());

    // Open a raw TCP socket with an explicit 16 KiB SO_RCVBUF and read only the HTTP response
    // headers so the server's 16 MiB sendfile(2) blocks on EAGAIN mid-flight on volume 1.
    let sock = TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(16 * 1024).unwrap();
    let mut stream = sock.connect(handle.local_addr).await.unwrap();
    let req = format!(
        "GET /sf-bkt/target HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        handle.local_addr
    );
    stream.write_all(req.as_bytes()).await.unwrap();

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
    assert!(head.starts_with("HTTP/1.1 200 OK"), "head={}", head);

    // Yield briefly and assert the 16 MiB sendfile transfer has NOT completed before compaction.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(
        state.work.sendfile_hits(),
        0,
        "sendfile must still be mid-flight before compaction starts"
    );

    // Run online compaction while sendfile(2) is still actively streaming from volume 1.
    let report = state.perform_online_compaction().await.unwrap();
    assert!(report.volume_removed, "volume 1 should be unlinked by compaction: {:?}", report);
    assert!(!vol1_path.exists(), "volume_0001.dat must be unlinked from filesystem");
    assert_eq!(
        state.work.sendfile_hits(),
        0,
        "sendfile must still be mid-flight immediately after volume_0001.dat is unlinked"
    );

    // Finish draining the entire 16 MiB + 123 byte body: pinned Arc<DiskFile> keeps the inode valid.
    let mut body = raw.split_off(header_end);
    while body.len() < payload.len() {
        let mut tmp = vec![0u8; 64 * 1024];
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "truncated body at {} / {}", body.len(), payload.len());
        body.extend_from_slice(&tmp[..n]);
    }
    assert_eq!(body.len(), payload.len());
    assert!(body == payload, "pinned fd must deliver byte-exact payload after volume unlink");
    #[cfg(target_os = "linux")]
    assert_eq!(
        state.work.sendfile_hits(),
        1,
        "pinned volume fd transfer must complete via sendfile after unlink"
    );
}

#[tokio::test]
async fn sendfile_multipart_and_fallbacks_on_small_head_ssec_compressed_tls_h2c_and_killswitch() {
    let dir = temp_dir("fallbacks");
    let cfg_path = dir.join("buckets.toml");
    std::fs::write(&cfg_path, "[[buckets]]\nname = \"comp-bkt\"\ncompression = \"zstd\"\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }

    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    *state.iam.write() = Some(s3_server::iam::ReloadingIam::open(&cfg_path).unwrap());
    state.sendfile_min.store(MIB as u64, Ordering::SeqCst);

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

    for b in ["plain-bkt", "comp-bkt"] {
        assert_eq!(c.put(format!("{}/{}", url, b)).send().await.unwrap().status(), StatusCode::OK);
    }

    // 1. Small object (< 1 MiB)
    let small = noise(256 * 1024, 30);
    assert_eq!(
        c.put(format!("{}/plain-bkt/small", url)).body(small.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    let got = c.get(format!("{}/plain-bkt/small", url)).send().await.unwrap().bytes().await.unwrap();
    assert!(got[..] == small[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "small object must not use sendfile");

    // 2. HEAD on >= 1 MiB object
    let two_mib = noise(2 * MIB, 31);
    assert_eq!(
        c.put(format!("{}/plain-bkt/two", url)).body(two_mib.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    let head = c.head(format!("{}/plain-bkt/two", url)).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()["content-length"], (2 * MIB).to_string());
    assert!(head.bytes().await.unwrap().is_empty());
    assert_eq!(state.work.sendfile_hits(), h0, "HEAD must not use sendfile");

    // 3. SSE-C encrypted 2 MiB object
    let key_b64 = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=";
    let key_md5 = "m1z+2S201p8N51y0kH2bJQ==";
    // Compute exact MD5 of the 32-byte key ("0123456789abcdef0123456789abcdef")
    let raw_key = b"0123456789abcdef0123456789abcdef";
    let key_md5_exact = {
        use md5::{Digest, Md5};
        let d = Md5::digest(raw_key);
        base64_std(&d)
    };
    let _ = key_md5;
    let put_sse = c
        .put(format!("{}/plain-bkt/ssec", url))
        .header("x-amz-server-side-encryption-customer-algorithm", "AES256")
        .header("x-amz-server-side-encryption-customer-key", key_b64)
        .header("x-amz-server-side-encryption-customer-key-md5", &key_md5_exact)
        .body(two_mib.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(put_sse.status(), StatusCode::OK);
    let h0 = state.work.sendfile_hits();
    let get_sse = c
        .get(format!("{}/plain-bkt/ssec", url))
        .header("x-amz-server-side-encryption-customer-algorithm", "AES256")
        .header("x-amz-server-side-encryption-customer-key", key_b64)
        .header("x-amz-server-side-encryption-customer-key-md5", &key_md5_exact)
        .send()
        .await
        .unwrap();
    assert_eq!(get_sse.status(), StatusCode::OK);
    assert!(get_sse.bytes().await.unwrap()[..] == two_mib[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "SSE-C object must not use sendfile");

    // 4. zstd-compressed 2 MiB object
    let compressible = vec![b'A'; 2 * MIB];
    assert_eq!(
        c.put(format!("{}/comp-bkt/zobj", url)).body(compressible.clone()).send().await.unwrap().status(),
        StatusCode::OK
    );
    let h0 = state.work.sendfile_hits();
    let got_z = c.get(format!("{}/comp-bkt/zobj", url)).send().await.unwrap().bytes().await.unwrap();
    assert!(got_z[..] == compressible[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "compressed object must not use sendfile");

    // 5. Multipart 10 MiB object (2 x 5 MiB parts)
    let init = c
        .post(format!("{}/plain-bkt/mp?uploads", url))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    let upload_id = init
        .split("<UploadId>")
        .nth(1)
        .unwrap()
        .split("</UploadId>")
        .next()
        .unwrap()
        .to_string();
    let p1 = noise(5 * MIB, 32);
    let p2 = noise(5 * MIB, 33);
    let r1 = c
        .put(format!("{}/plain-bkt/mp?partNumber=1&uploadId={}", url, upload_id))
        .body(p1.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    let e1 = r1.headers()["etag"].to_str().unwrap().to_string();
    let r2 = c
        .put(format!("{}/plain-bkt/mp?partNumber=2&uploadId={}", url, upload_id))
        .body(p2.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    let e2 = r2.headers()["etag"].to_str().unwrap().to_string();
    let complete_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
        e1, e2
    );
    assert_eq!(
        c.post(format!("{}/plain-bkt/mp?uploadId={}", url, upload_id))
            .body(complete_xml)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    // 5. Multipart 10 MiB object (2 x 5 MiB parts): uses multi-extent sendfile on Linux
    //    for both full GET and cross-part Range GET >= 1 MiB.
    let h0 = state.work.sendfile_hits();
    let b0 = state.work.sendfile_bytes();
    let got_mp = c.get(format!("{}/plain-bkt/mp", url)).send().await.unwrap().bytes().await.unwrap();
    assert_eq!(got_mp.len(), 10 * MIB);
    assert!(got_mp[..5 * MIB] == p1[..]);
    assert!(got_mp[5 * MIB..] == p2[..]);
    let mp_range = c
        .get(format!("{}/plain-bkt/mp", url))
        .header("range", format!("bytes={}-{}", 4 * MIB + 123, 6 * MIB + 122))
        .send()
        .await
        .unwrap();
    assert_eq!(mp_range.status(), StatusCode::PARTIAL_CONTENT);
    let got_mp_r = mp_range.bytes().await.unwrap();
    assert_eq!(got_mp_r.len(), 2 * MIB);
    let mut expected_mp_r = Vec::with_capacity(2 * MIB);
    expected_mp_r.extend_from_slice(&p1[4 * MIB + 123..]);
    expected_mp_r.extend_from_slice(&p2[..MIB + 123]);
    assert!(got_mp_r[..] == expected_mp_r[..], "cross-part multipart range must be byte-exact");
    #[cfg(target_os = "linux")]
    {
        assert_eq!(
            state.work.sendfile_hits() - h0,
            2,
            "multipart full GET and cross-part >=1MiB range GET must use multi-extent sendfile"
        );
        assert_eq!(
            state.work.sendfile_bytes() - b0,
            (12 * MIB) as u64,
            "multipart sendfile bytes must match exact 10MiB + 2MiB transmitted"
        );
    }
    let _ = (h0, b0);

    // 6. HTTP/2 (h2c prior knowledge) over plain TCP falls back cleanly
    let h2c = reqwest::Client::builder().http2_prior_knowledge().build().unwrap();
    let h0 = state.work.sendfile_hits();
    let got_h2 = h2c.get(format!("{}/plain-bkt/two", url)).send().await.unwrap();
    assert_eq!(got_h2.version(), reqwest::Version::HTTP_2);
    assert!(got_h2.bytes().await.unwrap()[..] == two_mib[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "HTTP/2 must not use sendfile");

    // 7. TLS (HTTPS) listener falls back cleanly
    let tls_dir = temp_dir("tls");
    let fixture = |n: &str| Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls").join(n);
    let init_key = tls_dir.join("key.pem");
    std::fs::copy(fixture("key.pem"), &init_key).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&init_key, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let rc = ReloadingCert::open(&fixture("cert.pem"), &init_key).unwrap();
    let tls_handle = start_s3_reactor_with(
        "127.0.0.1:0".parse().unwrap(),
        Arc::clone(&state),
        Some(server_config(rc)),
    )
    .await
    .unwrap();
    let pem = std::fs::read(fixture("cert.pem")).unwrap();
    let tls_c = reqwest::Client::builder()
        .http1_only()
        .add_root_certificate(Certificate::from_pem(&pem).unwrap())
        .build()
        .unwrap();
    let h0 = state.work.sendfile_hits();
    let got_tls = tls_c
        .get(format!("https://localhost:{}/plain-bkt/two", tls_handle.local_addr.port()))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(got_tls[..] == two_mib[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "TLS connection must not use sendfile");

    // 8. Negative control / kill switch: setting sendfile_min = u64::MAX disables fast path
    state.sendfile_min.store(u64::MAX, Ordering::SeqCst);
    state.payload_cache.clear();
    let h0 = state.work.sendfile_hits();
    let v0 = state.work.payload_verified();
    let got_off = c.get(format!("{}/plain-bkt/two", url)).send().await.unwrap().bytes().await.unwrap();
    assert!(got_off[..] == two_mib[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "kill switch must disable sendfile");
    assert_eq!(
        state.work.payload_verified() - v0,
        (2 * MIB) as u64,
        "kill switch restores Decision 46 per-read CRC32C verification"
    );

    // 9. Corrupted needle header returns 500 even with sendfile enabled
    state.sendfile_min.store(MIB as u64, Ordering::SeqCst);
    state.payload_cache.clear();
    let b_id = state.engine.read().lookup_bucket("plain-bkt").unwrap();
    let meta = state.engine.read().get_object(b_id, b"two").unwrap();
    let (_, local) = split_offset(meta.vol_offset);
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("volume_0001.dat"))
        .unwrap();
    f.seek(SeekFrom::Start(local)).unwrap();
    f.write_all(&[0xDE, 0xAD, 0xBE, 0xEF]).unwrap();
    f.sync_all().unwrap();
    let h0 = state.work.sendfile_hits();
    let bad = c.get(format!("{}/plain-bkt/two", url)).send().await.unwrap();
    assert_eq!(bad.status(), StatusCode::INTERNAL_SERVER_ERROR, "corrupt header must 500");
    assert_eq!(state.work.sendfile_hits(), h0);
}

#[tokio::test]
async fn sendfile_versioned_scrub_fallback_16mib_concurrent_and_client_abort() {
    let (_dir, state, url, handle) = start_with_sendfile("stress", MIB as u64).await;
    let c = reqwest::Client::builder().http1_only().build().unwrap();

    // 1. 16 MiB object (crosses multiple 8 MiB sendfile chunks) with 8 concurrent keep-alive GETs.
    let big16 = Arc::new(noise(16 * MIB + 519, 41));
    assert_eq!(
        c.put(format!("{}/sf-bkt/big16", url))
            .body(big16.as_ref().clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );

    let hits_before = state.work.sendfile_hits();
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let client = c.clone();
        let target = format!("{}/sf-bkt/big16", url);
        let expected = Arc::clone(&big16);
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
    assert_eq!(
        state.work.sendfile_hits() - hits_before,
        16,
        "all 16 concurrent 16 MiB GETs must use sendfile"
    );

    // 2. Client mid-stream disconnect does not stall server or break subsequent GETs.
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
        // Drop socket immediately mid-16MiB transfer.
    }
    // Subsequent GET succeeds cleanly.
    let got_after = c
        .get(format!("{}/sf-bkt/big16", url))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(got_after[..] == big16[..]);

    // 3. Scrub-marked bad needle falls back out of sendfile to CRC-verifying path.
    let b_id = state.engine.read().lookup_bucket("sf-bkt").unwrap();
    let meta = state.engine.read().get_object(b_id, b"big16").unwrap();
    let (vol_id, local) = split_offset(meta.vol_offset);
    state.scrub.mark_bad(vol_id, local, "sf-bkt/big16", "test mark".into());
    let h0 = state.work.sendfile_hits();
    let v0 = state.work.payload_verified();
    let got_scrub = c
        .get(format!("{}/sf-bkt/big16", url))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(got_scrub[..] == big16[..]);
    assert_eq!(state.work.sendfile_hits(), h0, "scrub-bad needle must not use sendfile");
    assert_eq!(state.work.payload_verified() - v0, big16.len() as u64);

    // 4. Versioned bucket: full GET and Range GET (>= 1 MiB) both serve exact bytes via sendfile.
    assert_eq!(
        c.put(format!("{}/ver-bkt", url)).send().await.unwrap().status(),
        StatusCode::OK
    );
    assert_eq!(
        c.put(format!("{}/ver-bkt?versioning", url))
            .body("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let v1 = noise(2 * MIB + 77, 42);
    let v2 = noise(2 * MIB + 99, 43);
    let put1 = c.put(format!("{}/ver-bkt/k", url)).body(v1.clone()).send().await.unwrap();
    assert_eq!(put1.status(), StatusCode::OK);
    let vid1 = put1.headers()["x-amz-version-id"].to_str().unwrap().to_string();
    let put2 = c.put(format!("{}/ver-bkt/k", url)).body(v2.clone()).send().await.unwrap();
    assert_eq!(put2.status(), StatusCode::OK);

    let h0 = state.work.sendfile_hits();
    let got_v1 = c
        .get(format!("{}/ver-bkt/k?versionId={}", url, vid1))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(got_v1[..] == v1[..]);
    let got_v2_range = c
        .get(format!("{}/ver-bkt/k", url))
        .header("range", format!("bytes=1000-{}", 1000 + MIB + 100 - 1))
        .send()
        .await
        .unwrap();
    assert_eq!(got_v2_range.status(), StatusCode::PARTIAL_CONTENT);
    let vr = got_v2_range.bytes().await.unwrap();
    assert!(vr[..] == v2[1000..1000 + MIB + 100]);
    #[cfg(target_os = "linux")]
    assert_eq!(
        state.work.sendfile_hits() - h0,
        2,
        "versioned full GET and >=1MiB range GET should use sendfile"
    );
    let _ = (hits_before, h0);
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
