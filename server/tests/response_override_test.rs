//! #534: a `response-*` query override that is not a valid header value is refused with 400
//! InvalidArgument. Before, it reached `Response::builder().header(...)` and the `unwrap()`
//! panicked, dropping the connection with no response.

use s3_server::{start_s3_reactor, S3ServiceState};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

const OVERRIDES: [&str; 6] = [
    "response-content-type",
    "response-content-language",
    "response-expires",
    "response-cache-control",
    "response-content-disposition",
    "response-content-encoding",
];

#[tokio::test]
async fn a_response_override_with_a_newline_is_refused_not_a_dropped_connection() {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_534_{}_{}", std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    let state = Arc::new(S3ServiceState::with_data_dir(&dir));
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let handle = start_s3_reactor(addr, Arc::clone(&state)).await.unwrap();
    let base = format!("http://{}", handle.local_addr);
    let c = reqwest::Client::new();

    assert!(c.put(format!("{}/override-bucket", base)).send().await.unwrap().status().is_success());
    assert!(c
        .put(format!("{}/override-bucket/obj", base))
        .body("hello")
        .send()
        .await
        .unwrap()
        .status()
        .is_success());

    for name in OVERRIDES {
        for bad in ["a%0Ab", "a%0D%0AX-Injected:%201", "a%00b"] {
            let url = format!("{}/override-bucket/obj?{}={}", base, name, bad);
            let resp = c
                .get(&url)
                .send()
                .await
                .unwrap_or_else(|e| panic!("{}={}: the connection was dropped: {}", name, bad, e));
            assert_eq!(resp.status(), 400, "{}={}", name, bad);
            let body = resp.text().await.unwrap();
            assert!(body.contains("<Code>InvalidArgument</Code>"), "{}={}: {}", name, bad, body);
        }
        // A valid override still works.
        let resp = c
            .get(format!("{}/override-bucket/obj?{}=fine", base, name))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "{}=fine", name);
    }

    handle.shutdown();
    let _ = std::fs::remove_dir_all(&dir);
}
