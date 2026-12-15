//! #664: Native Windows service mode (`awanfs service install|uninstall|start|stop|status`).

use std::process::Command;

fn awanfs() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    c.env("AWANFS_LOG", "off");
    c
}

#[test]
fn cli_help_documents_service_subcommand() {
    let out = awanfs().arg("--help").output().expect("run awanfs --help");
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("service") && stdout.contains("Windows"),
        "expected --help to document `service` subcommand, got:\n{}",
        stdout
    );
}

#[cfg(not(windows))]
mod non_windows {
    use super::*;

    #[test]
    fn service_subcommands_are_rejected_on_non_windows() {
        for sub in ["status", "install", "uninstall", "start", "stop", "run"] {
            let out = awanfs()
                .args(["service", sub])
                .output()
                .expect("run awanfs service");
            assert_eq!(
                out.status.code(),
                Some(2),
                "expected exit code 2 for `awanfs service {}`, got {:?}",
                sub,
                out.status.code()
            );
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert!(
                stderr.contains("awanfs service is only supported on Windows"),
                "expected Windows-only message for `awanfs service {}`, got:\n{}",
                sub,
                stderr
            );
        }
    }
}

#[cfg(windows)]
mod windows {
    use super::*;
    use reqwest::StatusCode;
    use std::net::TcpListener;
    use std::path::{Path, PathBuf};
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    fn test_root(name: &str) -> PathBuf {
        let base = std::env::var_os("RUNNER_TEMP")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = base.join(format!(
            "awanfs_winservice_{}_{}_{}",
            name,
            std::process::id(),
            nanos
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    #[test]
    fn service_help_exits_zero() {
        for flag in ["--help", "-h"] {
            let out = awanfs()
                .args(["service", flag])
                .output()
                .expect("run awanfs service --help");
            assert_eq!(out.status.code(), Some(0));
            let stdout = String::from_utf8_lossy(&out.stdout);
            for sub in ["install", "uninstall", "start", "stop", "status"] {
                assert!(
                    stdout.contains(sub),
                    "expected `awanfs service {}` help to mention `{}`, got:\n{}",
                    flag,
                    sub,
                    stdout
                );
            }
        }
    }

    #[test]
    fn service_missing_or_unknown_subcommand_exits_two() {
        let missing = awanfs().arg("service").output().unwrap();
        assert_eq!(missing.status.code(), Some(2));
        let missing_err = String::from_utf8_lossy(&missing.stderr);
        assert!(
            missing_err.contains("awanfs service"),
            "expected service usage on stderr, got:\n{}",
            missing_err
        );

        let unknown = awanfs().args(["service", "bogus-cmd"]).output().unwrap();
        assert_eq!(unknown.status.code(), Some(2));
        let unknown_err = String::from_utf8_lossy(&unknown.stderr);
        assert!(
            unknown_err.contains("unknown service subcommand"),
            "expected unknown service subcommand on stderr, got:\n{}",
            unknown_err
        );
    }

    #[test]
    fn service_run_outside_scm_exits_two() {
        let out = awanfs().args(["service", "run"]).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("Service Control Manager") || stderr.contains("service install"),
            "expected informative SCM error, got:\n{}",
            stderr
        );
    }

    #[test]
    fn service_install_rejects_missing_flag_value() {
        let out = awanfs()
            .args(["service", "install", "--data-dir"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--data-dir"),
            "expected --data-dir error on stderr, got:\n{}",
            stderr
        );
    }

    struct ServiceUninstallGuard {
        data_dir: PathBuf,
    }

    impl Drop for ServiceUninstallGuard {
        fn drop(&mut self) {
            let _ = awanfs().args(["service", "uninstall"]).output();
            let _ = std::fs::remove_dir_all(&self.data_dir);
        }
    }

    fn sc_output(args: &[&str]) -> std::process::Output {
        Command::new("sc.exe").args(args).output().expect("run sc.exe")
    }

    fn query_service_pid() -> Option<u32> {
        let out = sc_output(&["queryex", "awanfs"]);
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let mut running = false;
        let mut pid = None;
        for line in text.lines() {
            let trimmed = line.trim();
            if trimmed.starts_with("STATE") && trimmed.contains("RUNNING") {
                running = true;
            }
            if let Some(rest) = trimmed.strip_prefix("PID") {
                if let Some((_, val)) = rest.split_once(':') {
                    pid = val.trim().parse::<u32>().ok().filter(|&p| p > 0);
                }
            }
        }
        if running {
            pid
        } else {
            None
        }
    }

    fn wait_for_service_stopped(timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let out = sc_output(&["query", "awanfs"]);
            let text = String::from_utf8_lossy(&out.stdout);
            if text.contains("STOPPED") {
                return;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        let out = sc_output(&["queryex", "awanfs"]);
        panic!(
            "service did not stop within {:?}:\n{}",
            timeout,
            String::from_utf8_lossy(&out.stdout)
        );
    }

    async fn wait_for_ready(client: &reqwest::Client, url: &str, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if let Ok(resp) = client
                .get(format!("{}/_awanfs/health/ready", url))
                .send()
                .await
            {
                if resp.status() == StatusCode::OK {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
        panic!("service was not ready at {} within {:?}", url, timeout);
    }

    fn service_log_path() -> PathBuf {
        let prog_data = std::env::var_os("ProgramData")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(r"C:\ProgramData"));
        prog_data.join("awanfs").join("logs").join("awanfs-service.log")
    }

    fn has_volume_files(dir: &Path) -> bool {
        std::fs::read_dir(dir)
            .map(|rd| {
                rd.filter_map(Result::ok).any(|e| {
                    let name = e.file_name();
                    let s = name.to_string_lossy();
                    s.starts_with("volume_") || s == "buckets.manifest"
                })
            })
            .unwrap_or(false)
    }

    #[tokio::test]
    #[ignore = "requires elevated Administrator privileges for Windows SCM"]
    async fn windows_service_full_scm_lifecycle() {
        // Ensure clean slate before starting.
        let _ = awanfs().args(["service", "uninstall"]).output();

        let data_dir = test_root("scm_e2e");
        let _guard = ServiceUninstallGuard {
            data_dir: data_dir.clone(),
        };
        let port = free_port();
        let base_url = format!("http://127.0.0.1:{}", port);
        let client = reqwest::Client::new();
        let log_path = service_log_path();
        let log_offset_before = std::fs::metadata(&log_path).map(|m| m.len()).unwrap_or(0);

        // 1. Install service as NT SERVICE\awanfs, AutoStart, failure recovery.
        let install = awanfs()
            .args([
                "service",
                "install",
                "--port",
                &port.to_string(),
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--allow-anonymous",
            ])
            .output()
            .expect("run service install");
        assert_eq!(
            install.status.code(),
            Some(0),
            "service install failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&install.stdout),
            String::from_utf8_lossy(&install.stderr)
        );

        let qc = sc_output(&["qc", "awanfs"]);
        let qc_text = String::from_utf8_lossy(&qc.stdout);
        assert!(qc_text.contains("AUTO_START"), "expected AUTO_START:\n{}", qc_text);
        assert!(
            qc_text.contains(r"NT SERVICE\awanfs"),
            "expected NT SERVICE\\awanfs:\n{}",
            qc_text
        );

        let qfail = sc_output(&["qfailure", "awanfs"]);
        let qfail_text = String::from_utf8_lossy(&qfail.stdout);
        assert!(
            qfail_text.contains("RESTART"),
            "expected RESTART failure action:\n{}",
            qfail_text
        );

        // 2. Start service, wait for /_awanfs/health/ready, PUT an object.
        let start = awanfs().args(["service", "start"]).output().unwrap();
        assert_eq!(
            start.status.code(),
            Some(0),
            "service start failed: {}",
            String::from_utf8_lossy(&start.stderr)
        );
        wait_for_ready(&client, &base_url, Duration::from_secs(30)).await;

        let payload = b"hello-windows-service-664".to_vec();
        let mk_bkt = client
            .put(format!("{}/svc-test-bkt", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(mk_bkt.status(), StatusCode::OK);
        let put_obj = client
            .put(format!("{}/svc-test-bkt/hello.txt", base_url))
            .body(payload.clone())
            .send()
            .await
            .unwrap();
        assert_eq!(put_obj.status(), StatusCode::OK);

        // 3. Stop via `sc.exe stop awanfs` -> stops within 30s and logs "clean shutdown".
        let stop = sc_output(&["stop", "awanfs"]);
        assert!(
            stop.status.success(),
            "sc.exe stop failed: {}",
            String::from_utf8_lossy(&stop.stdout)
        );
        wait_for_service_stopped(Duration::from_secs(30));

        let log_bytes = std::fs::read(&log_path).expect("read service log file");
        let new_log = String::from_utf8_lossy(&log_bytes[log_offset_before as usize..]);
        assert!(
            new_log.contains("clean shutdown"),
            "expected 'clean shutdown' in {}:\n{}",
            log_path.display(),
            new_log
        );

        // 4. Start again, GET object and verify bytes match.
        let start2 = awanfs().args(["service", "start"]).output().unwrap();
        assert_eq!(start2.status.code(), Some(0));
        wait_for_ready(&client, &base_url, Duration::from_secs(30)).await;

        let get1 = client
            .get(format!("{}/svc-test-bkt/hello.txt", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(get1.status(), StatusCode::OK);
        assert_eq!(get1.bytes().await.unwrap().as_ref(), payload.as_slice());

        // 5. Force-kill process and verify SCM restarts it automatically.
        let pid_before = query_service_pid().expect("running service PID before kill");
        let kill = Command::new("taskkill")
            .args(["/F", "/PID", &pid_before.to_string()])
            .output()
            .expect("run taskkill");
        assert!(
            kill.status.success(),
            "taskkill failed: {}",
            String::from_utf8_lossy(&kill.stderr)
        );

        let restart_deadline = Instant::now() + Duration::from_secs(30);
        let pid_after = loop {
            if let Some(p) = query_service_pid() {
                if p != pid_before {
                    break p;
                }
            }
            if Instant::now() >= restart_deadline {
                panic!("SCM did not restart awanfs within 30s after crash");
            }
            std::thread::sleep(Duration::from_millis(250));
        };
        assert_ne!(pid_before, pid_after);
        wait_for_ready(&client, &base_url, Duration::from_secs(30)).await;

        let get2 = client
            .get(format!("{}/svc-test-bkt/hello.txt", base_url))
            .send()
            .await
            .unwrap();
        assert_eq!(get2.status(), StatusCode::OK);
        assert_eq!(get2.bytes().await.unwrap().as_ref(), payload.as_slice());

        // 6. Uninstall removes SCM registration and leaves data directory intact.
        let uninstall = awanfs().args(["service", "uninstall"]).output().unwrap();
        assert_eq!(
            uninstall.status.code(),
            Some(0),
            "service uninstall failed: {}",
            String::from_utf8_lossy(&uninstall.stderr)
        );
        let query_after = sc_output(&["query", "awanfs"]);
        assert_eq!(
            query_after.status.code(),
            Some(1060),
            "service should be removed (ERROR_SERVICE_DOES_NOT_EXIST=1060): stdout={} stderr={}",
            String::from_utf8_lossy(&query_after.stdout),
            String::from_utf8_lossy(&query_after.stderr)
        );
        assert!(data_dir.is_dir(), "data directory must remain after uninstall");
        assert!(
            has_volume_files(&data_dir),
            "volume files in {} must remain after uninstall",
            data_dir.display()
        );
    }
}
