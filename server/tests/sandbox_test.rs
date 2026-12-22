//! #632: `--sandbox` on Linux. A sandboxed server serves S3 and reloads renamed files; the
//! sandbox refuses files and syscalls outside its rules; the running binary carries the
//! seccomp filter; off Linux the flag is refused.

use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    let dir = std::env::temp_dir().join(format!("awanfs_sandbox_{}_{}_{}", name, std::process::id(), nanos));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn awanfs() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    for v in ["AWANFS_SANDBOX", "S3_DATA_DIR", "AWAN_S3_DATA_DIR", "OTEL_EXPORTER_OTLP_ENDPOINT", "AWANFS_TLS_CERT", "AWANFS_TLS_KEY", "AWANFS_CONFIG"] {
        c.env_remove(v);
    }
    c.env("AWANFS_LOG", "off");
    c
}

#[cfg(not(target_os = "linux"))]
#[test]
fn sandbox_flag_is_refused_off_linux() {
    let d = temp_dir("off");
    let out = awanfs().args(["--port", "0", "--allow-anonymous", "--sandbox", "--data-dir", d.to_str().unwrap()]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--sandbox is only available on Linux"));
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::path::Path;
    use std::process::Child;
    use std::time::Duration;

    fn tls_fixture(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls").join(name)
    }

    /// A running sandboxed server and the port it printed.
    struct Server {
        child: Child,
        port: u16,
        stderr: PathBuf,
    }

    impl Server {
        /// What the server wrote on stderr so far (a file, never an unread pipe).
        fn stderr(&self) -> String {
            std::fs::read_to_string(&self.stderr).unwrap_or_default()
        }
    }

    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn start(args: &[&str]) -> Server {
        let logs = temp_dir("logs");
        let (out, stderr) = (logs.join("server.out"), logs.join("server.err"));
        let mut child = awanfs()
            .args(["--port", "0", "--sandbox"])
            .args(args)
            .stdout(std::fs::File::create(&out).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap();
        let mut port = None;
        for _ in 0..200 {
            let text = std::fs::read_to_string(&out).unwrap_or_default();
            if let Some(rest) = text.split("listening on ").nth(1) {
                port = rest.split(' ').next().and_then(|u| u.rsplit(':').next()).and_then(|p| p.parse().ok());
                break;
            }
            if let Ok(Some(_)) = child.try_wait() {
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let Some(port) = port else {
            let _ = child.kill();
            let status = child.wait();
            panic!("the sandboxed server did not start: {:?}\n{}", status, std::fs::read_to_string(&stderr).unwrap_or_default());
        };
        Server { child, port, stderr }
    }

    const CHILD_ENV: &str = "AWANFS_SANDBOX_TEST_CHILD";

    /// Run in a child process (this test binary again, with CHILD_ENV set): apply the sandbox,
    /// try each refused thing and one allowed read, and print one line per result.
    fn sandboxed_child(data: &Path) {
        let plan = s3_server::sandbox::Plan { data_dir: data.to_path_buf(), ..Default::default() };
        s3_server::sandbox::apply(&plan).unwrap();
        let errno = |r: std::io::Result<()>| match r {
            Ok(()) => "ok".to_string(),
            Err(e) => format!("errno {}", e.raw_os_error().unwrap_or(-1)),
        };
        println!("passwd: {}", errno(std::fs::File::open("/etc/passwd").map(|_| ())));
        println!("execve: {}", errno(Command::new("/bin/true").status().map(|_| ())));
        let r = unsafe { libc::unshare(libc::CLONE_NEWUSER) };
        println!("unshare: {}", if r == 0 { "ok".to_string() } else { format!("errno {}", std::io::Error::last_os_error().raw_os_error().unwrap_or(-1)) });
        println!("data: {}", errno(std::fs::read(data.join("inside.txt")).map(|_| ())));
    }

    #[test]
    fn sandbox_refuses_files_and_syscalls_outside_its_rules() {
        if let Ok(data) = std::env::var(CHILD_ENV) {
            sandboxed_child(Path::new(&data));
            return;
        }
        let data = temp_dir("child");
        std::fs::write(data.join("inside.txt"), b"allowed").unwrap();
        let out = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "linux::sandbox_refuses_files_and_syscalls_outside_its_rules", "--nocapture", "--test-threads", "1"])
            .env(CHILD_ENV, &data)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&out.stdout);
        let line = |k: &str| text.lines().find_map(|l| l.find(k).map(|i| l[i..].to_string())).unwrap_or_else(|| format!("{} missing in:\n{}\n{}", k, text, String::from_utf8_lossy(&out.stderr)));
        assert_eq!(line("passwd:"), format!("passwd: errno {}", libc::EACCES));
        assert_eq!(line("execve:"), format!("execve: errno {}", libc::EPERM));
        assert_eq!(line("unshare:"), format!("unshare: errno {}", libc::EPERM));
        assert_eq!(line("data:"), "data: ok");
    }

    #[test]
    fn sandbox_needs_a_data_dir_and_refuses_otlp() {
        let out = awanfs().args(["--port", "0", "--allow-anonymous", "--sandbox"]).output().unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("--sandbox needs --data-dir"));
        let d = temp_dir("otlp");
        let out = awanfs()
            .args(["--port", "0", "--allow-anonymous", "--sandbox", "--data-dir", d.to_str().unwrap(), "--otlp-endpoint", "http://127.0.0.1:4318"])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("--otlp-endpoint"));
    }

    #[tokio::test]
    async fn sandboxed_server_serves_put_get_delete() {
        let d = temp_dir("serve");
        let s = start(&["--allow-anonymous", "--data-dir", d.to_str().unwrap()]);
        let url = format!("http://127.0.0.1:{}", s.port);
        let c = reqwest::Client::new();
        assert_eq!(c.put(format!("{}/sandbox-bkt", url)).send().await.unwrap().status(), 200);
        assert_eq!(c.put(format!("{}/sandbox-bkt/k", url)).body("inside the sandbox").send().await.unwrap().status(), 200);
        assert_eq!(c.get(format!("{}/sandbox-bkt/k", url)).send().await.unwrap().text().await.unwrap(), "inside the sandbox");
        assert_eq!(c.delete(format!("{}/sandbox-bkt/k", url)).send().await.unwrap().status(), 204);
        assert_eq!(c.get(format!("{}/sandbox-bkt/k", url)).send().await.unwrap().status(), 404);
    }

    #[test]
    fn sandboxed_binary_has_seccomp_and_no_new_privs() {
        let d = temp_dir("status");
        let s = start(&["--allow-anonymous", "--data-dir", d.to_str().unwrap()]);
        let status = std::fs::read_to_string(format!("/proc/{}/status", s.child.id())).unwrap();
        assert!(status.contains("Seccomp:\t2"), "{}", status);
        assert!(status.contains("NoNewPrivs:\t1"), "{}", status);
    }

    fn sighup(s: &Server) {
        assert_eq!(unsafe { libc::kill(s.child.id() as i32, libc::SIGHUP) }, 0);
    }

    async fn poll(mut ok: impl FnMut() -> std::pin::Pin<Box<dyn std::future::Future<Output = bool>>>) -> bool {
        for _ in 0..50 {
            if ok().await {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        false
    }

    #[tokio::test]
    async fn sandboxed_server_reloads_a_renamed_certificate() {
        let (d, tls) = (temp_dir("cert-data"), temp_dir("cert-files"));
        let (cp, kp) = (tls.join("cert.pem"), tls.join("key.pem"));
        std::fs::copy(tls_fixture("cert.pem"), &cp).unwrap();
        std::fs::copy(tls_fixture("key.pem"), &kp).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&kp, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let s = start(&["--allow-anonymous", "--data-dir", d.to_str().unwrap(), "--cert", cp.to_str().unwrap(), "--key", kp.to_str().unwrap()]);
        let url = format!("https://localhost:{}/", s.port);
        let trusting = |name: &str| {
            let pem = std::fs::read(tls_fixture(name)).unwrap();
            reqwest::Client::builder().add_root_certificate(reqwest::Certificate::from_pem(&pem).unwrap()).build().unwrap()
        };
        assert!(trusting("cert.pem").get(&url).send().await.is_ok());
        // Replace both files by rename, as certbot and Kubernetes secrets do: new inodes.
        std::fs::copy(tls_fixture("cert2.pem"), tls.join("cert.new")).unwrap();
        let key_new = tls.join("key.new");
        std::fs::copy(tls_fixture("key2.pem"), &key_new).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&key_new, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        std::fs::rename(&key_new, &kp).unwrap();
        std::fs::rename(tls.join("cert.new"), &cp).unwrap();
        sighup(&s);
        let c2 = trusting("cert2.pem");
        let u = url.clone();
        assert!(
            poll(|| { let (c, u) = (c2.clone(), u.clone()); Box::pin(async move { c.get(&u).send().await.is_ok() }) }).await,
            "the renamed certificate is not served; server stderr:\n{}",
            s.stderr()
        );
    }

    #[tokio::test]
    async fn sandboxed_server_reloads_a_renamed_config() {
        let (d, cfg_dir) = (temp_dir("cfg-data"), temp_dir("cfg-files"));
        let cfg = cfg_dir.join("awanfs.toml");
        let write = |p: &Path, bucket: &str| {
            std::fs::write(p, format!("[[buckets]]\nname = \"{}\"\ncompression = \"zstd\"\n", bucket)).unwrap();
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o600)).unwrap();
        };
        write(&cfg, "before");
        let s = start(&["--allow-anonymous", "--data-dir", d.to_str().unwrap(), "--config", cfg.to_str().unwrap()]);
        let new = cfg_dir.join("awanfs.new");
        write(&new, "after");
        std::fs::rename(&new, &cfg).unwrap();
        sighup(&s);
        let reloaded = format!("users reloaded from {}", cfg.display());
        assert!(
            poll(|| { let (t, r) = (s.stderr(), reloaded.clone()); Box::pin(async move { t.contains(&r) }) }).await,
            "the renamed config was not reloaded; server stderr:\n{}",
            s.stderr()
        );
        assert!(!s.stderr().contains("not reloaded"), "{}", s.stderr());
    }
}
