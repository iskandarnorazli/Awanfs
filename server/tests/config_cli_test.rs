//! #659: `awanfs init-config` prints a starting config that `awanfs check-config` accepts, and
//! `check-config` reports what the daemon would refuse, opening no data directory and no port.
//! The property test runs both on generated settings and compares them with a model of the
//! startup rules written here, so a rule dropped from `startup::check` fails it.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

const STRONG: &str = "Zq7v1Xb9Lw2Rk8Ty4Hn6Pm3Jc5Gd0Fs2Ae7Ui9Oo";
static N: AtomicU32 = AtomicU32::new(0);

fn tmp(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("awanfs_cfgcli_{}_{}_{}", std::process::id(), N.fetch_add(1, Ordering::SeqCst), name))
}

fn fixture(name: &str) -> String {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tls").join(name);
    if name.contains("key") {
        let dst = tmp(name);
        std::fs::copy(&src, &dst).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dst, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        return dst.to_str().unwrap().to_string();
    }
    src.to_str().unwrap().to_string()
}

/// A config file only its owner can read, as the server requires on Unix.
fn write_config(text: &str) -> PathBuf {
    let p = tmp("awanfs.toml");
    std::fs::write(&p, text).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    p
}

fn awanfs(args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_awanfs"));
    c.args(args);
    for (k, _) in std::env::vars() {
        if k.starts_with("AWANFS_") || k.starts_with("S3_") || k.starts_with("AWAN_S3_") || k == "OTEL_EXPORTER_OTLP_ENDPOINT" {
            c.env_remove(k);
        }
    }
    c.env("AWANFS_LOG", "off");
    for (k, v) in env {
        c.env(k, v);
    }
    c
}

/// `awanfs check-config args...`: (exit code, stdout).
fn check_config(args: &[&str], env: &[(&str, &str)]) -> (Option<i32>, String) {
    let mut all = vec!["check-config"];
    all.extend_from_slice(args);
    let (code, out, _) = run_to_exit(awanfs(&all, env));
    (code, out)
}

/// Runs to exit with stdout and stderr in files: (code, stdout, stderr). On a build without the
/// subcommands the binary starts a server instead; it is killed after 60 s and the code is None.
fn run_to_exit(mut cmd: Command) -> (Option<i32>, String, String) {
    let (o, e) = (tmp("out"), tmp("err"));
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&o).unwrap())
        .stderr(std::fs::File::create(&e).unwrap())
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
    (code, std::fs::read_to_string(&o).unwrap_or_default(), std::fs::read_to_string(&e).unwrap_or_default())
}

/// The settings named by `error:` lines.
fn error_settings(out: &str) -> BTreeSet<String> {
    out.lines().filter_map(|l| l.strip_prefix("error: ")).map(|l| l.split(':').next().unwrap().to_string()).collect()
}

fn init_config(args: &[&str]) -> String {
    let mut all = vec!["init-config"];
    all.extend_from_slice(args);
    let (code, out, err) = run_to_exit(awanfs(&all, &[]));
    assert_eq!(code, Some(0), "init-config: {}", err);
    out
}

/// Starts the daemon: Ok(()) once it says it is listening (then it is killed), Err(stderr) when
/// it exits with 2. A start that does neither within 60 s fails the test.
fn daemon(args: &[&str], env: &[(&str, &str)]) -> Result<(), String> {
    let log = tmp("stderr.log");
    let mut child = awanfs(args, env)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut line = String::new();
    let mut started = false;
    while Instant::now() < deadline {
        line.clear();
        if out.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        if line.contains("listening on") {
            started = true;
            break;
        }
    }
    if started {
        let _ = child.kill();
        let _ = child.wait();
        return Ok(());
    }
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "the daemon neither started nor exited: {:?}", args);
        std::thread::sleep(Duration::from_millis(20));
    };
    let err = std::fs::read_to_string(&log).unwrap_or_default();
    assert_eq!(status.code(), Some(2), "a refused start exits 2: {:?}\n{}", args, err);
    Err(err)
}

#[test]
fn init_config_output_passes_check_config_and_loads() {
    let text = init_config(&[]);
    let iam = s3_server::iam::Iam::parse(&text).unwrap_or_else(|e| panic!("{}\n{}", e, text));
    assert_eq!(iam.len(), 1);
    let admin = iam.user_by_name("admin").expect("one administrator");
    assert!(admin.secret.len() >= s3_server::profile::MIN_SECRET_LEN, "a 32-byte secret, base64: {}", admin.secret.len());
    assert_eq!(admin.secret.len(), 44, "32 bytes in base64");
    let access_key = text.lines().find_map(|l| l.strip_prefix("access_key = \"")).unwrap().trim_end_matches('"');
    assert!(access_key.starts_with("AK") && access_key.len() == 20, "{}", access_key);
    assert!(iam.allows(access_key, "s3:PutObject", "arn:aws:s3:::any-bucket/key"));
    assert!(text.contains("# memory-budget: --memory-budget, AWANFS_MEMORY_BUDGET"), "settings come from the registry");

    let again = init_config(&[]);
    assert_ne!(again, text, "the keys are random");

    let p = write_config(&text);
    let (code, out) = check_config(&["--config", p.to_str().unwrap()], &[]);
    assert_eq!(code, Some(0), "{}", out);

    let prod = init_config(&["--profile", "production"]);
    let p = write_config(&prod);
    let data_dir = p.parent().unwrap().join("prod-data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let (cert, key) = (fixture("cert.pem"), fixture("key.pem"));
    let (code, out) = check_config(
        &[
            "--config",
            p.to_str().unwrap(),
            "--profile",
            "production",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--cert",
            &cert,
            "--key",
            &key,
        ],
        &[],
    );
    assert_eq!(code, Some(0), "{}", out);
}

#[test]
fn check_config_refuses_invalid_toml() {
    let p = write_config("[[users]\nname = ");
    let (code, out) = check_config(&["--config", p.to_str().unwrap()], &[]);
    assert_eq!(code, Some(2), "{}", out);
    assert!(out.contains("error: config: cannot load the config"), "{}", out);
}

#[test]
fn check_config_refuses_an_unknown_key() {
    let p = write_config(&format!(
        "[[users]]\nname = \"a\"\naccess_key = \"AKA\"\nsecret_key = \"{}\"\npolicy = '{{\"Statement\": []}}'\ncolour = \"blue\"\n",
        STRONG
    ));
    let (code, out) = check_config(&["--config", p.to_str().unwrap()], &[]);
    assert_eq!(code, Some(2), "{}", out);
    assert!(out.contains("error: config: ") && out.contains("colour"), "{}", out);
}

#[test]
fn check_config_refuses_a_weak_secret_in_production() {
    let (cert, key) = (fixture("cert.pem"), fixture("key.pem"));
    let (code, out) = check_config(
        &["--profile", "production", "--cert", &cert, "--key", &key],
        &[("AWANFS_ACCESS_KEY", "ak"), ("AWANFS_SECRET_KEY", "short")],
    );
    assert_eq!(code, Some(2), "{}", out);
    assert!(out.contains("error: profile: --profile production: AWANFS_SECRET_KEY's secret key is 5 bytes"), "{}", out);
}

#[test]
fn check_config_refuses_production_without_tls() {
    let (code, out) = check_config(&["--profile", "production"], &[("AWANFS_ACCESS_KEY", "ak"), ("AWANFS_SECRET_KEY", STRONG)]);
    assert_eq!(code, Some(2), "{}", out);
    assert!(out.contains("error: profile: --profile production: TLS is off"), "{}", out);
}

#[test]
fn check_config_accepts_the_example_config() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("../deploy/awanfs.example.toml");
    let p = write_config(&std::fs::read_to_string(example).unwrap());
    let (code, out) = check_config(&["--config", p.to_str().unwrap()], &[]);
    assert_eq!(code, Some(0), "{}", out);
    assert!(out.contains("the server would start"), "{}", out);
}

#[test]
fn check_config_opens_no_data_directory_and_no_port() {
    let dir = tmp("data").join("never-created");
    // A port already taken: the daemon could not bind it, check-config never tries.
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = held.local_addr().unwrap().port().to_string();
    let (code, out) = check_config(
        &["--data-dir", dir.to_str().unwrap(), "--port", &port, "--admin-listen", &format!("127.0.0.1:{}", port)],
        &[("AWANFS_ACCESS_KEY", "ak"), ("AWANFS_SECRET_KEY", STRONG)],
    );
    assert_eq!(code, Some(0), "{}", out);
    assert!(!dir.exists() && !dir.parent().unwrap().exists(), "check-config created {}", dir.display());
}

/// xorshift64*: the cases are the same on every run.
struct Rng(u64);
impl Rng {
    fn pick(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % n
    }
}

/// The startup rules as the issues that made them state them (#130, #358, #30, #361, #631 and
/// each flag's own), applied to one generated case: the settings an error names.
#[test]
fn check_config_and_the_daemon_agree_with_the_rules_on_generated_settings() {
    let (cert, key) = (fixture("cert.pem"), fixture("key.pem"));
    let mut rng = Rng(0x659_0659_0659);
    let cases = 40;
    for case in 0..cases {
        let creds = rng.pick(3); // none, strong, weak
        let anonymous = rng.pick(2) == 1;
        let config = rng.pick(4); // none, users (strong), users (weak), broken
        let durability = ["group", "fast", "sometimes"][rng.pick(3)];
        let profile = ["default", "production", "prod"][rng.pick(3)];
        let tls = rng.pick(3); // none, cert and key, cert only
        let listen = ["127.0.0.1", "0.0.0.0", "not-an-ip"][rng.pick(3)];
        let admin = [None, Some("127.0.0.1:0"), Some("nowhere")][rng.pick(3)];
        let ownership = [None, Some("ObjectWriter"), Some("Everyone")][rng.pick(3)];
        let max_conn = [None, Some("8"), Some("many")][rng.pick(3)];
        let reclaim = [None, Some("1h"), Some("soon")][rng.pick(3)];

        let mut args: Vec<String> = vec!["--port".into(), "0".into(), "--durability".into(), durability.into()];
        args.extend(["--profile".into(), profile.into(), "--listen".into(), listen.into()]);
        let mut env: Vec<(&str, &str)> = Vec::new();
        match creds {
            1 => env.extend([("AWANFS_ACCESS_KEY", "ak"), ("AWANFS_SECRET_KEY", STRONG)]),
            2 => env.extend([("AWANFS_ACCESS_KEY", "ak"), ("AWANFS_SECRET_KEY", "short")]),
            _ => {}
        }
        if anonymous {
            args.push("--allow-anonymous".into());
        }
        let user = |secret: &str| {
            format!(
                "[[users]]\nname = \"u\"\naccess_key = \"AKU{}\"\nsecret_key = \"{}\"\npolicy = '{{\"Statement\": []}}'\n",
                case, secret
            )
        };
        match config {
            1 => args.extend(["--config".into(), write_config(&user(STRONG)).to_str().unwrap().into()]),
            2 => args.extend(["--config".into(), write_config(&user("weak")).to_str().unwrap().into()]),
            3 => args.extend(["--config".into(), write_config("[[users]\n").to_str().unwrap().into()]),
            _ => {}
        }
        match tls {
            1 => args.extend(["--cert".into(), cert.clone(), "--key".into(), key.clone()]),
            2 => args.extend(["--cert".into(), cert.clone()]),
            _ => {}
        }
        for (flag, v) in [
            ("--admin-listen", admin),
            ("--default-bucket-ownership", ownership),
            ("--max-connections", max_conn),
            ("--reclaim-within", reclaim),
        ] {
            if let Some(v) = v {
                args.extend([flag.into(), v.into()]);
            }
        }

        // The model.
        let mut want = BTreeSet::new();
        let has_users = config == 1 || config == 2;
        if config == 3 {
            want.insert("config");
        }
        if has_users && anonymous {
            want.insert("allow-anonymous");
        }
        if creds == 0 && !has_users && !anonymous && config != 3 {
            want.insert("root-credentials");
        }
        if durability == "sometimes" {
            want.insert("durability");
        }
        if listen == "not-an-ip" {
            want.insert("listen");
        }
        if admin == Some("nowhere") {
            want.insert("admin-listen");
        }
        if ownership == Some("Everyone") {
            want.insert("default-bucket-ownership");
        }
        if max_conn == Some("many") {
            want.insert("max-connections");
        }
        if reclaim == Some("soon") {
            want.insert("reclaim-within");
        }
        if tls == 2 {
            want.insert("tls-key");
        }
        if profile == "prod" {
            want.insert("profile");
        }
        if profile == "production" {
            let tls_on = tls != 0;
            let unsafe_prod = anonymous || !tls_on || creds == 2 || config == 2 || durability == "fast";
            if unsafe_prod {
                want.insert("profile");
            }
        }
        let want: BTreeSet<String> = want.into_iter().map(String::from).collect();

        let argv: Vec<&str> = args.iter().map(String::as_str).collect();
        let (code, out) = check_config(&argv, &env);
        let got = error_settings(&out);
        assert_eq!(
            got, want,
            "case {}: check-config named other settings than the rules\nargs {:?} env {:?}\n{}",
            case, argv, env, out
        );
        assert_eq!(code, Some(if want.is_empty() { 0 } else { 2 }), "case {}: {}", case, out);

        match daemon(&argv, &env) {
            Ok(()) => assert!(want.is_empty(), "case {}: the daemon started, the rules refuse {:?}: {:?}", case, want, argv),
            Err(stderr) => {
                assert!(!want.is_empty(), "case {}: the daemon refused, the rules allow: {:?}\n{}", case, argv, stderr);
                for line in out.lines().filter_map(|l| l.strip_prefix("error: ")) {
                    let message = line.split_once(": ").unwrap().1;
                    assert!(stderr.contains(message), "case {}: the daemon did not say {:?}\n{}", case, message, stderr);
                }
            }
        }
    }
}
