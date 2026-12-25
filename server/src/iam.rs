//! Several access keys with policies (#53, owner decisions 12 and 19).
//!
//! Users live in a TOML config file (`--config`, `AWANFS_CONFIG`) that must not be readable by
//! group or others on Unix (it holds secrets: SigV4 needs them in the clear). Each user has an
//! AWS-style policy in a subset of the IAM JSON grammar:
//!
//! ```toml
//! [[users]]
//! name = "reader"
//! access_key = "AKREADER"
//! secret_key = "..."
//! policy = '''{"Statement": [{"Effect": "Allow", "Action": ["s3:GetObject", "s3:ListBucket"],
//!                             "Resource": ["arn:aws:s3:::photos", "arn:aws:s3:::photos/*"]}]}'''
//! ```
//!
//! Effect is Allow or Deny; Action and Resource are strings or lists with `*` and `?`
//! wildcards. An explicit Deny wins, then an Allow, else the request is denied. Statements with
//! Condition, Principal, NotAction or NotResource are refused when the file is loaded, because
//! ignoring them would grant more than written. The file is reloaded when it changes (checked
//! every 60 s) and on SIGHUP (Unix); a reload that fails keeps the users already loaded.
//!
//! A user may also name a client certificate (#360): `client_cert_uri = "spiffe://..."`. A
//! certificate verified against `--client-ca` whose URI SAN equals it exactly authenticates as
//! that user; a URI names at most one user.
//!
//! The same file holds per-bucket settings (#51): `[[buckets]]` with `name` and
//! `compression = "zstd"` or `"none"` (the default).

use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ConfigFile {
    #[serde(default)]
    users: Vec<UserEntry>,
    #[serde(default)]
    buckets: Vec<BucketEntry>,
}

/// Per-bucket settings (#51, owner decision 22): `compression = "zstd"` or `"none"`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BucketEntry {
    name: String,
    #[serde(default)]
    compression: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UserEntry {
    name: String,
    access_key: String,
    secret_key: String,
    policy: String,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    display_name: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    account: Option<String>,
    /// A client certificate's URI SAN (a SPIFFE ID) that authenticates as this user (#360).
    #[serde(default)]
    client_cert_uri: Option<String>,
}

/// Account identifier for the root key and legacy unowned resources.
pub const ROOT_ACCOUNT: &str = "root";

#[derive(Debug, Clone, PartialEq, Eq)]
enum Effect {
    Allow,
    Deny,
}

#[derive(Debug, Clone)]
struct Statement {
    effect: Effect,
    actions: Vec<String>,
    resources: Vec<String>,
}

/// `Debug` never prints `secret` (#501).
#[derive(Clone)]
pub struct User {
    pub name: String,
    pub id: String,
    pub display_name: String,
    pub email: Option<String>,
    pub account: String,
    pub secret: String,
    /// Per-process CSPRNG-salted 256-bit secret tag precomputed once on load/reload (#879).
    secret_tag: [u8; 32],
    /// The client certificate URI SAN mapped to this user, if any (#360).
    pub client_cert_uri: Option<String>,
    statements: Vec<Statement>,
}

impl User {
    /// Precomputed per-process salted secret tag for zero-HMAC `SigV4KeyCache` lookup (#879).
    #[inline]
    pub(crate) fn secret_tag(&self) -> &[u8; 32] {
        &self.secret_tag
    }
}

/// The secret key and its salted tag are wiped when a user is dropped (#501, #642, #879).
impl Drop for User {
    fn drop(&mut self) {
        crate::sse::zeroize_string(&mut self.secret);
        crate::sse::zeroize(&mut self.secret_tag);
    }
}

impl std::fmt::Debug for User {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("User")
            .field("name", &self.name)
            .field("id", &self.id)
            .field("display_name", &self.display_name)
            .field("email", &self.email)
            .field("account", &self.account)
            .field("secret", &"<redacted>")
            .field("client_cert_uri", &self.client_cert_uri)
            .field("statements", &self.statements.len())
            .finish()
    }
}

/// Who signed a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Principal {
    /// Unsigned, accepted because of `--allow-anonymous` (or CORS preflight).
    Anonymous,
    /// The `AWANFS_ACCESS_KEY` pair: root account.
    Root,
    /// A user from the config file, belonging to `account` and limited by its policy.
    User {
        account: String,
        name: String,
        id: String,
    },
}

impl Principal {
    pub fn account(&self) -> Option<&str> {
        match self {
            Principal::Root => Some(ROOT_ACCOUNT),
            Principal::User { account, .. } => Some(account.as_str()),
            Principal::Anonymous => None,
        }
    }

    pub fn canonical_id(&self) -> Option<&str> {
        match self {
            Principal::Root => Some(ROOT_ACCOUNT),
            Principal::User { id, .. } => Some(id.as_str()),
            Principal::Anonymous => None,
        }
    }
}

/// `*` matches any run of characters, `?` one character; everything else is literal.
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut pi, mut ti) = (0, 0);
    let (mut star, mut mark) = (None, 0);
    while ti < t.len() {
        if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Case-insensitive AWS IAM action pattern match (`*` and `?` wildcards).
pub fn action_match(pattern: &str, action: &str) -> bool {
    glob_match(&pattern.to_ascii_lowercase(), &action.to_ascii_lowercase())
}

fn strings(v: &serde_json::Value, field: &str) -> Result<Vec<String>, String> {
    match v {
        serde_json::Value::String(s) => Ok(vec![s.clone()]),
        serde_json::Value::Array(a) => a
            .iter()
            .map(|x| x.as_str().map(String::from).ok_or_else(|| format!("{} must be strings", field)))
            .collect(),
        _ => Err(format!("{} must be a string or a list of strings", field)),
    }
}

fn parse_policy(text: &str) -> Result<Vec<Statement>, String> {
    let doc: serde_json::Value = serde_json::from_str(text).map_err(|e| format!("policy is not JSON: {}", e))?;
    let list = match doc.get("Statement") {
        Some(serde_json::Value::Array(a)) => a.clone(),
        Some(o @ serde_json::Value::Object(_)) => vec![o.clone()],
        _ => return Err("policy has no Statement".into()),
    };
    let mut out = Vec::new();
    for st in list {
        let obj = st.as_object().ok_or("a Statement must be an object")?;
        for unsupported in ["Condition", "Principal", "NotPrincipal", "NotAction", "NotResource"] {
            if obj.contains_key(unsupported) {
                return Err(format!("{} is not supported; it would be ignored and grant more than written", unsupported));
            }
        }
        for k in obj.keys() {
            if !["Sid", "Effect", "Action", "Resource"].contains(&k.as_str()) {
                return Err(format!("unknown statement field {}", k));
            }
        }
        let effect = match obj.get("Effect").and_then(|e| e.as_str()) {
            Some("Allow") => Effect::Allow,
            Some("Deny") => Effect::Deny,
            _ => return Err("Effect must be Allow or Deny".into()),
        };
        let actions = strings(obj.get("Action").ok_or("a Statement needs Action")?, "Action")?;
        let resources = strings(obj.get("Resource").ok_or("a Statement needs Resource")?, "Resource")?;
        out.push(Statement { effect, actions, resources });
    }
    Ok(out)
}

/// The users of one config file, by access key, and its per-bucket settings.
#[derive(Debug, Default)]
pub struct Iam {
    users: HashMap<String, User>,
    by_name: HashMap<String, String>,
    /// Client certificate URI SAN to access key (#360); a URI names at most one user.
    by_cert_uri: HashMap<String, String>,
    compressed: std::collections::HashSet<String>,
}

fn validate_ident_field(user: &str, field: &str, val: &str) -> Result<(), String> {
    if val.contains([':', '\n', '\r']) {
        return Err(format!("user {}: {} contains forbidden character", user, field));
    }
    Ok(())
}

impl Iam {
    /// Whether new objects in `bucket` are compressed (#51).
    pub fn compresses(&self, bucket: &str) -> bool {
        self.compressed.contains(bucket)
    }

    pub fn parse(text: &str) -> Result<Self, String> {
        let file: ConfigFile = toml::from_str(text).map_err(|e| format!("config: {}", e))?;
        let mut users = HashMap::new();
        let mut by_name = HashMap::new();
        let mut by_cert_uri = HashMap::new();
        for u in file.users {
            if u.name.is_empty() {
                return Err("user with empty name".to_string());
            }
            validate_ident_field(&u.name, "name", &u.name)?;
            if u.access_key.is_empty() || u.secret_key.is_empty() {
                return Err(format!("user {}: empty access_key or secret_key", u.name));
            }
            let id = match u.id {
                Some(s) if s.is_empty() => return Err(format!("user {}: empty id", u.name)),
                Some(s) => s,
                None => crate::auth::sha256_hex(u.name.as_bytes()),
            };
            validate_ident_field(&u.name, "id", &id)?;
            let account = match u.account {
                Some(s) if s.is_empty() => return Err(format!("user {}: empty account", u.name)),
                Some(s) => s,
                None => u.name.clone(),
            };
            validate_ident_field(&u.name, "account", &account)?;
            let display_name = u.display_name.filter(|s| !s.is_empty()).unwrap_or_else(|| u.name.clone());
            let email = u.email.filter(|s| !s.is_empty());
            let statements = parse_policy(&u.policy).map_err(|e| format!("user {}: {}", u.name, e))?;
            if let Some(uri) = &u.client_cert_uri {
                if uri.is_empty() || uri.chars().any(|c| c.is_whitespace() || c.is_control()) {
                    return Err(format!("user {}: client_cert_uri must be a URI without spaces", u.name));
                }
                if by_cert_uri.insert(uri.clone(), u.access_key.clone()).is_some() {
                    return Err(format!("client_cert_uri {} is used by two users", uri));
                }
            }
            if by_name.insert(u.name.clone(), u.access_key.clone()).is_some() {
                return Err(format!("user name {} is used twice", u.name));
            }
            let secret_tag = crate::sigv4::compute_secret_tag(&u.secret_key);
            if users
                .insert(
                    u.access_key.clone(),
                    User {
                        name: u.name.clone(),
                        id,
                        display_name,
                        email,
                        account,
                        secret: u.secret_key,
                        secret_tag,
                        client_cert_uri: u.client_cert_uri,
                        statements,
                    },
                )
                .is_some()
            {
                return Err(format!("access key of user {} is used twice", u.name));
            }
        }
        let mut compressed = std::collections::HashSet::new();
        for b in file.buckets {
            match b.compression.as_deref() {
                Some("zstd") => {
                    compressed.insert(b.name);
                }
                None | Some("none") => {}
                Some(other) => return Err(format!("bucket {}: compression must be \"zstd\" or \"none\", not {:?}", b.name, other)),
            }
        }
        Ok(Iam { users, by_name, by_cert_uri, compressed })
    }

    /// Reads a config file; on Unix it must not be readable or writable by group or others.
    /// Opens once and verifies permissions via `fstat` (`File::metadata`) to avoid TOCTOU,
    /// then zeroizes the raw TOML buffer after parsing (#884).
    fn load_with_stamp(path: &Path) -> Result<(Self, crate::sse::FileStamp), String> {
        use std::io::Read as _;
        let mut file = std::fs::File::open(path).map_err(|e| format!("{}: {}", path.display(), e))?;
        let meta = file.metadata().map_err(|e| format!("{}: {}", path.display(), e))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = meta.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(format!(
                    "{} holds secrets and is readable by others (mode {:o}); chmod 600 it",
                    path.display(),
                    mode & 0o777
                ));
            }
        }
        let stamp = crate::sse::FileStamp::from_metadata(&meta);
        let mut text = crate::sse::ZeroizeString(String::new());
        file.read_to_string(&mut text.0)
            .map_err(|e| format!("{}: {}", path.display(), e))?;
        Self::parse(&text.0).map(|iam| (iam, stamp))
    }

    /// Reads a config file; on Unix it must not be readable or writable by group or others.
    pub fn load(path: &Path) -> Result<Self, String> {
        Self::load_with_stamp(path).map(|(iam, _)| iam)
    }

    pub fn user(&self, access_key: &str) -> Option<&User> {
        self.users.get(access_key)
    }

    /// The user a verified client certificate names (#360): the one whose `client_cert_uri`
    /// equals one of the certificate's URI SANs exactly. URIs naming two different users
    /// name nobody.
    pub fn user_by_cert_uris(&self, uris: &[String]) -> Option<&User> {
        let mut found: Option<&String> = None;
        for uri in uris {
            if let Some(ak) = self.by_cert_uri.get(uri) {
                match found {
                    Some(prev) if prev != ak => return None,
                    _ => found = Some(ak),
                }
            }
        }
        found.and_then(|ak| self.users.get(ak))
    }

    pub fn user_by_name(&self, name: &str) -> Option<&User> {
        self.by_name.get(name).and_then(|ak| self.users.get(ak))
    }

    pub fn len(&self) -> usize {
        self.users.len()
    }

    /// Every user, in no particular order (the production profile checks their secrets, #358).
    pub fn users(&self) -> impl Iterator<Item = &User> {
        self.users.values()
    }

    pub fn is_empty(&self) -> bool {
        self.users.is_empty()
    }

    pub fn user_by_id(&self, id: &str) -> Option<&User> {
        self.users.values().find(|u| u.id == id)
    }

    pub fn user_by_email(&self, email: &str) -> Option<&User> {
        self.users
            .values()
            .find(|u| u.email.as_deref().is_some_and(|e| e.eq_ignore_ascii_case(email)))
    }

    pub fn user_by_account(&self, account: &str) -> Option<&User> {
        self.users
            .values()
            .filter(|u| u.account == account)
            .min_by(|a, b| a.id.cmp(&b.id))
    }

    /// Evaluates the identity policy for user `name` on `(action, resource)`.
    pub fn evaluate_user(&self, name: &str, action: &str, resource: &str) -> crate::authz::PolicyMatch {
        let Some(u) = self.user_by_name(name) else {
            return crate::authz::PolicyMatch::NoOpinion;
        };
        let hits = |e: Effect| {
            u.statements.iter().any(|s| {
                s.effect == e
                    && s.actions.iter().any(|a| action_match(a, action))
                    && s.resources.iter().any(|r| glob_match(r, resource))
            })
        };
        if hits(Effect::Deny) {
            crate::authz::PolicyMatch::ExplicitDeny
        } else if hits(Effect::Allow) {
            crate::authz::PolicyMatch::Allow
        } else {
            crate::authz::PolicyMatch::NoOpinion
        }
    }

    /// Pre-check for `DeleteObjects` (`POST /bucket?delete`): Allow if any statement permits
    /// `s3:DeleteObject` or `s3:DeleteObjectVersion` inside `bucket`, ExplicitDeny if a blanket
    /// statement denies both actions on all keys (per-key checks enforce the exact action, C6).
    pub fn may_delete_in_bucket(&self, name: &str, bucket: &str) -> crate::authz::PolicyMatch {
        let Some(u) = self.user_by_name(name) else {
            return crate::authz::PolicyMatch::NoOpinion;
        };
        let bucket_arn = format!("arn:aws:s3:::{}", bucket);
        let key_prefix = format!("arn:aws:s3:::{}/", bucket);
        let probe_key = format!("{}__awanfs_probe__", key_prefix);
        let denies_all_for = |action: &str| {
            u.statements.iter().any(|s| {
                s.effect == Effect::Deny
                    && s.actions.iter().any(|a| action_match(a, action))
                    && s.resources.iter().any(|r| {
                        r == "*"
                            || r == "arn:aws:s3:::*"
                            || r == &format!("{}*", key_prefix)
                            || glob_match(r, &bucket_arn)
                    })
            })
        };
        if denies_all_for("s3:DeleteObject") && denies_all_for("s3:DeleteObjectVersion") {
            return crate::authz::PolicyMatch::ExplicitDeny;
        }
        let any_allow = u.statements.iter().any(|s| {
            s.effect == Effect::Allow
                && s.actions.iter().any(|a| {
                    action_match(a, "s3:DeleteObject") || action_match(a, "s3:DeleteObjectVersion")
                })
                && s.resources.iter().any(|r| {
                    glob_match(r, &probe_key)
                        || glob_match(r, &bucket_arn)
                        || r.starts_with(&key_prefix)
                })
        });
        if any_allow {
            crate::authz::PolicyMatch::Allow
        } else {
            crate::authz::PolicyMatch::NoOpinion
        }
    }

    /// May the user with `access_key` do `action` on `resource`? Deny wins, then Allow, else no.
    pub fn allows(&self, access_key: &str, action: &str, resource: &str) -> bool {
        let Some(u) = self.users.get(access_key) else { return false };
        let hits = |e: Effect| {
            u.statements.iter().any(|s| {
                s.effect == e && s.actions.iter().any(|a| action_match(a, action)) && s.resources.iter().any(|r| glob_match(r, resource))
            })
        };
        !hits(Effect::Deny) && hits(Effect::Allow)
    }
}

/// Process-wide strictly increasing IAM generation counter so swapping a different
/// `ReloadingIam` into `S3ServiceState` also advances the generation and invalidates caches (#858).
static NEXT_IAM_GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_iam_generation() -> u64 {
    NEXT_IAM_GENERATION.fetch_add(1, std::sync::atomic::Ordering::AcqRel)
}

/// The users in force, reloaded from their file when it changes.
pub struct ReloadingIam {
    path: PathBuf,
    current: RwLock<Arc<Iam>>,
    stamp: RwLock<Option<crate::sse::FileStamp>>,
    generation: std::sync::atomic::AtomicU64,
    on_reload_hooks: RwLock<Vec<Arc<dyn Fn() + Send + Sync>>>,
    production_profile: std::sync::atomic::AtomicBool,
    forbid_users: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for ReloadingIam {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReloadingIam")
            .field("path", &self.path)
            .field("generation", &self.generation())
            .field(
                "production_profile",
                &self.production_profile.load(std::sync::atomic::Ordering::Acquire),
            )
            .finish()
    }
}

impl ReloadingIam {
    pub fn open(path: &Path) -> Result<Arc<Self>, String> {
        let (iam, stamp) = Iam::load_with_stamp(path)?;
        Ok(Arc::new(ReloadingIam {
            path: path.to_path_buf(),
            current: RwLock::new(Arc::new(iam)),
            stamp: RwLock::new(Some(stamp)),
            generation: std::sync::atomic::AtomicU64::new(next_iam_generation()),
            on_reload_hooks: RwLock::new(Vec::new()),
            production_profile: std::sync::atomic::AtomicBool::new(false),
            forbid_users: std::sync::atomic::AtomicBool::new(false),
        }))
    }

    /// Monotonically increasing reload generation (strictly increases on every `open()` and `reload()`).
    pub fn generation(&self) -> u64 {
        self.generation.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Registers a callback invoked immediately after every successful `reload()` (e.g. to clear `SigV4KeyCache`, #858).
    pub fn on_reload<F: Fn() + Send + Sync + 'static>(&self, f: F) {
        self.on_reload_hooks
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::new(f));
    }

    /// Enables or disables `--profile production` secret validation on hot-reloads (#855).
    pub fn set_production_profile(&self, enabled: bool) {
        self.production_profile
            .store(enabled, std::sync::atomic::Ordering::Release);
    }

    /// Forbids hot-reloading any `[[users]]` entries when `--allow-anonymous` is active (F45).
    pub fn set_forbid_users(&self, forbid: bool) {
        self.forbid_users
            .store(forbid, std::sync::atomic::Ordering::Release);
    }

    pub fn current(&self) -> Arc<Iam> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn reload(&self) -> Result<(), String> {
        let (iam, stamp) = Iam::load_with_stamp(&self.path)?;
        if self.forbid_users.load(std::sync::atomic::Ordering::Acquire) && !iam.is_empty() {
            return Err("--allow-anonymous forbids loading [[users]] from --config".to_string());
        }
        if self.production_profile.load(std::sync::atomic::Ordering::Acquire) {
            crate::profile::validate_production_user_secrets(
                iam.users().map(|u| (u.name.as_str(), u.secret.as_str())),
            )?;
        }
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(iam);
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = Some(stamp);
        self.generation
            .store(next_iam_generation(), std::sync::atomic::Ordering::Release);
        let hooks: Vec<Arc<dyn Fn() + Send + Sync>> = self
            .on_reload_hooks
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        for hook in hooks {
            hook();
        }
        Ok(())
    }

    pub fn reload_if_changed(&self) -> Result<bool, String> {
        let now = crate::sse::FileStamp::for_path(&self.path);
        if now.is_some() && now == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
            return Ok(false);
        }
        self.reload().map(|_| true)
    }

    /// Checks the file every `every`; on Unix also reloads on SIGHUP.
    pub fn watch(self: &Arc<Self>, every: std::time::Duration) {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            #[cfg(unix)]
            let mut hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();
            loop {
                #[cfg(unix)]
                let forced = match hup.as_mut() {
                    Some(h) => tokio::select! {
                        _ = tokio::time::sleep(every) => false,
                        _ = h.recv() => true,
                    },
                    None => {
                        tokio::time::sleep(every).await;
                        false
                    }
                };
                #[cfg(not(unix))]
                let forced = {
                    tokio::time::sleep(every).await;
                    false
                };
                let r = if forced { me.reload().map(|_| true) } else { me.reload_if_changed() };
                match r {
                    Ok(true) => eprintln!("users reloaded from {}", me.path.display()),
                    Ok(false) => {}
                    Err(e) => eprintln!("users not reloaded, keeping the current ones: {}", e),
                }
            }
        });
    }
}
