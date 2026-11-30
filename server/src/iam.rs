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
//! The same file holds per-bucket settings (#51): `[[buckets]]` with `name` and
//! `compression = "zstd"` or `"none"` (the default).

use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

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

#[derive(Debug, Clone)]
pub struct User {
    pub name: String,
    pub id: String,
    pub display_name: String,
    pub email: Option<String>,
    pub account: String,
    pub secret: String,
    statements: Vec<Statement>,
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
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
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
            if by_name.insert(u.name.clone(), u.access_key.clone()).is_some() {
                return Err(format!("user name {} is used twice", u.name));
            }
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
        Ok(Iam { users, by_name, compressed })
    }

    /// Reads a config file; on Unix it must not be readable or writable by group or others.
    pub fn load(path: &Path) -> Result<Self, String> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path).map_err(|e| format!("{}: {}", path.display(), e))?.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(format!("{} holds secrets and is readable by others (mode {:o}); chmod 600 it", path.display(), mode & 0o777));
            }
        }
        let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {}", path.display(), e))?;
        Self::parse(&text)
    }

    pub fn user(&self, access_key: &str) -> Option<&User> {
        self.users.get(access_key)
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
    /// `s3:DeleteObject` inside `bucket`, ExplicitDeny if a blanket statement denies all keys.
    pub fn may_delete_in_bucket(&self, name: &str, bucket: &str) -> crate::authz::PolicyMatch {
        let Some(u) = self.user_by_name(name) else {
            return crate::authz::PolicyMatch::NoOpinion;
        };
        let bucket_arn = format!("arn:aws:s3:::{}", bucket);
        let key_prefix = format!("arn:aws:s3:::{}/", bucket);
        let probe_key = format!("{}__awanfs_probe__", key_prefix);
        let blanket_deny = u.statements.iter().any(|s| {
            s.effect == Effect::Deny
                && s.actions.iter().any(|a| action_match(a, "s3:DeleteObject"))
                && s.resources.iter().any(|r| {
                    r == "*"
                        || r == "arn:aws:s3:::*"
                        || r == &format!("{}*", key_prefix)
                        || glob_match(r, &bucket_arn)
                })
        });
        if blanket_deny {
            return crate::authz::PolicyMatch::ExplicitDeny;
        }
        let any_allow = u.statements.iter().any(|s| {
            s.effect == Effect::Allow
                && s.actions.iter().any(|a| action_match(a, "s3:DeleteObject"))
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

/// The users in force, reloaded from their file when it changes.
#[derive(Debug)]
pub struct ReloadingIam {
    path: PathBuf,
    current: RwLock<Arc<Iam>>,
    stamp: RwLock<Option<SystemTime>>,
}

impl ReloadingIam {
    pub fn open(path: &Path) -> Result<Arc<Self>, String> {
        let iam = Iam::load(path)?;
        Ok(Arc::new(ReloadingIam {
            path: path.to_path_buf(),
            current: RwLock::new(Arc::new(iam)),
            stamp: RwLock::new(std::fs::metadata(path).and_then(|m| m.modified()).ok()),
        }))
    }

    pub fn current(&self) -> Arc<Iam> {
        Arc::clone(&self.current.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn reload(&self) -> Result<(), String> {
        let iam = Iam::load(&self.path)?;
        *self.current.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(iam);
        *self.stamp.write().unwrap_or_else(|e| e.into_inner()) = std::fs::metadata(&self.path).and_then(|m| m.modified()).ok();
        Ok(())
    }

    fn reload_if_changed(&self) -> Result<bool, String> {
        let now = std::fs::metadata(&self.path).and_then(|m| m.modified()).ok();
        if now == *self.stamp.read().unwrap_or_else(|e| e.into_inner()) {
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

/// The IAM actions and resources a request needs, AWS names (`s3:GetObject` on
/// `arn:aws:s3:::bucket/key`). DeleteObjects is checked per key in its handler.
pub fn requirements(method: &str, bucket: Option<&str>, key: Option<&str>, query: &str, copy_source: Option<&str>) -> Vec<(&'static str, String)> {
    let has = |k: &str| query.split('&').any(|p| p == k || p.starts_with(&format!("{}=", k)));
    let arn_b = |b: &str| format!("arn:aws:s3:::{}", b);
    let arn_o = |b: &str, k: &str| format!("arn:aws:s3:::{}/{}", b, k);
    match (bucket, key) {
        (None, _) => vec![("s3:ListAllMyBuckets", "arn:aws:s3:::*".to_string())],
        (Some(b), None) => {
            let action = match method {
                "PUT" if has("lifecycle") => "s3:PutLifecycleConfiguration",
                "DELETE" if has("lifecycle") => "s3:PutLifecycleConfiguration",
                "GET" if has("lifecycle") => "s3:GetLifecycleConfiguration",
                "GET" if has("object-lock") => "s3:GetBucketObjectLockConfiguration",
                "PUT" if has("object-lock") => "s3:PutBucketObjectLockConfiguration",
                "GET" if has("policy") => "s3:GetBucketPolicy",
                "PUT" if has("policy") => "s3:PutBucketPolicy",
                "DELETE" if has("policy") => "s3:DeleteBucketPolicy",
                "GET" if has("policyStatus") => "s3:GetBucketPolicyStatus",
                "GET" if has("acl") => "s3:GetBucketAcl",
                "PUT" if has("acl") => "s3:PutBucketAcl",
                "GET" if has("ownershipControls") => "s3:GetBucketOwnershipControls",
                "PUT" if has("ownershipControls") => "s3:PutBucketOwnershipControls",
                "DELETE" if has("ownershipControls") => "s3:DeleteBucketOwnershipControls",
                "GET" if has("publicAccessBlock") => "s3:GetBucketPublicAccessBlock",
                "PUT" if has("publicAccessBlock") => "s3:PutBucketPublicAccessBlock",
                "DELETE" if has("publicAccessBlock") => "s3:DeleteBucketPublicAccessBlock",
                "GET" if has("uploads") => "s3:ListBucketMultipartUploads",
                "POST" if has("delete") => return vec![],
                "PUT" => "s3:CreateBucket",
                "DELETE" => "s3:DeleteBucket",
                "GET" | "HEAD" => "s3:ListBucket",
                _ => "s3:Unsupported",
            };
            vec![(action, arn_b(b))]
        }
        (Some(b), Some(k)) => {
            let action = match method {
                "GET" if has("uploadId") => "s3:ListMultipartUploadParts",
                "DELETE" if has("uploadId") => "s3:AbortMultipartUpload",
                "GET" if has("tagging") => "s3:GetObjectTagging",
                "PUT" if has("tagging") => "s3:PutObjectTagging",
                "DELETE" if has("tagging") => "s3:DeleteObjectTagging",
                "GET" if has("retention") => "s3:GetObjectRetention",
                "PUT" if has("retention") => "s3:PutObjectRetention",
                "GET" if has("legal-hold") => "s3:GetObjectLegalHold",
                "PUT" if has("legal-hold") => "s3:PutObjectLegalHold",
                "GET" if has("acl") => "s3:GetObjectAcl",
                "PUT" if has("acl") => "s3:PutObjectAcl",
                "PUT" | "POST" => "s3:PutObject",
                "GET" | "HEAD" => "s3:GetObject",
                "DELETE" => "s3:DeleteObject",
                _ => "s3:Unsupported",
            };
            let mut out = vec![(action, arn_o(b, k))];
            if method == "PUT" {
                if let Some(src) = copy_source {
                    let src = crate::s3_api::percent_decode_path(src.split('?').next().unwrap_or(src));
                    out.push(("s3:GetObject", format!("arn:aws:s3:::{}", src.trim_start_matches('/'))));
                }
            }
            out
        }
    }
}
