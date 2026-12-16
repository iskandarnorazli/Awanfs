//! #533: 20,000-case deterministic property test of the 7 `authz::authorize` security invariants.

use s3_server::authz::{
    authorize, AclGrant, AclGrants, AuthzContext, BucketOwnership, BucketPolicyDecision,
    BucketTarget, Decision, Grantee, ObjectTarget, PolicyMatch, PublicAccessBlock, Reason,
};
use s3_server::iam::{Principal, ROOT_ACCOUNT};
use s3_server::ops::{spec, AclPermission, Operation, TargetKind, OPS};
use std::marker::PhantomData;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        self.0 = x ^ (x >> 31);
        self.0
    }
    fn pick(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }
    fn bool(&mut self) -> bool {
        (self.next() & 1) == 1
    }
}

fn gen_principal(rng: &mut Rng) -> Principal {
    match rng.pick(5) {
        0 => Principal::Root,
        1 => Principal::Anonymous,
        2 => Principal::User {
            account: "acct-a".to_string(),
            name: "alice".to_string(),
            id: "id-a".to_string(),
        },
        3 => Principal::User {
            account: "acct-b".to_string(),
            name: "bob".to_string(),
            id: "id-b".to_string(),
        },
        _ => Principal::User {
            account: ROOT_ACCOUNT.to_string(),
            name: "sub".to_string(),
            id: "id-root-sub".to_string(),
        },
    }
}

fn gen_account(rng: &mut Rng) -> &'static str {
    match rng.pick(3) {
        0 => "acct-a",
        1 => "acct-b",
        _ => "",
    }
}

fn gen_acl(rng: &mut Rng) -> AclGrants {
    let n = rng.pick(5);
    let mut grants = Vec::with_capacity(n);
    for _ in 0..n {
        let grantee = match rng.pick(6) {
            0 => Grantee::CanonicalUser("id-a".to_string()),
            1 => Grantee::CanonicalUser("id-b".to_string()),
            2 => Grantee::CanonicalUser("id-root-sub".to_string()),
            3 => Grantee::CanonicalUser(ROOT_ACCOUNT.to_string()),
            4 => Grantee::AuthenticatedUsers,
            _ => Grantee::AllUsers,
        };
        let permission = match rng.pick(5) {
            0 => AclPermission::Read,
            1 => AclPermission::Write,
            2 => AclPermission::ReadAcp,
            3 => AclPermission::WriteAcp,
            _ => AclPermission::FullControl,
        };
        grants.push(AclGrant { grantee, permission });
    }
    AclGrants { grants }
}

fn strip_public_acls(acl: &AclGrants) -> AclGrants {
    AclGrants {
        grants: acl
            .grants
            .iter()
            .filter(|g| matches!(g.grantee, Grantee::CanonicalUser(_)))
            .cloned()
            .collect(),
    }
}

fn acl_grants_principal(acl: &AclGrants, principal: &Principal) -> bool {
    let pid = principal.canonical_id();
    acl.grants.iter().any(|g| match &g.grantee {
        Grantee::CanonicalUser(id) => pid.is_some_and(|p| p == id),
        Grantee::AuthenticatedUsers => !matches!(principal, Principal::Anonymous),
        Grantee::AllUsers => true,
    })
}

fn norm_owner(s: &str) -> &str {
    if s.is_empty() {
        ROOT_ACCOUNT
    } else {
        s
    }
}

fn op_forbids_acl(op: Operation) -> bool {
    matches!(
        op,
        Operation::GetBucketVersioning
            | Operation::PutBucketVersioning
            | Operation::GetBucketLifecycle
            | Operation::PutBucketLifecycle
            | Operation::DeleteBucketLifecycle
            | Operation::GetBucketCors
            | Operation::PutBucketCors
            | Operation::DeleteBucketCors
            | Operation::GetBucketTagging
            | Operation::PutBucketTagging
            | Operation::DeleteBucketTagging
            | Operation::GetObjectLockConfiguration
            | Operation::PutObjectLockConfiguration
            | Operation::GetObjectRetention
            | Operation::PutObjectRetention
            | Operation::GetObjectLegalHold
            | Operation::PutObjectLegalHold
            | Operation::GetBucketDurability
            | Operation::PutBucketDurability
            | Operation::DeleteBucketDurability
            | Operation::GetBucketPolicy
            | Operation::PutBucketPolicy
            | Operation::DeleteBucketPolicy
            | Operation::GetBucketPolicyStatus
            | Operation::GetBucketOwnershipControls
            | Operation::PutBucketOwnershipControls
            | Operation::DeleteBucketOwnershipControls
            | Operation::GetPublicAccessBlock
            | Operation::PutPublicAccessBlock
            | Operation::DeletePublicAccessBlock
    )
}

#[test]
fn authz_invariants_hold_over_20000_seeded_cases() {
    const SEED: u64 = 0x5330_A072_0002_0000;
    const CASES: usize = 20_000;
    let mut rng = Rng(SEED);

    for case in 0..CASES {
        let principal = gen_principal(&mut rng);
        let op = OPS[rng.pick(OPS.len())].op;
        let has_bucket = rng.bool();
        let has_object = rng.bool();

        let b_owner = gen_account(&mut rng);
        let ownership = match rng.pick(3) {
            0 => BucketOwnership::BucketOwnerEnforced,
            1 => BucketOwnership::BucketOwnerPreferred,
            _ => BucketOwnership::ObjectWriter,
        };
        let pab = PublicAccessBlock {
            block_public_acls: rng.bool(),
            ignore_public_acls: rng.bool(),
            block_public_policy: rng.bool(),
            restrict_public_buckets: rng.bool(),
        };
        let b_pol = BucketPolicyDecision {
            explicit_deny: rng.bool(),
            allow: rng.bool(),
            is_public: rng.bool(),
            conditions_hold: rng.bool(),
        };
        let b_acl = gen_acl(&mut rng);
        let b_target = BucketTarget {
            name: "prop-bkt",
            owner_account: b_owner,
            ownership,
            public_access_block: pab,
            policy: b_pol,
            acl: &b_acl,
        };

        let o_owner = gen_account(&mut rng);
        let o_acl = gen_acl(&mut rng);
        let o_target = ObjectTarget {
            key: "obj",
            owner_account: o_owner,
            acl: &o_acl,
        };

        let identity_policy = match rng.pick(3) {
            0 => PolicyMatch::NoOpinion,
            1 => PolicyMatch::Allow,
            _ => PolicyMatch::ExplicitDeny,
        };
        let ctx = AuthzContext {
            identity_policy,
            _marker: PhantomData,
        };

        let b_opt = has_bucket.then_some(&b_target);
        let o_opt = has_object.then_some(&o_target);

        // 7. Total: never panics.
        let dec = authorize(&principal, op, b_opt, o_opt, &ctx);

        // 1. Explicit deny wins (except Principal::Root on root-owned Get/Put/DeleteBucketPolicy recovery, M12).
        let root_policy_recovery = matches!(principal, Principal::Root)
            && b_opt.is_some_and(|b| norm_owner(b.owner_account) == ROOT_ACCOUNT)
            && matches!(
                op,
                Operation::GetBucketPolicy | Operation::PutBucketPolicy | Operation::DeleteBucketPolicy
            );
        let id_deny =
            matches!(principal, Principal::User { .. }) && identity_policy == PolicyMatch::ExplicitDeny;
        let bkt_deny = b_opt.is_some_and(|b| b.policy.explicit_deny) && !root_policy_recovery;
        if id_deny || bkt_deny {
            assert!(
                !dec.is_allowed(),
                "seed={:#x} case={}: invariant 1 (explicit deny wins) failed for {:?} on {:?}: {:?}",
                SEED,
                case,
                principal,
                op,
                dec
            );
        }

        // 2. Cross-account isolation (for bucket- and object-targeted operations on a bucket).
        if let (Principal::User { account: caller_acct, .. }, Some(b)) = (&principal, b_opt) {
            let sp = spec(op);
            let b_norm = norm_owner(b.owner_account);
            let caller_owns_bkt = caller_acct == b_norm;
            let obj_owned_by_caller = sp.target == TargetKind::Object
                && b.ownership != BucketOwnership::BucketOwnerEnforced
                && o_opt.is_some_and(|o| !o.owner_account.is_empty() && o.owner_account == caller_acct);
            let eff_acl = match sp.target {
                TargetKind::Object => o_opt.map(|o| o.acl).unwrap_or(b.acl),
                _ => b.acl,
            };
            let bkt_pol_allows = b.policy.allow && b.policy.conditions_hold;
            if sp.target != TargetKind::Service
                && !caller_owns_bkt
                && !obj_owned_by_caller
                && !bkt_pol_allows
                && !acl_grants_principal(eff_acl, &principal)
            {
                assert!(
                    !dec.is_allowed(),
                    "seed={:#x} case={}: invariant 2 (cross-account isolation) failed for {:?} on {:?}: {:?}",
                    SEED,
                    case,
                    principal,
                    op,
                    dec
                );
            }
        }

        // 2b. Under ObjectWriter, bucket owner's bucket policy cannot grant access to another
        // account's object (H3).
        if let (Some(b), Some(o)) = (b_opt, o_opt) {
            if spec(op).target == TargetKind::Object
                && b.ownership == BucketOwnership::ObjectWriter
                && !o.owner_account.is_empty()
                && norm_owner(o.owner_account) != norm_owner(b.owner_account)
            {
                assert_ne!(
                    dec,
                    Decision::Allow(Reason::BucketPolicy),
                    "seed={:#x} case={}: invariant 2b (ObjectWriter cross-account bucket policy) failed for {:?} on {:?}",
                    SEED,
                    case,
                    principal,
                    op
                );
            }
        }

        // 3. Anonymous gets only what was granted publicly.
        if matches!(principal, Principal::Anonymous) && dec.is_allowed() {
            assert!(
                matches!(dec, Decision::Allow(Reason::BucketPolicy | Reason::Acl)),
                "seed={:#x} case={}: invariant 3 (anonymous allow reason) failed on {:?}: {:?}",
                SEED,
                case,
                op,
                dec
            );
        }

        // 4. ACLs only where spec(op).acl_permission is Some(_), and never under BucketOwnerEnforced.
        if spec(op).acl_permission.is_none()
            || op_forbids_acl(op)
            || b_opt.is_some_and(|b| b.ownership == BucketOwnership::BucketOwnerEnforced)
        {
            assert_ne!(
                dec.reason(),
                Reason::Acl,
                "seed={:#x} case={}: invariant 4 (ACL reason forbidden) failed on {:?}: {:?}",
                SEED,
                case,
                op,
                dec
            );
        }

        // 5. Ignore and restrict.
        if let Some(b) = b_opt {
            if b.public_access_block.ignore_public_acls && dec == Decision::Allow(Reason::Acl) {
                let b_acl_priv = strip_public_acls(b.acl);
                let o_acl_priv = o_opt.map(|o| strip_public_acls(o.acl));
                let b_priv = BucketTarget {
                    acl: &b_acl_priv,
                    ..b.clone()
                };
                let o_priv = o_opt
                    .zip(o_acl_priv.as_ref())
                    .map(|(o, a)| ObjectTarget { acl: a, ..o.clone() });
                let dec_priv = authorize(&principal, op, Some(&b_priv), o_priv.as_ref(), &ctx);
                assert_eq!(
                    dec_priv,
                    Decision::Allow(Reason::Acl),
                    "seed={:#x} case={}: invariant 5a (ignore_public_acls) failed on {:?}",
                    SEED,
                    case,
                    op
                );
            }
            let caller_owns_bkt = principal.account().is_some_and(|ca| ca == norm_owner(b.owner_account));
            if b.public_access_block.restrict_public_buckets
                && b.policy.is_public
                && !caller_owns_bkt
            {
                assert_ne!(
                    dec,
                    Decision::Allow(Reason::BucketPolicy),
                    "seed={:#x} case={}: invariant 5b (restrict_public_buckets) failed on {:?}",
                    SEED,
                    case,
                    op
                );
            }
        }

        // 6. Monotone in deny.
        if !dec.is_allowed() {
            let dec_id_deny = authorize(
                &principal,
                op,
                b_opt,
                o_opt,
                &AuthzContext {
                    identity_policy: PolicyMatch::ExplicitDeny,
                    _marker: PhantomData,
                },
            );
            assert!(
                !dec_id_deny.is_allowed(),
                "seed={:#x} case={}: invariant 6a (monotone identity deny) failed on {:?}: {:?}",
                SEED,
                case,
                op,
                dec_id_deny
            );
            if let Some(b) = b_opt {
                let mut b_deny = b.clone();
                b_deny.policy.explicit_deny = true;
                let dec_bkt_deny = authorize(&principal, op, Some(&b_deny), o_opt, &ctx);
                assert!(
                    !dec_bkt_deny.is_allowed(),
                    "seed={:#x} case={}: invariant 6b (monotone bucket deny) failed on {:?}: {:?}",
                    SEED,
                    case,
                    op,
                    dec_bkt_deny
                );
            }
        }
    }
}
