#![no_main]
//! Security invariants of `authz::authorize` over arbitrary decoded authorization inputs (#533).
use libfuzzer_sys::fuzz_target;
use s3_server::authz::{
    authorize, AclGrant, AclGrants, AuthzContext, BucketOwnership, BucketPolicyDecision,
    BucketTarget, Decision, Grantee, ObjectTarget, PolicyMatch, PublicAccessBlock, Reason,
};
use s3_server::iam::{Principal, ROOT_ACCOUNT};
use s3_server::ops::{spec, AclPermission, Operation, TargetKind, OPS};
use std::marker::PhantomData;

struct Cursor<'a>(&'a [u8]);
impl<'a> Cursor<'a> {
    fn next_u8(&mut self) -> u8 {
        if let Some((&b, rest)) = self.0.split_first() {
            self.0 = rest;
            b
        } else {
            0
        }
    }
    fn next_bool(&mut self) -> bool {
        (self.next_u8() & 1) == 1
    }
}

fn decode_principal(c: &mut Cursor<'_>) -> Principal {
    match c.next_u8() % 5 {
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

fn decode_account(b: u8) -> &'static str {
    match b % 3 {
        0 => "acct-a",
        1 => "acct-b",
        _ => "",
    }
}

fn decode_acl(c: &mut Cursor<'_>) -> AclGrants {
    let n = (c.next_u8() % 6) as usize;
    let mut grants = Vec::with_capacity(n);
    for _ in 0..n {
        let grantee = match c.next_u8() % 6 {
            0 => Grantee::CanonicalUser("id-a".to_string()),
            1 => Grantee::CanonicalUser("id-b".to_string()),
            2 => Grantee::CanonicalUser("id-root-sub".to_string()),
            3 => Grantee::CanonicalUser(ROOT_ACCOUNT.to_string()),
            4 => Grantee::AuthenticatedUsers,
            _ => Grantee::AllUsers,
        };
        let permission = match c.next_u8() % 5 {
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
    if s.is_empty() { ROOT_ACCOUNT } else { s }
}

fn op_forbids_acl(op: Operation) -> bool {
    matches!(
        op,
        Operation::PutBucketVersioning
            | Operation::PutBucketLifecycle
            | Operation::DeleteBucketLifecycle
            | Operation::PutBucketCors
            | Operation::DeleteBucketCors
            | Operation::PutBucketTagging
            | Operation::DeleteBucketTagging
            | Operation::PutObjectLockConfiguration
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

fuzz_target!(|data: &[u8]| {
    let mut c = Cursor(data);
    let principal = decode_principal(&mut c);
    let op = OPS[(c.next_u8() as usize) % OPS.len()].op;
    let has_bucket = c.next_bool();
    let has_object = c.next_bool();

    let b_owner = decode_account(c.next_u8());
    let ownership = match c.next_u8() % 3 {
        0 => BucketOwnership::BucketOwnerEnforced,
        1 => BucketOwnership::BucketOwnerPreferred,
        _ => BucketOwnership::ObjectWriter,
    };
    let pab = PublicAccessBlock {
        block_public_acls: c.next_bool(),
        ignore_public_acls: c.next_bool(),
        block_public_policy: c.next_bool(),
        restrict_public_buckets: c.next_bool(),
    };
    let b_pol = BucketPolicyDecision {
        explicit_deny: c.next_bool(),
        allow: c.next_bool(),
        is_public: c.next_bool(),
        conditions_hold: c.next_bool(),
    };
    let b_acl = decode_acl(&mut c);
    let b_target = BucketTarget {
        name: "fuzz-bkt",
        owner_account: b_owner,
        ownership,
        public_access_block: pab,
        policy: b_pol,
        acl: &b_acl,
    };

    let o_owner = decode_account(c.next_u8());
    let o_acl = decode_acl(&mut c);
    let o_target = ObjectTarget {
        key: "obj",
        owner_account: o_owner,
        acl: &o_acl,
    };

    let identity_policy = match c.next_u8() % 3 {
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

    // 7. Total: must not panic.
    let dec = authorize(&principal, op, b_opt, o_opt, &ctx);

    // 1. Explicit deny wins (except Root on bucket policy recovery ops).
    let root_policy_recovery = matches!(principal, Principal::Root)
        && b_opt.is_some()
        && matches!(
            op,
            Operation::GetBucketPolicy | Operation::PutBucketPolicy | Operation::DeleteBucketPolicy
        );
    let id_deny =
        matches!(principal, Principal::User { .. }) && identity_policy == PolicyMatch::ExplicitDeny;
    let bkt_deny = b_opt.is_some_and(|b| b.policy.explicit_deny) && !root_policy_recovery;
    if id_deny || bkt_deny {
        assert!(!dec.is_allowed(), "invariant 1 (explicit deny wins) failed: {:?}", dec);
    }

    // 2. Cross-account isolation (bucket- and object-targeted operations).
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
            assert!(!dec.is_allowed(), "invariant 2 (cross-account isolation) failed: {:?}", dec);
        }
    }

    // 3. Anonymous gets only what was granted publicly.
    if matches!(principal, Principal::Anonymous) && dec.is_allowed() {
        assert!(
            matches!(dec, Decision::Allow(Reason::BucketPolicy | Reason::Acl)),
            "invariant 3 (anonymous allow reason) failed: {:?}",
            dec
        );
    }

    // 4. ACLs only where an operation has an ACL permission, and never under BucketOwnerEnforced.
    if spec(op).acl_permission.is_none()
        || op_forbids_acl(op)
        || b_opt.is_some_and(|b| b.ownership == BucketOwnership::BucketOwnerEnforced)
    {
        assert_ne!(dec.reason(), Reason::Acl, "invariant 4 (no ACL allowed) failed: {:?}", dec);
    }

    // 5. Ignore and restrict.
    if let Some(b) = b_opt {
        if b.public_access_block.ignore_public_acls && dec == Decision::Allow(Reason::Acl) {
            let b_acl_priv = strip_public_acls(b.acl);
            let o_acl_priv = o_opt.map(|o| strip_public_acls(o.acl));
            let b_priv = BucketTarget { acl: &b_acl_priv, ..b.clone() };
            let o_priv = o_opt.zip(o_acl_priv.as_ref()).map(|(o, a)| ObjectTarget { acl: a, ..o.clone() });
            let dec_priv = authorize(&principal, op, Some(&b_priv), o_priv.as_ref(), &ctx);
            assert_eq!(dec_priv, Decision::Allow(Reason::Acl), "invariant 5a (ignore_public_acls) failed");
        }
        let caller_owns_bkt = principal.account().is_some_and(|ca| ca == norm_owner(b.owner_account));
        if b.public_access_block.restrict_public_buckets && b.policy.is_public && !caller_owns_bkt {
            assert_ne!(dec, Decision::Allow(Reason::BucketPolicy), "invariant 5b (restrict_public_buckets) failed");
        }
    }

    // 6. Monotone in deny.
    if !dec.is_allowed() {
        let dec_id_deny = authorize(
            &principal,
            op,
            b_opt,
            o_opt,
            &AuthzContext { identity_policy: PolicyMatch::ExplicitDeny, _marker: PhantomData },
        );
        assert!(!dec_id_deny.is_allowed(), "invariant 6a (monotone identity deny) failed: {:?}", dec_id_deny);
        if let Some(b) = b_opt {
            let mut b_deny = b.clone();
            b_deny.policy.explicit_deny = true;
            let dec_bkt_deny = authorize(&principal, op, Some(&b_deny), o_opt, &ctx);
            assert!(!dec_bkt_deny.is_allowed(), "invariant 6b (monotone bucket deny) failed: {:?}", dec_bkt_deny);
        }
    }
});
