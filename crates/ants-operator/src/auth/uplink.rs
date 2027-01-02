//! A leaf node's uplink credentials: issued for the machine's ants and humans, checked, extended to an ant added and
//! shrunk to one removed, with the store account credentials of the leaf's second uplink and, of a self-hosted colony,
//! the system account credentials of its third.

use std::path::{Path, PathBuf};

use ants_daemon::secrets::creds::{Finding, Kind as CredsKind};
use ants_proto::{JsDomain, LeafRole, Machine, Permissions, Role, UserId};
use anyhow::{Context as _, Result, bail};
use nkeys::KeyPair;
use serde_json::{Value, json};

use super::claims::{Claims, now, user_jwt, verified_body};
use super::files::{creds, load, seed, write_secret};
use super::issuing::webhook_permissions;
use super::short_lived::signer_permissions;
use super::{
    ACCOUNT_SEED, MAX_CONTROL_LINE, MAX_UPLINK_JWT, STORE_SEED, SYSTEM_SEED, assistants, check_not_reserved, leaf_role,
    members,
};
use crate::credentials::issued::{self, Issued, Kind};
use crate::credentials::push;
use crate::credentials::revoke;
use crate::node::members::Members;

#[cfg(test)]
pub fn issue_leaf(
    dir: &Path,
    machine: &Machine,
    members: &[(UserId, Role)],
    webhooks: &[UserId],
    approver: crate::node::members::EnrollApprover,
    js_domain: Option<&JsDomain>,
    out: &Path,
) -> Result<()> {
    issue_leaf_for(dir, machine, &Members::new(members, webhooks, approver), js_domain, out)
}

/// Issue the uplink user of `machine`'s leaf node and write its `.creds` file to `out`. It may carry only what
/// `members`, ants and humans each in its role ([`members`]), an ant the registry makes a human's assistant as one
/// (`assistants`), may do and the sourcing of the machine's outbox
/// ([`Permissions::for_leaf`]), plus what the credentials of `webhooks` allow, for an `ants webhook serve` on the
/// machine (`webhook_permissions`), what a forge on that leaf needs, what a keeper on it needs ([`Permissions::for_keeper`], without the buckets held in
/// memory), and what `ants enroll` and `ants signer` on the machine
/// need ([`Permissions::for_enroll_approver`], [`Permissions::for_account_holder`]), and connect
/// only as a leaf node, not as a client. Also writes the store account credentials of the leaf's second uplink beside them
/// ([`leaf_store_creds`]), and the system account credentials of its third ([`leaf_system_creds`]), both recorded and
/// revoked with them under the same name and with the same lifetime. A colony on a shared cluster ([`holds_operator`]
/// is false) has no system account of the hub's to join: it gets the leaf node's trust file instead
/// ([`write_leaf_server_conf`]).
///
/// [`holds_operator`]: super::holds_operator
/// [`write_leaf_server_conf`]: super::write_leaf_server_conf
///
/// nats-server applies a leaf user's permissions from the leaf's side, as for a client: publish limits what the leaf
/// sends to the hub, subscribe what the hub sends to the leaf (the hub swaps them internally).
pub fn issue_leaf_for(
    dir: &Path,
    machine: &Machine,
    members: &Members,
    js_domain: Option<&JsDomain>,
    out: &Path,
) -> Result<()> {
    super::spec::check_colony(dir)?;
    let roles = members.roles();
    if roles.is_empty() && members.webhooks.is_empty() && !members.forge && !members.keeper {
        bail!("a leaf node needs at least one ant, human, webhook, forge or keeper");
    }
    roles.iter().map(|(member, _)| member).chain(&members.webhooks).try_for_each(check_not_reserved)?;
    if js_domain.is_some_and(|domain| domain.as_str() == machine.as_str()) {
        bail!("machine {machine} would take the hub's JetStream domain; name it otherwise");
    }
    let account = load(&dir.join(ACCOUNT_SEED))?;
    let user = KeyPair::new_user();
    let assistants = assistants(dir)?;
    let roles = roles.iter().map(|(member, role)| (member, leaf_role(&assistants, member, *role)));
    let mut permissions = Permissions::for_leaf(machine, roles);
    for webhook in &members.webhooks {
        merge(&mut permissions, webhook_permissions(dir, webhook)?);
    }
    merge_services(&mut permissions, members.enroll_approver, members.forge, members.keeper);
    let mut permissions = permissions.with_uplink_js_domain(js_domain);
    dedup(&mut permissions);
    let only_leaf = json!({ "allowed_connection_types": LEAF_CONNECTIONS });
    let name = leaf_user(machine);
    // Uplink credentials never expire; renewing keeps their lifetime.
    let exp = None;
    let jwt = user_jwt(&account, &user.public_key(), &name, permissions, only_leaf, exp)?;
    check_uplink_size(&jwt, machine)?;
    write_secret(out, &creds(&jwt, &seed(&user)?))?;
    let issued = Issued::new(&user.public_key(), &name, Kind::Leaf, exp)?;
    issued::record(dir, &Issued { members: Some(members.clone()), ..issued })?;
    issue_leaf_store(dir, machine, exp, &leaf_store_creds(out))?;
    if super::holds_operator(dir) {
        issue_leaf_system(dir, machine, &account.public_key(), exp, &leaf_system_creds(out))
    } else {
        // No hub system account to join: the leaf node's clients are checked by a trust file of its own.
        super::write_leaf_server_conf(dir).map(drop)
    }
}

/// Where [`issue_leaf_for`] writes the store account credentials of a leaf node whose uplink credentials are at `uplink`:
/// beside them, `leaf-<machine>.store.creds` for `leaf-<machine>.creds`.
pub fn leaf_store_creds(uplink: &Path) -> PathBuf {
    uplink.with_extension("store.creds")
}

/// Write to `out` the credentials of the store account for the uplink of `machine`'s leaf node that binds the leaf's
/// JetStream to the hub's, for the hub's sourcing of the machine's outbox ([`Permissions::for_leaf_store`]); they
/// connect only as a leaf node and expire at `exp`, if ever. Recorded as [`Kind::LeafStore`], so revoking the uplink
/// by name revokes them too, in the store account.
fn issue_leaf_store(dir: &Path, machine: &Machine, exp: Option<u64>, out: &Path) -> Result<()> {
    let store = load(&dir.join(STORE_SEED))?;
    let user = KeyPair::new_user();
    let only_leaf = json!({ "allowed_connection_types": LEAF_CONNECTIONS });
    let permissions = Permissions::for_leaf_store(machine);
    let name = leaf_user(machine);
    let jwt = user_jwt(&store, &user.public_key(), &name, permissions, only_leaf, exp)?;
    write_secret(out, &creds(&jwt, &seed(&user)?))?;
    issued::record(dir, &Issued::new(&user.public_key(), &name, Kind::LeafStore, exp)?)
}

/// Where [`issue_leaf_for`] writes the system account credentials of a leaf node whose uplink credentials are at
/// `uplink`: beside them, `leaf-<machine>.system.creds` for `leaf-<machine>.creds`.
pub fn leaf_system_creds(uplink: &Path) -> PathBuf {
    uplink.with_extension("system.creds")
}

/// Write to `out` the credentials of the system account for the second uplink of `machine`'s leaf node, through which
/// the account updates `ants-server auth push` sends the hub reach the leaf: they hear those of `account` only, answer only
/// the push ([`push::PUSH_INBOX`]), and connect only as a leaf node. They also let the leaf's `full` resolver ask
/// the hub's for the accounts it holds ([`PACK_REQUEST`]) and hear the answers on the leaf's own system inbox only
/// ([`system_inbox`]), which catches a leaf up on the pushes it missed while offline. They expire at `exp`, if ever.
/// Recorded as [`Kind::LeafSystem`], so revoking the uplink by name revokes them too, in the system account.
fn issue_leaf_system(dir: &Path, machine: &Machine, account: &str, exp: Option<u64>, out: &Path) -> Result<()> {
    let system = load(&dir.join(SYSTEM_SEED))?;
    let user = KeyPair::new_user();
    let permissions = Permissions {
        publish: vec![format!("{}.>", push::PUSH_INBOX), PACK_REQUEST.to_owned()],
        subscribe: vec![format!("$SYS.REQ.ACCOUNT.{account}.CLAIMS.UPDATE"), format!("{}.*", system_inbox(machine))],
    };
    let only_leaf = json!({ "allowed_connection_types": LEAF_CONNECTIONS });
    let name = leaf_user(machine);
    let jwt = user_jwt(&system, &user.public_key(), &name, permissions, only_leaf, exp)?;
    write_secret(out, &creds(&jwt, &seed(&user)?))?;
    issued::record(dir, &Issued::new(&user.public_key(), &name, Kind::LeafSystem, exp)?)
}

/// What a `full` resolver periodically sends the other servers of its system account, with the hash of the accounts
/// it holds; those with a `full` resolver too answer with theirs when they differ, and it keeps the newer ones.
const PACK_REQUEST: &str = "$SYS.REQ.CLAIMS.PACK";

/// The inbox prefix of the system requests of `machine`'s leaf node, named after the machine (`ants leaf config`):
/// nats-server takes `$SYS._INBOX.` and 8 base-62 digits of the SHA-256 of its server name.
fn system_inbox(machine: &Machine) -> String {
    const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let sha = ring::digest::digest(&ring::digest::SHA256, machine.as_str().as_bytes());
    let hash: String = sha.as_ref()[..8].iter().map(|b| char::from(DIGITS[usize::from(b % 62)])).collect();
    format!("$SYS._INBOX.{hash}")
}

pub(super) const LEAF_CONNECTIONS: [&str; 2] = ["LEAFNODE", "LEAFNODE_WS"];

/// The `name` of the uplink user of `machine`'s leaf node.
pub fn leaf_user(machine: &Machine) -> String {
    format!("leaf-{machine}")
}

/// Refuse `jwt`, uplink credentials of `machine`'s leaf node, if over [`MAX_UPLINK_JWT`]. Each ant adds about 5.5 KB
/// to them, 5.9 KB with a JetStream domain.
pub(super) fn check_uplink_size(jwt: &str, machine: &Machine) -> Result<()> {
    if jwt.len() > MAX_UPLINK_JWT {
        bail!(
            "the uplink credentials of {machine} would take {} bytes, over the {MAX_UPLINK_JWT} allowed (within the 16 \
             times max_control_line {MAX_CONTROL_LINE} a hub takes in a leaf node's CONNECT, and small enough to send \
             renewed): run some of its ants, humans or webhooks behind another leaf node, under another machine name",
            jwt.len()
        );
    }
    Ok(())
}

pub(super) fn merge_services(permissions: &mut Permissions, enroll_approver: bool, forge: bool, keeper: bool) {
    if enroll_approver {
        merge(permissions, signer_permissions());
        // The signer's short-lived retirement credentials write the team directory, not its own credentials.
        merge(
            permissions,
            Permissions {
                publish: vec![ants_proto::subject::kv(ants_proto::TEAMS_BUCKET, ants_proto::TEAM_DIRECTORY_KEY)],
                subscribe: vec![format!("{}.>", ants_proto::KEEPER_INBOX)],
            },
        );
    }
    if forge {
        merge(permissions, Permissions::for_forge());
    }
    if keeper {
        merge(permissions, Permissions::for_keeper(false));
    }
    if keeper {
        // Keep the inbox import across bus account updates even without an ant or human.
        // This literal is already covered by ants.inbox.*.keeper.
        permissions.publish.push(ants_proto::subject::inbox(&UserId::keeper(), &UserId::keeper()));
    }
}

/// Add `more` to `permissions`, keeping each subject once, in the order first seen.
pub fn merge(permissions: &mut Permissions, more: Permissions) {
    permissions.publish.extend(more.publish);
    permissions.subscribe.extend(more.subscribe);
    dedup(permissions);
}

pub(super) fn dedup(permissions: &mut Permissions) {
    for all in [&mut permissions.publish, &mut permissions.subscribe] {
        let mut seen = std::collections::HashSet::new();
        all.retain(|s| seen.insert(s.clone()));
    }
}

/// The publish and subscribe allow lists of a user JWT's claims.
pub(super) fn allowed(claims: &Value) -> Permissions {
    let list = |kind: &str| -> Vec<String> {
        let list = claims["nats"][kind]["allow"].as_array().map_or_default(Vec::as_slice);
        list.iter().filter_map(|s| s.as_str().map(str::to_owned)).collect()
    };
    Permissions { publish: list("pub"), subscribe: list("sub") }
}

/// Check that `jwt` is the uplink user JWT of `machine`'s leaf node ([`issue_leaf_for`]), issued by `account` and not
/// expired; returns its claims. Only a leaf node may connect with it, so an ant or human named `leaf-<machine>` does
/// not pass.
pub fn check_leaf(account: &str, jwt: &str, machine: &Machine) -> Result<Claims> {
    leaf_claims(account, jwt, machine).map(|(claims, _)| claims)
}

fn leaf_claims(account: &str, jwt: &str, machine: &Machine) -> Result<(Claims, Value)> {
    let (claims, body) = verified_body(jwt)?;
    if claims.iss != account {
        bail!("issued by {}, not by the bus's account {account}", claims.iss);
    }
    if claims.name != leaf_user(machine) {
        bail!("issued to {}, not to the leaf node of {machine}", claims.name);
    }
    let types = body["nats"]["allowed_connection_types"].as_array().map_or_default(Vec::as_slice);
    if types.is_empty() || !types.iter().all(|t| t.as_str().is_some_and(|t| LEAF_CONNECTIONS.contains(&t))) {
        bail!("not the uplink credentials of a leaf node");
    }
    if claims.exp.is_some_and(|exp| exp <= now().unwrap_or(u64::MAX)) {
        bail!("expired");
    }
    Ok((claims, body))
}

/// Renew `jwt`, the uplink user JWT of `machine`'s leaf node issued from the account key in `dir`, for the same key,
/// allowing `more` besides what it allows. Everything else in it stays as it is, its permissions version
/// ([`PERMISSIONS_VERSION`]) too: the rights of its other users are still those of that version. Refused if the hub
/// would not take the renewed JWT (`MAX_UPLINK_JWT`).
///
/// [`PERMISSIONS_VERSION`]: ants_proto::PERMISSIONS_VERSION
pub fn extend_leaf(dir: &Path, jwt: &str, machine: &Machine, more: Permissions) -> Result<String> {
    let account = load(&dir.join(ACCOUNT_SEED))?;
    let (claims, body) = leaf_claims(&account.public_key(), jwt, machine)
        .with_context(|| format!("the uplink credentials of {machine}"))?;
    // A JWT signed now would outlive a revocation of its key, which covers only JWTs issued before it.
    if revoke::revoked(dir)?.iter().any(|r| r.key == claims.sub) {
        bail!("the uplink credentials of {machine} are revoked");
    }
    let mut permissions = allowed(&body);
    merge(&mut permissions, more);
    let mut nats = body["nats"].clone();
    nats["pub"]["allow"] = json!(permissions.publish);
    nats["sub"]["allow"] = json!(permissions.subscribe);
    let renewed = super::claims::jwt(&account, &claims.sub, &claims.name, nats, claims.exp)?;
    check_uplink_size(&renewed, machine)?;
    Ok(renewed)
}

/// Renew `jwt`, the uplink user JWT of `machine`'s leaf node issued from the account key in `dir`, for the same key,
/// without what it allows only for `ant`, retired: what [`Permissions::for_leaf`] gives the ant in `role`, in the
/// JetStream domain of the uplink, that neither the other members it carries nor its webhooks and enrollment approver
/// need. Everything else in it stays as it is ([`extend_leaf`]). None when it allows nothing only for `ant`.
pub fn shrink_leaf(dir: &Path, jwt: &str, machine: &Machine, ant: &UserId, role: LeafRole) -> Result<Option<String>> {
    let account = load(&dir.join(ACCOUNT_SEED))?;
    let (claims, body) = leaf_claims(&account.public_key(), jwt, machine)
        .with_context(|| format!("the uplink credentials of {machine}"))?;
    if revoke::revoked(dir)?.iter().any(|r| r.key == claims.sub) {
        bail!("the uplink credentials of {machine} are revoked");
    }
    let finding = Finding::from_claims(&body)?;
    let domain = finding.js_domain.as_ref();
    let CredsKind::Leaf { ants, humans, webhooks, enroll_approver, forge, keeper, .. } = finding.kind else {
        bail!("the uplink credentials of {machine} carry no members");
    };
    let others: Vec<(UserId, Role)> = members(&ants, &humans).into_iter().filter(|(member, _)| member != ant).collect();
    let assistants = assistants(dir)?;
    let roles = others.iter().map(|(member, role)| (member, leaf_role(&assistants, member, *role)));
    let mut kept = Permissions::for_leaf(machine, roles);
    for webhook in &webhooks {
        if let Ok(permissions) = webhook_permissions(dir, webhook) {
            merge(&mut kept, permissions);
        }
    }
    merge_services(&mut kept, enroll_approver, forge, keeper);
    let kept = kept.with_uplink_js_domain(domain);
    let only = Permissions::for_leaf(machine, [(ant, role)]).with_uplink_js_domain(domain);
    let mut permissions = allowed(&body);
    let before = permissions.publish.len() + permissions.subscribe.len();
    for (all, only, kept) in [
        (&mut permissions.publish, &only.publish, &kept.publish),
        (&mut permissions.subscribe, &only.subscribe, &kept.subscribe),
    ] {
        all.retain(|s| !only.contains(s) || kept.contains(s));
    }
    if permissions.publish.len() + permissions.subscribe.len() == before {
        return Ok(None);
    }
    let mut nats = body["nats"].clone();
    nats["pub"]["allow"] = json!(permissions.publish);
    nats["sub"]["allow"] = json!(permissions.subscribe);
    super::claims::jwt(&account, &claims.sub, &claims.name, nats, claims.exp).map(Some)
}
