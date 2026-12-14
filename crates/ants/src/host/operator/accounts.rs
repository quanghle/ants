//! The two NATS accounts of a colony on the host, as the operator signs them: the host spec a colony's keys made
//! ([`crate::auth::host_spec`]) checked ([`Spec::parse`]), the limits of its tier ([`Limits`]) and its revocations
//! ([`Revocations`]) put into the store account's JWT, which exports what the colony's streams and buckets serve, and
//! the bus account's, which imports it with the activation JWTs the colony's own store key signed.

use std::collections::BTreeMap;
use std::fmt;

use nkeys::{KeyPair, KeyPairType};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::config::Tier;
use crate::auth::signed;

/// The most active revocations an account carries: with the ~93 bytes of each in the signed JWT and the base JWT, the
/// whole stays under [`MAX_JWT`] and NATS's 1 MiB `max_payload` for the push.
pub(crate) const MAX_REVOCATIONS: usize = 8_000;

/// The longest signed account JWT the operator pushes: 900 KiB, within the 1 MiB `max_payload` of the push.
pub(crate) const MAX_JWT: usize = 900 * 1024;

/// The largest host spec taken: a spec of this version holds about 30 KB.
const MAX_SPEC: usize = 256 * 1024;

const HOST_SPEC_VERSION: u64 = 1;

/// A request that cannot be served as it is: the caller's to correct, not the operator's to retry.
#[derive(Debug)]
pub(crate) struct Invalid(pub(crate) String);

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Invalid {}

pub(crate) fn invalid<T>(why: impl Into<String>) -> Result<T, Invalid> {
    Err(Invalid(why.into()))
}

/// What a colony's host spec says of its two accounts, checked: the public keys, what the store account exports,
/// each export private, and what the bus account imports, each from the colony's own store account with the activation
/// JWT its store key signed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Spec {
    pub(crate) bus: String,
    pub(crate) store: String,
    exports: Vec<Value>,
    imports: Vec<Value>,
}

fn account_key(value: &Value, field: &str) -> Result<String, Invalid> {
    let Some(key) = value[field].as_str() else { return invalid(format!("host spec: no {field}")) };
    match KeyPair::from_public_key(key) {
        Ok(pair) if pair.key_pair_type() == KeyPairType::Account => Ok(key.to_owned()),
        _ => invalid(format!("host spec: {field} {key} is not the public key of an account (A...)")),
    }
}

fn text<'a>(value: &'a Value, field: &str, what: &str) -> Result<&'a str, Invalid> {
    match value[field].as_str() {
        Some(text) if !text.is_empty() => Ok(text),
        _ => invalid(format!("host spec: {what} without {field}")),
    }
}

impl Spec {
    /// Check `spec`, a host spec: only what an export or an import of the colony's accounts needs is kept of each, and
    /// a spec exporting anything publicly, importing from any account but the colony's own store account, or carrying
    /// an activation JWT its store key did not sign for its bus account, is refused.
    pub(crate) fn parse(spec: &Value) -> Result<Self, Invalid> {
        if serde_json::to_vec(spec).map_or(usize::MAX, |bytes| bytes.len()) > MAX_SPEC {
            return invalid("host spec: too large");
        }
        if spec["ants_host_spec"] != HOST_SPEC_VERSION {
            return invalid(format!("host spec: version is not {HOST_SPEC_VERSION}"));
        }
        let (bus, store) = (account_key(spec, "bus_account")?, account_key(spec, "store_account")?);
        if bus == store {
            return invalid("host spec: the bus account and the store account are one");
        }
        let (Some(exports), Some(imports)) = (spec["store_exports"].as_array(), spec["bus_imports"].as_array()) else {
            return invalid("host spec: store_exports and bus_imports are arrays");
        };
        if exports.is_empty() || exports.len() > 64 || exports.len() != imports.len() {
            return invalid("host spec: as many bus_imports as store_exports, from 1 to 64");
        }
        let mut seen = Vec::new();
        let exports = exports
            .iter()
            .map(|export| {
                let (subject, kind) = (text(export, "subject", "an export")?, text(export, "type", "an export")?);
                if !matches!(kind, "service" | "stream") || export["token_req"] != true {
                    return invalid(format!("host spec: export {subject} is not a private service or stream"));
                }
                seen.push((subject.to_owned(), kind.to_owned()));
                let mut kept = json!({
                    "name": text(export, "name", "an export")?, "subject": subject, "type": kind, "token_req": true,
                });
                if let Some(response) = export["response_type"].as_str() {
                    if !matches!(response, "Singleton" | "Stream" | "Chunked") {
                        return invalid(format!("host spec: export {subject}: response_type {response}"));
                    }
                    kept["response_type"] = response.into();
                }
                if let Some(threshold) = export["response_threshold"].as_u64() {
                    kept["response_threshold"] = threshold.into();
                }
                Ok(kept)
            })
            .collect::<Result<Vec<_>, Invalid>>()?;
        let imports = imports
            .iter()
            .map(|import| {
                let (subject, kind) = (text(import, "subject", "an import")?, text(import, "type", "an import")?);
                if import["account"] != store.as_str() {
                    return invalid(format!("host spec: import {subject} is not from the store account"));
                }
                if !seen.contains(&(subject.to_owned(), kind.to_owned())) {
                    return invalid(format!("host spec: import {subject} has no export"));
                }
                let token = text(import, "token", "an import")?;
                let Ok((claims, body)) = ants_proto::verified_jwt(token) else {
                    return invalid(format!("host spec: import {subject}: the activation JWT is not signed"));
                };
                let nats = &body["nats"];
                if claims.iss != store
                    || claims.sub != bus
                    || nats["type"] != "activation"
                    || nats["subject"] != subject
                    || nats["kind"] != kind
                {
                    return invalid(format!(
                        "host spec: import {subject}: the activation JWT is not the store account's for the bus \
                         account"
                    ));
                }
                Ok(json!({
                    "name": text(import, "name", "an import")?, "subject": subject, "account": store, "type": kind,
                    "token": token,
                }))
            })
            .collect::<Result<Vec<_>, Invalid>>()?;
        Ok(Self { bus, store, exports, imports })
    }

    /// The spec as the operator keeps it.
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "ants_host_spec": HOST_SPEC_VERSION, "bus_account": self.bus, "store_account": self.store,
            "store_exports": self.exports, "bus_imports": self.imports,
        })
    }
}

/// The limits of the two accounts of a colony.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Limits {
    store: Value,
    bus: Value,
}

impl Limits {
    /// Those of a colony of `tier`: the store account holds all the JetStream and no connection of its own but the
    /// leaf nodes' uplinks, the bus account holds the connections and none of JetStream.
    pub(crate) fn of(tier: Tier) -> Self {
        Self {
            store: json!({
                "subs": -1, "data": -1, "payload": -1, "imports": 0, "exports": -1, "wildcards": true,
                "conn": 0, "leaf": tier.leaf,
                "mem_storage": tier.mem_storage, "disk_storage": tier.disk_storage,
                "streams": tier.streams, "consumer": tier.consumer,
                "max_bytes_required": false,
            }),
            bus: json!({
                "subs": tier.subs, "data": -1, "payload": 1_048_576, "imports": -1, "exports": 0, "wildcards": true,
                "conn": tier.conn, "leaf": tier.leaf,
                "mem_storage": 0, "disk_storage": 0, "streams": 0, "consumer": 0,
            }),
        }
    }

    /// Those of an account that can do nothing: no connection, leaf node or JetStream.
    pub(crate) fn dead(self) -> Self {
        let zero = |mut limits: Value| {
            for field in ["conn", "leaf", "mem_storage", "disk_storage", "streams", "consumer"] {
                limits[field] = 0.into();
            }
            limits
        };
        Self { store: zero(self.store), bus: zero(self.bus) }
    }
}

/// One revoked user key of an account, as the services of the host send it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Revoked {
    /// A user's public key, or `*`: every user.
    pub(crate) key: String,
    /// Seconds since the epoch: JWTs of the key issued at or before it are refused.
    pub(crate) revoked_at: u64,
    /// When every credential of the key has expired, so the revocation is no longer needed; none if they never do.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expires_at: Option<u64>,
}

impl Revoked {
    pub(crate) fn check(&self) -> Result<(), Invalid> {
        if self.key != "*" && !crate::auth::check_user_key(&self.key).is_ok() {
            return invalid(format!("revocation of {}: not a user's public key (U...) or *", self.key));
        }
        Ok(())
    }
}

/// The active revocations of each account of a colony: the user keys, each with its time.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Revocations {
    pub(crate) bus: BTreeMap<String, u64>,
    pub(crate) store: BTreeMap<String, u64>,
}

impl Revocations {
    pub(crate) fn check_count(&self) -> Result<(), Invalid> {
        for (account, revocations) in [("bus", &self.bus), ("store", &self.store)] {
            if revocations.len() > MAX_REVOCATIONS {
                return invalid(format!(
                    "the {account} account would carry {} revocations: at most {MAX_REVOCATIONS}",
                    revocations.len()
                ));
            }
        }
        Ok(())
    }
}

/// The two JWTs of a colony, signed by `signer`, an operator's signing key: the store account's, then the bus
/// account's, in the order a colony's accounts are created in.
#[derive(Debug, Clone)]
pub(crate) struct Signed {
    pub(crate) store: String,
    pub(crate) bus: String,
}

/// Sign the accounts of `spec` with `limits` and `revocations`, issued at `iat`. Fails when either JWT is over
/// [`MAX_JWT`].
pub(crate) fn sign(
    signer: &KeyPair,
    spec: &Spec,
    limits: &Limits,
    revocations: &Revocations,
    iat: u64,
) -> Result<Signed, anyhow::Error> {
    revocations.check_count()?;
    // Each account lists its own identity key as a signing key: under the operator's strict_signing_key_usage
    // nats-server takes no user's JWT from an account's identity key otherwise, which is what a colony's keys sign.
    let mut store = json!({
        "limits": limits.store,
        "signing_keys": [spec.store],
        "exports": spec.exports,
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    let mut bus = json!({
        "limits": limits.bus,
        "signing_keys": [spec.bus],
        "imports": spec.imports,
        "default_permissions": { "pub": {}, "sub": {} },
        "type": "account",
        "version": 2,
    });
    if !revocations.store.is_empty() {
        store["revocations"] = json!(revocations.store);
    }
    if !revocations.bus.is_empty() {
        bus["revocations"] = json!(revocations.bus);
    }
    let store = signed(signer, &spec.store, &format!("{}-store", spec.bus), store, Some(iat), None)?;
    let bus = signed(signer, &spec.bus, &spec.bus, bus, Some(iat), None)?;
    for (account, jwt) in [("store", &store), ("bus", &bus)] {
        if jwt.len() > MAX_JWT {
            return Err(
                Invalid(format!("the {account} account's JWT is {} bytes: at most {MAX_JWT}", jwt.len())).into()
            );
        }
    }
    Ok(Signed { store, bus })
}

#[cfg(test)]
mod tests {
    use ants_test_support::{remove_scratch, scratch_dir};

    use super::*;
    use crate::auth;

    fn spec_of_a_colony() -> Value {
        let dir = scratch_dir("operator-accounts");
        auth::init_shared(&dir).unwrap();
        let spec = auth::host_spec(&dir).unwrap();
        remove_scratch(&dir);
        spec
    }

    fn rejection(spec: &Value) -> String {
        Spec::parse(spec).unwrap_err().to_string()
    }

    #[test]
    fn a_colonys_host_spec_is_taken_and_kept_without_what_the_accounts_do_not_need() {
        let spec = spec_of_a_colony();
        let parsed = Spec::parse(&spec).unwrap();
        assert_eq!(
            (parsed.bus.as_str(), parsed.store.as_str()),
            (spec["bus_account"].as_str().unwrap(), spec["store_account"].as_str().unwrap())
        );
        let kept = parsed.to_value();
        assert_eq!(kept["store_exports"], spec["store_exports"]);
        assert_eq!(kept["bus_imports"], spec["bus_imports"]);
        assert!(kept.get("required_server_settings").is_none());
        assert_eq!(Spec::parse(&kept).unwrap(), parsed);
    }

    #[test]
    fn a_host_spec_exporting_publicly_or_importing_from_another_account_is_refused() {
        let spec = spec_of_a_colony();

        let mut public = spec.clone();
        public["store_exports"][0]["token_req"] = false.into();
        assert!(rejection(&public).contains("not a private"), "{}", rejection(&public));

        let mut foreign = spec.clone();
        foreign["bus_imports"][0]["account"] = KeyPair::new_account().public_key().into();
        assert!(rejection(&foreign).contains("not from the store account"), "{}", rejection(&foreign));

        let mut unmatched = spec.clone();
        unmatched["bus_imports"][0]["subject"] = "other.>".into();
        assert!(rejection(&unmatched).contains("has no export"), "{}", rejection(&unmatched));

        let mut stolen = spec.clone();
        stolen["bus_account"] = KeyPair::new_account().public_key().into();
        assert!(rejection(&stolen).contains("not the store account's for the bus"), "{}", rejection(&stolen));

        let mut user = spec.clone();
        user["bus_account"] = KeyPair::new_user().public_key().into();
        assert!(rejection(&user).contains("not the public key of an account"), "{}", rejection(&user));

        let mut short = spec;
        short["bus_imports"].as_array_mut().unwrap().pop();
        assert!(rejection(&short).contains("as many bus_imports"), "{}", rejection(&short));
    }

    #[test]
    fn the_limits_of_a_tier_fill_both_accounts_and_the_dead_ones_none() {
        let tier = super::super::config::Tiers::default().personal;
        let limits = Limits::of(tier);
        assert_eq!(limits.store["disk_storage"], tier.disk_storage);
        assert_eq!(limits.store["max_bytes_required"], false);
        assert_eq!((limits.store["conn"].as_i64(), limits.bus["leaf"].as_i64()), (Some(0), Some(0)));
        assert_eq!((limits.bus["conn"].as_i64(), limits.bus["disk_storage"].as_i64()), (Some(tier.conn), Some(0)));
        let dead = limits.dead();
        for account in [&dead.store, &dead.bus] {
            for field in ["conn", "leaf", "mem_storage", "disk_storage", "streams", "consumer"] {
                assert_eq!(account[field], 0, "{field}");
            }
        }
    }

    #[test]
    fn the_signed_accounts_name_the_signing_key_and_carry_the_revocations_and_the_exports_and_imports() {
        let spec = Spec::parse(&spec_of_a_colony()).unwrap();
        let signer = KeyPair::new_operator();
        let user = KeyPair::new_user().public_key();
        let revocations = Revocations { bus: BTreeMap::from([(user.clone(), 7)]), store: BTreeMap::new() };
        let limits = Limits::of(super::super::config::Tiers::default().team);
        let accounts = sign(&signer, &spec, &limits, &revocations, 1_000).unwrap();

        let (store, body) = ants_proto::verified_jwt(&accounts.store).unwrap();
        assert_eq!((store.iss, store.sub, store.iat), (signer.public_key(), spec.store.clone(), Some(1_000)));
        assert_eq!(body["nats"]["exports"].as_array().unwrap().len(), spec.exports.len());
        assert!(body["nats"].get("revocations").is_none());
        let (bus, body) = ants_proto::verified_jwt(&accounts.bus).unwrap();
        assert_eq!((bus.iss, bus.sub), (signer.public_key(), spec.bus.clone()));
        assert_eq!(body["nats"]["imports"].as_array().unwrap().len(), spec.imports.len());
        assert_eq!(body["nats"]["revocations"][&user], 7);
    }

    #[test]
    fn more_revocations_than_an_account_carries_are_refused() {
        let spec = Spec::parse(&spec_of_a_colony()).unwrap();
        let limits = Limits::of(super::super::config::Tiers::default().team);
        let many = (0..=MAX_REVOCATIONS).map(|i| (format!("U{i}"), 1)).collect();
        let revocations = Revocations { bus: many, store: BTreeMap::new() };
        let error = sign(&KeyPair::new_operator(), &spec, &limits, &revocations, 1).unwrap_err();
        assert!(error.downcast_ref::<Invalid>().is_some_and(|e| e.0.contains("at most 8000")), "{error:#}");
    }
}
