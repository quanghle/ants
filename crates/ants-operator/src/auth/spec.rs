//! What a colony tells the host of a shared cluster: its public keys ([`public_keys`]), and the host spec ([`host_spec`])
//! a NATS operator signs its two account JWTs from, with no seed in either.

use std::path::Path;

use anyhow::{Result, bail};
use serde::Serialize;
use serde_json::{Value, json};

use super::files::load;
use super::{
    ACCOUNT_SEED, MAX_CONTROL_LINE, OPERATOR_SEED, STORE_SEED, SYSTEM_SEED, holds_colony, holds_operator, store,
};

/// The version of the host spec's format.
const HOST_SPEC_VERSION: u32 = 1;

/// The server settings of a NATS server hosting a colony's accounts.
const FEATURE_FLAGS: [&str; 2] = ["js_ack_fc_v2", "js_api_reply_v2"];

/// Whether an auth directory owns its NATS server's operator and system account, as told by the seeds it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Mode {
    /// It holds the operator and system account seeds: `ants-server auth init`.
    SelfHosted,
    /// It holds the colony's two account seeds only: `ants-server auth init --shared`.
    Shared,
}

/// The public keys of the colony in an auth directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PublicKeys {
    pub mode: Mode,
    /// The bus account, the colony's identity: for anthub, ants-web and the NATS host.
    pub bus: String,
    /// The store account, internal to ants: for the NATS host only.
    pub store: String,
    /// Only of a self-hosted colony.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
    /// Only of a self-hosted colony.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system: Option<String>,
}

pub(super) fn check_colony(dir: &Path) -> Result<()> {
    if !holds_colony(dir) {
        bail!("no colony keys ({ACCOUNT_SEED}, {STORE_SEED}) in {}: `ants-server auth init` makes them", dir.display());
    }
    Ok(())
}

/// The public keys of the colony in `dir`, read from its seeds.
pub fn public_keys(dir: &Path) -> Result<PublicKeys> {
    check_colony(dir)?;
    let key = |seed: &str| Ok::<_, anyhow::Error>(load(&dir.join(seed))?.public_key());
    let (mode, operator, system) = if holds_operator(dir) {
        (Mode::SelfHosted, Some(key(OPERATOR_SEED)?), Some(key(SYSTEM_SEED)?))
    } else {
        (Mode::Shared, None, None)
    };
    Ok(PublicKeys { mode, bus: key(ACCOUNT_SEED)?, store: key(STORE_SEED)?, operator, system })
}

/// The host spec of the colony in `dir`: its two account keys, what the store account exports (each private, with
/// `token_req`), what the bus account imports with the activation JWTs the store account's key signs for it, and the
/// settings a server hosting them needs. A NATS operator signs the two accounts' JWTs from it, as `ants-server auth push` does
/// for a self-hosted colony.
pub fn host_spec(dir: &Path) -> Result<Value> {
    check_colony(dir)?;
    let (bus, store_key) = (load(&dir.join(ACCOUNT_SEED))?.public_key(), load(&dir.join(STORE_SEED))?);
    host_spec_for(&bus, &store_key)
}

/// The host spec when the keys are already in memory.
pub fn host_spec_for(bus: &str, store_key: &nkeys::KeyPair) -> Result<Value> {
    Ok(json!({
        "ants_host_spec": HOST_SPEC_VERSION,
        "ants_version": env!("CARGO_PKG_VERSION"),
        "bus_account": bus,
        "store_account": store_key.public_key(),
        "store_exports": store::exports(),
        "bus_imports": store::imports(store_key, bus)?,
        "required_server_settings": {
            "max_control_line": MAX_CONTROL_LINE,
            "jetstream": true,
            "feature_flags": FEATURE_FLAGS,
        },
        "recommended_limits": {
            "bus": { "jetstream": false, "imports": -1, "wildcards": true },
            "store": { "streams_min": 50, "exports": -1, "wildcards": true, "max_bytes_required": false },
        },
    }))
}

#[cfg(test)]
mod tests {
    use ants_test_support::{remove_scratch, scratch_dir};

    use super::*;
    use crate::auth::claims::verified_body;
    use crate::auth::{account_key, init, init_shared, store_key, verified};

    #[test]
    fn the_public_keys_tell_a_self_hosted_colony_from_one_on_a_shared_cluster() {
        let (hosted, shared) = (scratch_dir("keys-hosted"), scratch_dir("keys-shared"));
        init(&hosted).unwrap();
        init_shared(&shared).unwrap();

        let keys = public_keys(&hosted).unwrap();
        assert_eq!(keys.mode, Mode::SelfHosted);
        assert_eq!(
            (keys.bus.clone(), keys.store.clone()),
            (account_key(&hosted).unwrap(), store_key(&hosted).unwrap())
        );
        assert!(keys.operator.is_some_and(|k| k.starts_with('O')) && keys.system.is_some_and(|k| k.starts_with('A')));

        let keys = public_keys(&shared).unwrap();
        assert_eq!(keys.mode, Mode::Shared);
        assert_eq!((keys.operator, keys.system), (None, None));
        let json = serde_json::to_value(public_keys(&shared).unwrap()).unwrap();
        assert_eq!(json["mode"], "shared");
        assert!(json.get("operator").is_none());

        let empty = scratch_dir("keys-empty");
        let error = public_keys(&empty).unwrap_err().to_string();
        assert!(error.contains("ants-server auth init"), "{error}");
        for dir in [hosted, shared, empty] {
            remove_scratch(&dir);
        }
    }

    #[test]
    fn the_host_spec_names_the_exports_and_imports_with_their_activation_jwts_and_no_seed() {
        let dir = scratch_dir("host-spec");
        init_shared(&dir).unwrap();
        let spec = host_spec(&dir).unwrap();
        assert_eq!(spec["ants_host_spec"], HOST_SPEC_VERSION);
        let (bus, store) = (account_key(&dir).unwrap(), store_key(&dir).unwrap());
        assert_eq!((spec["bus_account"].as_str(), spec["store_account"].as_str()), (Some(&*bus), Some(&*store)));

        let exports = spec["store_exports"].as_array().unwrap();
        let imports = spec["bus_imports"].as_array().unwrap();
        assert_eq!(exports.len(), imports.len());
        assert!(exports.iter().all(|e| e["token_req"] == true));
        for (export, import) in exports.iter().zip(imports) {
            assert_eq!((&export["subject"], &export["type"]), (&import["subject"], &import["type"]));
            assert_eq!(import["account"], store);
            let token = verified(import["token"].as_str().unwrap()).unwrap();
            assert_eq!((token.iss, token.sub), (store.clone(), bus.clone()));
        }
        assert_eq!(spec["required_server_settings"]["max_control_line"], MAX_CONTROL_LINE);

        let text = serde_json::to_string(&spec).unwrap();
        for seed in [ACCOUNT_SEED, STORE_SEED] {
            let seed = std::fs::read_to_string(dir.join(seed)).unwrap();
            assert!(!text.contains(seed.trim()), "the host spec carries a seed");
        }
        assert!(!text.contains("\"SA") && !text.contains("\"SO"));
        remove_scratch(&dir);
    }

    #[test]
    fn the_host_spec_is_the_same_each_time_as_its_activation_tokens_carry_no_issue_time() {
        let dir = scratch_dir("host-spec-determinism");
        init_shared(&dir).unwrap();
        let spec = host_spec(&dir).unwrap();
        assert_eq!(spec, host_spec(&dir).unwrap());
        for import in spec["bus_imports"].as_array().unwrap() {
            let (_, body) = verified_body(import["token"].as_str().unwrap()).unwrap();
            assert!(body.get("iat").is_none() && body.get("exp").is_none(), "{body}");
            assert_eq!(body["nats"]["type"], "activation");
        }
        remove_scratch(&dir);
    }
}
