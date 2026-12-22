//! What the store account exports and the bus's account imports, under the same names, so permissions name the
//! subjects they always did.
//!
//! - As services: the JetStream API, plain and in any domain's form (`$JS.<domain>.API`, which the store account
//!   maps to its own when the domain is its server's), acks and flow control replies, and every subject a stream
//!   stores: the KV buckets', the object stores', those of the ants stream, of sense's event logs and of a leaf's
//!   outbox. Their answers come back through the service import, so a reply subject always names one of the bus's
//!   account, never a stored one.
//! - As streams: the reply inboxes push consumers deliver to and the ants stream republishes stored inbox messages
//!   on, the changes the streams of the boards, the tasks, the task queue and the trail runs republish
//!   ([`subject::ALL_KV_REPUBLISHED`]), and the advisories dead letters come from.
//!
//! Every export is private (`token_req`): the bus account imports each with an activation JWT the store account's key
//! signed for it, so no other account on the server, a second colony's for one, imports them.

use ants_proto::{FORGE_EVENTS, OUTBOX_SUBJECTS, STREAM_SUBJECTS, subject};
use anyhow::Result;
use nkeys::KeyPair;
use serde_json::{Value, json};

use super::claims::activation_jwt;

/// How long a JetStream API request may take its answers: above the longest wait of a pull request (async-nats waits
/// 30 seconds by default), as a pull, like a batched direct get, gets many answers to one request.
const API_RESPONSE_THRESHOLD: std::time::Duration = std::time::Duration::from_mins(5);

/// The services the store account exports, each with whether its answers come as a stream of messages.
fn services() -> Vec<(&'static str, bool)> {
    let mut services = vec![
        ("$JS.API.>", true),
        // Overlaps no other: `$JS.API.API.…` names no JetStream API request.
        ("$JS.*.API.>", true),
        ("$JS.ACK.>", false),
        ("$JS.FC.>", false),
        (subject::ALL_KV, false),
        ("$O.>", false),
        (subject::ALL_SENSE, false),
        (FORGE_EVENTS, false),
        (OUTBOX_SUBJECTS, false),
    ];
    services.extend(STREAM_SUBJECTS.iter().map(|s| (*s, false)));
    services
}

/// What the store account exports as streams: the reply inboxes of users and of hosts
/// ([`ants_proto::host_inbox_prefix`]), the buckets' republished changes ([`subject::ALL_KV_REPUBLISHED`]), and the
/// advisories of messages JetStream stops delivering ([`subject::max_deliveries_advisories`]).
const STREAMS: [&str; 4] =
    ["_INBOX.>", "_INBOX_HOST.>", subject::ALL_KV_REPUBLISHED, "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES.>"];

/// What the store account exports, each with its subject and kind (`service` or `stream`) as NATS names them.
fn all() -> impl Iterator<Item = (&'static str, &'static str, bool)> {
    let services = services().into_iter().map(|(subject, streamed)| (subject, "service", streamed));
    services.chain(STREAMS.iter().map(|subject| (*subject, "stream", false)))
}

/// The `exports` of the store account's JWT, each private (`token_req`): only an account holding an activation JWT of
/// the store account's key imports it ([`imports`]), so no other account on the same server reaches the streams, KV
/// buckets and republished subjects of the colony, even knowing the store account's public key.
pub(super) fn exports() -> Value {
    let threshold = u64::try_from(API_RESPONSE_THRESHOLD.as_nanos()).unwrap_or(u64::MAX);
    all()
        .map(|(subject, kind, streamed)| {
            let mut export = json!({ "name": subject, "subject": subject, "type": kind, "token_req": true });
            if streamed {
                export["response_type"] = "Stream".into();
                export["response_threshold"] = threshold.into();
            }
            export
        })
        .collect()
}

/// The `imports` of the bus account `bus`'s JWT, from the store account `store`, each with the activation JWT `store`
/// signs for `bus` ([`activation_jwt`]).
pub(super) fn imports(store: &KeyPair, bus: &str) -> Result<Value> {
    let account = store.public_key();
    all()
        .map(|(subject, kind, _)| {
            let token = activation_jwt(store, bus, subject, kind)?;
            Ok(json!({ "name": subject, "subject": subject, "account": account, "type": kind, "token": token }))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use ants_proto::{LeafRole, Machine, Permissions, UserId};

    use super::*;

    /// What the permission subject `allowed` names under the import `service`.
    fn under<'a>(service: &str, allowed: &'a str) -> Option<Vec<&'a str>> {
        let mut allowed = allowed.split('.');
        for token in service.split('.').take_while(|token| *token != ">") {
            allowed.next().filter(|t| *t == token || token == "*")?;
        }
        Some(allowed.collect())
    }

    /// Once the hub took an update of the bus's account, as a revocation pushes, nats-server lets the interest of an
    /// import cross a leaf connection only if it finds a publish allowance of it, or under it with no `*` before its last
    /// token.
    #[test]
    fn what_a_leaf_node_stores_and_acks_crosses_its_uplink_after_an_update_of_the_bus_s_account() {
        let (m1, dev): (Machine, UserId) = ("m1".parse().unwrap(), "dev-a".parse().unwrap());
        let services_only = |approver, keeper| {
            let mut leaf = Permissions::for_leaf(&m1, std::iter::empty::<(&UserId, LeafRole)>());
            crate::auth::uplink::merge_services(&mut leaf, approver, false, keeper);
            leaf
        };
        for (role, permissions) in [
            ("ant", Permissions::for_leaf(&m1, [(&dev, LeafRole::Ant)])),
            ("human", Permissions::for_leaf(&m1, [(&dev, LeafRole::Human)])),
            ("keeper", services_only(false, true)),
            ("approver", services_only(true, false)),
        ] {
            let leaf = permissions.publish;
            for (service, _) in services() {
                let used: Vec<_> = leaf.iter().filter_map(|allowed| under(service, allowed)).collect();
                let found = |rest: &Vec<&str>| rest.split_last().is_some_and(|(_, before)| !before.contains(&"*"));
                let crosses = leaf.iter().any(|allowed| allowed == service) || used.iter().any(found);
                assert!(used.is_empty() || crosses, "{role:?}: {service}");
            }
        }
    }
}
