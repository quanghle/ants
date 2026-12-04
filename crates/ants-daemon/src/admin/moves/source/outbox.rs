//! Whether the hub took what an ant left in the outbox of its machine's leaf node ([`OUTBOX_STREAM`]): the next uplink
//! credentials of the machine carry the ant no more, nor does the hub take its messages from there then.

use std::time::Duration;

use ants_proto::{INTAKE_STREAM, Machine, OUTBOX_STREAM, subject};
use anyhow::{Context as _, Result, bail, ensure};
use async_nats::jetstream;
use serde_json::{Value, json};

/// Check over `js`, the hub's, that it took all that the outbox of `machine` held `since` ago.
pub(super) async fn passed(js: &jetstream::Context, machine: &Machine, since: Duration) -> Result<()> {
    let streams = js.request::<_, _, Value>("STREAM.LIST", &json!({})).await;
    check(&streams.context("listing the hub's streams")?, machine, since)
}

/// [`passed`], of the hub's stream list `streams`, read as JSON as async-nats leaves out a source's `external`.
fn check(streams: &Value, machine: &Machine, since: Duration) -> Result<()> {
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let (streams, api, prefix) = (list(&streams["streams"]), machine.api_prefix(), subject::intake(machine));
    let intake = streams.iter().filter(|stream| stream["config"]["name"] == INTAKE_STREAM);
    for outbox in intake.flat_map(|stream| list(&stream["sources"])) {
        if outbox["name"] != OUTBOX_STREAM || outbox["external"]["api"] != api.as_str() {
            continue;
        }
        // Nanoseconds since the hub last heard from the leaf node, which sends a heartbeat every second; -1 for never.
        let heard = outbox["active"].as_i64().and_then(|active| u64::try_from(active).ok()).map(Duration::from_nanos);
        ensure!(heard.is_some_and(|heard| heard < since), "the hub has not heard from the outbox of {machine} yet");
        if let Some(lag) = outbox["lag"].as_u64().filter(|lag| *lag > 0) {
            bail!("the hub has yet to take {lag} messages from the outbox of {machine}");
        }
    }
    let from_intake = |source: &Value| {
        let of_machine = |t: &Value| t["src"].as_str().is_some_and(|src| src.starts_with(prefix.trim_end_matches('>')));
        source["name"] == INTAKE_STREAM && list(&source["subject_transforms"]).iter().any(of_machine)
    };
    let waits = |source: &Value| from_intake(source) && source["lag"].as_u64().is_some_and(|lag| lag > 0);
    ensure!(
        !streams.iter().flat_map(|stream| list(&stream["sources"])).any(|source| waits(&source)),
        "the hub has yet to admit messages it took from the outbox of {machine}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_outbox_passed_once_the_hub_heard_from_it_and_has_nothing_to_take() {
        let machine: Machine = "m1".parse().unwrap();
        let streams = |active: i64, lag: u64, admitting: u64| {
            json!({ "streams": [
                { "config": { "name": "ANTS" }, "sources": [{
                    "name": "ANTS_IN", "lag": admitting, "active": 0,
                    "subject_transforms": [{ "src": "ants.in.m1.ants.out.notes.*.dev-a", "dest": "ants.notes.*.dev-a" }],
                }] },
                { "config": { "name": "ANTS_IN" }, "sources": [
                    { "name": "ANTS_OUT", "external": { "api": "$JS.m2.API" }, "lag": 9, "active": -1 },
                    { "name": "ANTS_OUT", "external": { "api": "$JS.m1.API" }, "lag": lag, "active": active },
                ] },
            ] })
        };
        let passed = |active, lag, admitting| {
            check(&streams(active, lag, admitting), &machine, Duration::from_secs(5)).map_err(|e| e.to_string())
        };
        assert_eq!(passed(1_000_000_000, 0, 0), Ok(()));
        assert!(passed(-1, 0, 0).unwrap_err().contains("not heard"));
        assert!(passed(6_000_000_000, 0, 0).unwrap_err().contains("not heard"), "only before the ant stopped");
        assert!(passed(0, 3, 0).unwrap_err().contains("3 messages"));
        assert!(passed(0, 0, 1).unwrap_err().contains("admit"));
        let none = json!({ "streams": [{ "config": { "name": "ANTS" } }] });
        assert!(check(&none, &machine, Duration::ZERO).is_ok(), "no outbox taken from");
    }
}
