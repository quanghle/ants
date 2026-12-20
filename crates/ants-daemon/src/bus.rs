//! NATS connection and the JetStream objects ants relies on.

use std::time::Duration;

use anyhow::{Context as _, Result};
use async_nats::jetstream::{self, AckKind};

mod buckets;
mod connect;
mod live;
pub mod outage;
mod place;
mod publish;
mod pull;
pub mod relayed;

pub(crate) use buckets::durable_at;
pub use buckets::{
    chan_config, chan_consumer, durable, ensure_attempts, ensure_chains, ensure_channels, ensure_colony, ensure_links,
    ensure_owners, ensure_sessions, ensure_stream, forget_retired, inbox_config, inbox_consumer, init_own_buckets,
    open_stream,
};
pub use connect::{
    authenticate, authenticate_for_maintenance, check_server_version, check_url, connect, connect_for_account,
    connect_retrying, connect_retrying_with, connect_watched, connect_with, jetstream, reach_jetstream, unanswered,
    unrouted, worth_retrying,
};
pub use live::{CATCH_UP, LiveInbox, caught_up_inbox, live_inbox};
pub use place::Place;
pub(crate) use publish::{EXPECTED_LAST_SUBJECT, out_of_reach, warn_uncaptured};
pub use publish::{
    Expected, Stored, explain, explain_full, explained, publish, publish_json, store, store_acked, store_expecting,
    store_in_hub, uncaptured,
};
pub(crate) use pull::settled;
pub use pull::{IDLE_HEARTBEAT, Pull, Settings, hand_back, pull, pull_anew};

/// How long the stream keeps messages, the sessions bucket a thread's session, and the attempts bucket a marker: a
/// message can be redelivered for as long as the stream keeps it.
pub const RETENTION: Duration = Duration::from_hours(30 * 24);

/// How long the `ANTS` stream drops a message repeating the `Nats-Msg-Id` of one it stored. A copy kept in a leaf's
/// outbox lands up to about two and a half minutes after the uplink is back, so it may follow its twin stored
/// directly by the length of an outage plus that: a day covers outages overnight.
pub const DUPLICATE_WINDOW: Duration = Duration::from_hours(24);

/// The server's clock now, as it stamps the answer to a stream info request for `stream`.
pub(crate) async fn server_now(js: &jetstream::Context, stream: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    #[derive(serde::Deserialize)]
    struct Info {
        ts: Option<chrono::DateTime<chrono::Utc>>,
        error: Option<serde_json::Value>,
    }
    let info = format!("STREAM.INFO.{stream}");
    let answer: Info = js.request(info, &serde_json::json!({})).await.context("asking the server for the time")?;
    if let Some(error) = answer.error {
        anyhow::bail!("the server answered {error} to a stream info request");
    }
    answer.ts.context("the server's stream info carries no time")
}

/// Whether `e` or one of its causes is JetStream refusing a write for want of room in its store: "insufficient
/// resources", err_code 10023.
pub fn is_store_full(e: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(e), |e| e.source())
        .any(|e| e.downcast_ref::<jetstream::Error>().is_some_and(|e| e.error_code() == jetstream::ErrorCode(10023)))
}

/// Whether `e` is JetStream refusing to store a message for want of room: its "insufficient resources" answer (code
/// 503, err_code 10023), as when the hub's file store reached `max_file_store`. Nothing is lost by waiting for room:
/// the same write succeeds once there is.
pub fn store_refused(e: &anyhow::Error) -> bool {
    is_store_full(e.as_ref())
}

/// Whether what failed with `e` may succeed when tried again: JetStream did not answer ([`unanswered`]) or had no room
/// ([`store_refused`]).
pub fn passing(e: &anyhow::Error) -> bool {
    store_refused(e) || unanswered(e)
}

/// Whether `e` is a publish refused for being larger than the server's `max_payload`: trying it again fails the same.
pub fn too_large(e: &anyhow::Error) -> bool {
    use async_nats::jetstream::context::{PublishError, PublishErrorKind};
    e.chain().any(|e| {
        e.downcast_ref::<PublishError>().is_some_and(|e| e.kind() == PublishErrorKind::MaxPayloadExceeded)
            || e.downcast_ref::<async_nats::PublishError>()
                .is_some_and(|e| e.kind() == async_nats::PublishErrorKind::MaxPayloadExceeded)
    })
}

/// The hub's JetStream does not answer, as behind a leaf node whose uplink is down: what was asked of it is neither
/// there nor missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutOfReach;

impl std::fmt::Display for OutOfReach {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the hub's JetStream is out of reach")
    }
}

impl std::error::Error for OutOfReach {}

/// Whether `e` says the hub's JetStream is [`OutOfReach`].
pub fn hub_out_of_reach(e: &anyhow::Error) -> bool {
    e.chain().any(<dyn std::error::Error>::is::<OutOfReach>)
}

/// Whether the hub's JetStream, in the domain of `js`, answers a request the credentials of every user and host allow
/// ([`reach_jetstream`]); false behind a leaf node whose uplink is down. A connection whose reply inboxes name neither
/// cannot ask that, and is taken to be in reach.
pub async fn in_reach(js: &jetstream::Context) -> bool {
    publish::own_consumer(&js.client().new_inbox()).is_none() || uncaptured(js).await
}

/// The most bytes a message, headers included, may have on the connection of `client` (the server's `max_payload`).
pub fn max_payload(client: &async_nats::Client) -> usize {
    client.server_info().max_payload
}

/// Ack `msg` and wait until the server confirms it. [`jetstream::Message::double_ack`] takes the "no responders"
/// status the client gets while a leaf node's uplink is down for a confirmation; this does not.
pub async fn double_ack(client: &async_nats::Client, msg: &jetstream::Message) -> Result<()> {
    let reply = msg.reply.clone().context("acking a message that is not from JetStream")?;
    relayed::request(client, reply, jetstream::AckKind::Ack.into()).await.context("acking")?;
    pull::settled(msg);
    Ok(())
}

/// Ack `msg` without waiting for the server to confirm it; a failure only logs, the message then coming back after its
/// ack wait.
pub async fn ack(msg: &jetstream::Message) {
    match msg.ack().await {
        Ok(()) => pull::settled(msg),
        Err(e) => tracing::warn!(subject = %msg.subject, error = %e, "acking a message"),
    }
}

/// Tell the server `msg` is still being worked on, so it does not redeliver it yet; a failure only logs.
pub async fn progress(msg: &jetstream::Message) {
    if let Err(e) = msg.ack_with(AckKind::Progress).await {
        tracing::warn!(error = %e, "progress ack");
    }
}

/// Wait for `work`, telling the server every `every` meanwhile that `msg` is still being worked on.
pub async fn in_progress<T>(msg: &jetstream::Message, every: Duration, work: impl Future<Output = T>) -> T {
    tokio::pin!(work);
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    loop {
        tokio::select! {
            done = &mut work => return done,
            _ = ticks.tick() => progress(msg).await,
        }
    }
}

/// Have the server deliver `msg` again, after `delay` if any, else at once; a failure only logs, the message then
/// coming back after its ack wait.
pub async fn nak(msg: &jetstream::Message, delay: Option<Duration>) {
    if let Err(e) = msg.ack_with(AckKind::Nak(delay)).await {
        tracing::warn!(error = %e, "nak");
    }
}

/// Have the server never deliver `msg` again; a failure only logs.
pub async fn term(msg: &jetstream::Message) {
    match msg.ack_with(AckKind::Term).await {
        Ok(()) => pull::settled(msg),
        Err(e) => tracing::warn!(error = %e, "terminating the message"),
    }
}

#[cfg(test)]
mod tests;
