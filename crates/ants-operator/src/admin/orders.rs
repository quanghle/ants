//! The admin orders to an ant ([`AdminOrder`]): sending one, signed with an admin's device credentials, and waiting
//! for its outcome, which the daemon of the ant's machine records ([`AdminOutcome`]); and listing the orders to an ant
//! with where each stands (`ants ant orders`).

pub mod add;
pub mod clone;
pub mod moves;
pub mod retire;

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use ants_client::text::admin_order_table;
use ants_daemon::bus;
use ants_daemon::stream::reading::{self, Reading};
use ants_proto::{
    ADMIN_TAG, AdminOp, AdminOrder, AdminOrderHistory, AdminOrderItem, AdminOutcome, AdminProof, MACHINES_BUCKET,
    Machine, OrderState, UserId, subject,
};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream::context::PublishErrorKind;
use async_nats::jetstream::{self, consumer::DeliverPolicy};
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;

use crate::connection::Nats;
use crate::{ants::machines, auth};

/// How often [`Admin::send`] looks for the outcome of the order it sent.
pub(crate) const POLL: Duration = if cfg!(test) { Duration::from_millis(10) } else { Duration::from_millis(250) };

/// The credentials that sign an order: a human's device's, carrying the admin role.
fn admin_creds<'a>(nats: &Nats<'a>) -> Result<&'a Path> {
    match nats.creds {
        Some(creds) if nats.me.role.is_human() && nats.device.is_some() => Ok(creds),
        _ => bail!(
            "an admin order needs a human device's admin credentials (`ants-server auth user NAME --human --admin`)"
        ),
    }
}

/// Whether `nats` has a human device's credentials whose user JWT carries the admin role, which admin orders need.
pub fn is_admin(nats: &Nats<'_>) -> bool {
    let Ok(creds) = admin_creds(nats) else { return false };
    auth::read_creds(creds).is_ok_and(|(jwt, _)| carries_admin(&jwt, creds).unwrap_or(false))
}

/// Whether the user JWT `jwt`, of the credentials `creds`, carries the admin role.
fn carries_admin(jwt: &str, creds: &Path) -> Result<bool> {
    let (_, claims) = ants_proto::verified_jwt(jwt).with_context(|| format!("credentials {}", creds.display()))?;
    let tags = claims["nats"]["tags"].as_array().map_or(&[][..], Vec::as_slice);
    Ok(tags.iter().any(|tag| tag.as_str() == Some(ADMIN_TAG)))
}

/// What came of an order sent, when the wait for its outcome ended.
#[derive(Debug, Clone, PartialEq)]
pub enum Sent {
    /// The daemon of the order's machine has not decided it: it has not taken it yet, or holds it for a human's word.
    Pending(AdminOrder),
    Applied(AdminOrder, AdminOutcome),
    /// Refused, for the reason its outcome tells.
    Refused(AdminOrder, AdminOutcome),
}

impl Sent {
    /// `order` with the `outcome` recorded for it, if any.
    pub(crate) fn of(order: AdminOrder, outcome: Option<AdminOutcome>) -> Self {
        match outcome {
            None => Self::Pending(order),
            Some(outcome) => match outcome.state {
                OrderState::Pending | OrderState::Held | OrderState::Underway => Self::Pending(order),
                OrderState::Applied => Self::Applied(order, outcome),
                OrderState::Refused => Self::Refused(order, outcome),
            },
        }
    }
}

/// How [`Admin::ask`] words an order the daemon did not answer, refused or answered with no result.
pub struct Asked<'a> {
    /// What the daemon does only while online, as in "it reads MCP servers only while online".
    pub online: &'a str,
    /// How long an order waits before the daemon refuses it as stale.
    pub fresh: chrono::Duration,
    /// What the order asks the daemon to do, as in "read the memories of dev-a".
    pub to: &'a str,
    /// What an answer without a result lacks, as in "a result".
    pub lacking: &'a str,
}

/// The admin whose device credentials sign the orders it sends, apart from the connection that sends them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admin {
    pub id: UserId,
    creds: PathBuf,
}

impl Admin {
    /// The human of `nats`, if its credentials are a device's.
    pub fn of(nats: &Nats<'_>) -> Result<Self> {
        Ok(Self { id: nats.me.id.clone(), creds: admin_creds(nats)?.to_owned() })
    }

    /// Send `op` about `ant` to the daemon of `machine`, else of the machine that last recorded serving it, signed
    /// with these credentials, once the hub's stream has stored it; then wait up to `wait` for its outcome: pending
    /// when there is none then, as the order stays until the machine's daemon takes it.
    pub async fn send(
        &self,
        js: &jetstream::Context,
        machine: Option<Machine>,
        ant: &UserId,
        op: AdminOp,
        wait: Duration,
    ) -> Result<Sent> {
        let (order, outcome) = self.outcome_of(js, machine, ant, op, wait).await?;
        Ok(Sent::of(order, outcome))
    }

    /// [`Admin::send`] an order that reads, `op`, and take the result of its outcome as the answer; an order
    /// unanswered within `wait`, refused or applied with no result is an error, worded by `asked`.
    pub async fn ask<T: DeserializeOwned>(
        &self,
        js: &jetstream::Context,
        machine: Option<Machine>,
        ant: &UserId,
        op: AdminOp,
        wait: Duration,
        asked: &Asked<'_>,
    ) -> Result<T> {
        match self.send(js, machine, ant, op, wait).await? {
            Sent::Pending(order) => bail!(
                "the daemon of {} did not answer within {}s: {}, and the order is refused as stale once it waited {}m",
                order.machine,
                wait.as_secs(),
                asked.online,
                asked.fresh.num_minutes()
            ),
            Sent::Applied(order, outcome) => match outcome.result {
                Some(result) => Ok(serde_json::from_value(result)?),
                None => bail!("the daemon of {} answered without {}", order.machine, asked.lacking),
            },
            Sent::Refused(order, outcome) => {
                bail!("the daemon of {} refused to {}: {}", order.machine, asked.to, reason(&outcome.reason))
            }
        }
    }

    /// The order sent as [`Admin::send`] sends it, with the outcome recorded for it within `wait`, as recorded.
    async fn outcome_of(
        &self,
        js: &jetstream::Context,
        machine: Option<Machine>,
        ant: &UserId,
        op: AdminOp,
        wait: Duration,
    ) -> Result<(AdminOrder, Option<AdminOutcome>)> {
        let machine = match machine {
            Some(machine) => machine,
            None => serving(js, ant).await?,
        };
        sent(js, self.order(machine, ant, op)?, wait).await
    }

    /// The admin of `nats`, when its credentials are a human device's carrying the admin role ([`is_admin`]): the one
    /// to prove the role when answering a wait on another ([`Admin::prove`]).
    pub fn proving(nats: &Nats<'_>) -> Option<Self> {
        is_admin(nats).then(|| Self::of(nats).ok()).flatten()
    }

    /// The proof that these credentials, an admin device's, signed `payload`: a carrier's signed bytes, such as
    /// [`ants_proto::TaskRequest::admin_signed`].
    pub fn prove(&self, payload: &[u8]) -> Result<AdminProof> {
        let (credentials, key) = auth::read_creds(&self.creds)?;
        Ok(AdminProof { signature: auth::sign(&key, payload)?, credentials })
    }

    /// The order of `op` about `ant` to the daemon of `machine`, signed with these credentials.
    fn order(&self, machine: Machine, ant: &UserId, op: AdminOp) -> Result<AdminOrder> {
        let creds = &self.creds;
        let (jwt, key) = auth::read_creds(creds)?;
        if !carries_admin(&jwt, creds)? {
            bail!(
                "the credentials of {} carry no admin role: `ants-server auth user NAME --human --admin` issues them",
                self.id
            );
        }
        let mut order = AdminOrder::new(self.id.clone(), machine, ant.clone(), op, jwt);
        order.signature = auth::sign(&key, &order.signed())?;
        Ok(order)
    }
}

/// The machine that last recorded serving `ant`, or why none: no machine lists it, or no machine recorded itself.
async fn serving(js: &jetstream::Context, ant: &UserId) -> Result<Machine> {
    let records = machines::list(js).await?;
    if let Some(record) = ants_proto::machines_of(&records, ant).into_iter().next() {
        return Ok(record.machine.clone());
    }
    if records.is_empty() {
        bail!(
            "no machine recorded serving {ant}: a machine's daemon records the ants it serves once it runs with host credentials"
        );
    }
    bail!(
        "no machine lists {ant}: it was retired, never added or its name is misspelt; `ants machines` shows the ants \
         each machine serves"
    )
}

/// Publish the signed `order` and wait up to `wait` for its outcome.
async fn sent(
    js: &jetstream::Context,
    order: AdminOrder,
    wait: Duration,
) -> Result<(AdminOrder, Option<AdminOutcome>)> {
    publish(js, &order).await?;
    let started = tokio::time::Instant::now();
    loop {
        if let Some(outcome) = outcome(js, &order).await? {
            return Ok((order, Some(outcome)));
        }
        if started.elapsed() >= wait {
            return Ok((order, None));
        }
        tokio::time::sleep(POLL).await;
    }
}

/// What a command says of `order` still pending when it stopped waiting.
pub(crate) fn pending_note(order: &AdminOrder) -> String {
    format!(
        "order {} sent; the daemon of {} has not decided it yet: `ants ant orders {}` shows its outcome",
        order.id, order.machine, order.ant
    )
}

/// Why the daemon refused an order, as the `reason` of its outcome says.
pub(crate) fn reason(reason: &Option<String>) -> &str {
    reason.as_deref().unwrap_or("no reason given")
}

/// Publish `order` to the hub's stream on each of its subjects and wait until the stream stored it there. No outbox
/// keeps an order: while the hub is out of reach, as when the uplink of the machine's leaf node is down, sending it
/// fails. Published again, it is carried out once.
async fn publish(js: &jetstream::Context, order: &AdminOrder) -> Result<()> {
    publish_on(js, order, &order.subject()).await?;
    for subject in &order.subjects()[1..] {
        publish_on(js, order, subject).await.with_context(|| {
            format!(
                "order {} is stored for {} alone and does nothing until its other machine has it: give the same \
                 command again, which sends the same order again",
                order.id, order.machine
            )
        })?;
    }
    Ok(())
}

/// Publish `order` on `subject`, one of its own.
async fn publish_on(js: &jetstream::Context, order: &AdminOrder, subject: &str) -> Result<()> {
    let message = jetstream::message::PublishMessage::build()
        .payload(serde_json::to_vec(order)?.into())
        .message_id(order.message_id(subject));
    let stored = async { js.send_publish(subject.to_owned(), message).await?.await };
    let e = match stored.await {
        Ok(_) => return Ok(()),
        Err(e) => e,
    };
    let uncaptured = e.kind() == PublishErrorKind::StreamNotFound && bus::uncaptured(js).await;
    let unsent = match e.kind() {
        PublishErrorKind::StreamNotFound if !uncaptured => format!(
            "the hub is out of reach, as when the uplink of this machine's leaf node is down: order {} was not stored, \
             and no outbox keeps an admin order to send later; send it again once the hub is in reach",
            order.id
        ),
        PublishErrorKind::TimedOut => format!(
            "the hub's stream did not say in time whether it stored order {}: `ants ant orders {}` lists it if it did",
            order.id, order.ant
        ),
        _ => "sending the admin order".to_owned(),
    };
    Err(bus::explained(e, subject, uncaptured)).context(unsent)
}

/// The outcome the daemon of `order`'s machine recorded, if any yet.
pub async fn outcome(js: &jetstream::Context, order: &AdminOrder) -> Result<Option<AdminOutcome>> {
    let filter = subject::kv(MACHINES_BUCKET, order.outcome_key());
    let found = machines::latest(js, &filter).await?.into_iter().next();
    found.map(|(_, payload)| serde_json::from_slice(&payload).context("reading the order's outcome")).transpose()
}

/// An order to an ant and where it stands.
pub type Listed = AdminOrderItem;

/// The orders to `ant`, oldest first, read with a human's credentials: those its machines' daemons decided, as they
/// recorded them, and those still waiting in the hub's stream for their machine, pending.
pub async fn orders_of(js: &jetstream::Context, ant: &UserId) -> Result<Vec<Listed>> {
    let mut listed = AdminOrderHistory::default();
    for (key, payload) in machines::latest(js, &subject::admin_outcomes_of(ant)).await? {
        match serde_json::from_slice::<AdminOutcome>(&payload) {
            Ok(outcome) => listed.record(&key, ant, outcome),
            Err(e) => tracing::warn!(key, error = %e, "skipping a malformed order outcome"),
        }
    }
    for (machine, order) in stored(js, ant).await? {
        listed.pending(order, machine, ant);
    }
    Ok(listed.items())
}

/// The orders to `ant` the hub's stream keeps, oldest first, each with the machine of the subject it came on.
async fn stored(js: &jetstream::Context, ant: &UserId) -> Result<Vec<(Machine, AdminOrder)>> {
    let mut stored = Vec::new();
    reading::read_back(
        js,
        "",
        Reading::Gets,
        &subject::admin_orders_to(ant),
        DeliverPolicy::All,
        |_, _, subject, payload| {
            if let Some((machine, found_ant)) = subject::parse_admin_order(subject)
                && found_ant == *ant
            {
                match serde_json::from_slice(payload) {
                    Ok(order) => stored.push((machine, order)),
                    Err(error) => tracing::warn!(subject, %error, "skipping a malformed admin order"),
                }
            }
            ControlFlow::Continue(())
        },
    )
    .await
    .context("reading the admin orders in the hub's stream")?;
    Ok(stored)
}

/// `ants ant orders ANT`: the orders to `ant`, a table or with `json` one per line.
pub async fn show(nats: &Nats<'_>, ant: &UserId, json: bool) -> Result<()> {
    if !nats.me.role.is_human() {
        bail!("the credentials of {} are an ant's; `ants ant orders` reads what a human reads", nats.me.id);
    }
    let (_, js) = nats.connect("ants-orders").await?;
    let orders = orders_of(&js, ant).await?;
    if json {
        for order in &orders {
            println!("{}", serde_json::to_string(order)?);
        }
    } else if orders.is_empty() {
        println!("no admin orders to {ant}");
    } else {
        println!("{}", table(&orders, SystemTime::now().into()));
    }
    Ok(())
}

pub(crate) fn table(orders: &[Listed], now: DateTime<Utc>) -> String {
    admin_order_table(orders, now)
}

#[cfg(test)]
pub(crate) mod tests;
