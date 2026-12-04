//! `ants ant move ANT --to MACHINE`: the move order ([`AdminOp::Move`]) to the daemons of the two machines, which carry
//! it out together, each recording its own outcome; and `ants ant moves`, the moves in progress as both record them
//! ([`MoveRecord`]).

use std::collections::BTreeMap;
use std::time::Duration;

use ants_proto::{
    AdminOp, AdminOrder, AdminOutcome, LeftWork, MACHINES_BUCKET, Machine, MoveRecord, MoveReport, MoveStep, Moves,
    OrderState, UserId, Uuid, moves_key, subject,
};
use anyhow::{Context as _, Result, bail, ensure};
use async_nats::jetstream;
use chrono::{DateTime, Utc};
use clap_complete::engine::ArgValueCandidates;
use serde::Serialize;
use serde_json::{Map, Value};

use super::{Admin, POLL};
use crate::ants::machines;
use crate::completions;
use crate::connection::Nats;
use crate::serve::AntOptions;
use crate::text::ago;

/// How long the other machine's outcome is waited for once one machine refused the move.
const REFUSED_WAIT: Duration = Duration::from_secs(5);

/// The arguments of `ants ant move`, which `/move` of `ants chat` takes too.
#[derive(clap::Args, Debug)]
pub struct Args {
    #[arg(add = ArgValueCandidates::new(completions::ants))]
    pub ant: UserId,
    /// The machine to move the ant to.
    #[arg(long, value_name = "MACHINE")]
    pub to: Machine,
    /// The machine the ant is on (default: the one that last recorded serving it).
    #[arg(long)]
    pub machine: Option<Machine>,
    #[command(flatten)]
    pub options: Box<AntOptions>,
    /// Only check that the ant can move, and print what moves and what stays behind.
    #[arg(long)]
    pub check: bool,
    /// Move the ant even though its environment, harness arguments or MCP config name paths missing on the machine it
    /// moves to.
    #[arg(long)]
    pub ignore_missing: bool,
    /// How long to wait for the outcome (a duration such as 90s, 10m or 1h).
    #[arg(long, value_name = "DURATION", default_value = "40m", value_parser = ants_proto::duration::parse)]
    pub wait: Duration,
}

impl Args {
    pub fn order(self) -> Result<Order> {
        let Self { ant, to, machine, options, check, ignore_missing, wait } = self;
        let settings = super::add::settings(&ant, &options)?;
        Ok(Order { ant, to, machine, settings, check, ignore_missing, wait })
    }
}

/// A move to order: of `ant` from `machine`, else from the machine that last recorded serving it, with `settings` over
/// its own, the outcome waited for up to `wait`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Order {
    pub ant: UserId,
    pub to: Machine,
    pub machine: Option<Machine>,
    pub settings: Map<String, Value>,
    pub check: bool,
    pub ignore_missing: bool,
    pub wait: Duration,
}

/// `ants ant move`: send the order and wait for its outcome.
pub async fn run(nats: &Nats<'_>, args: Args) -> Result<()> {
    let order = args.order()?;
    let (_, js) = nats.connect("ants-ant-move").await?;
    println!("{}", order.send(&Admin::of(nats)?, &js).await?);
    Ok(())
}

impl Order {
    /// Send the order, signed by `admin`, to both machines, or again if it is under way already, and wait for both
    /// outcomes: what the move did, a line each, or how far it is. Fails when either machine refused it.
    pub async fn send(self, admin: &Admin, js: &jetstream::Context) -> Result<String> {
        let Self { ant, to, machine, settings, check, ignore_missing, wait } = self;
        let op = AdminOp::Move { to: to.clone(), settings, check, ignore_missing };
        let order = match sent_before(js, &admin.id, &ant, machine.as_ref(), &op).await? {
            Some(order) => order,
            None => {
                let machine = match machine {
                    Some(machine) => machine,
                    None => super::serving(js, &ant).await?,
                };
                ensure!(machine != to, "{ant} is on {to} already");
                admin.order(machine, &ant, op)?
            }
        };
        super::publish(js, &order).await?;
        Decided::wait(js, order, wait).await?.told(check)
    }
}

/// The last order of `op` by `admin` about `ant`, on `machine` if given, unless it ended: sent again it goes on, while
/// the machines would refuse another one.
async fn sent_before(
    js: &jetstream::Context,
    admin: &UserId,
    ant: &UserId,
    machine: Option<&Machine>,
    op: &AdminOp,
) -> Result<Option<AdminOrder>> {
    let same = |order: &AdminOrder| {
        order.admin == *admin && order.op == *op && machine.is_none_or(|machine| order.machine == *machine)
    };
    let Some(order) = super::stored(js, ant).await?.into_iter().map(|(_, order)| order).rfind(same) else {
        return Ok(None);
    };
    let decided = Decided::read(js, order).await?;
    let ended = decided.sides().iter().all(Side::settled) || decided.refusal().is_some();
    Ok((!ended).then_some(decided.order))
}

/// A move order with what the daemons of its machines recorded for it, by machine.
#[derive(Debug)]
struct Decided {
    order: AdminOrder,
    outcomes: BTreeMap<Machine, AdminOutcome>,
}

impl Decided {
    async fn read(js: &jetstream::Context, order: AdminOrder) -> Result<Self> {
        let filter = subject::kv(MACHINES_BUCKET, format_args!("*.{}.{}", order.ant, order.id));
        let mut outcomes = BTreeMap::new();
        for (key, payload) in machines::latest(js, &filter).await? {
            let Some((machine, ..)) = ants_proto::admin_outcome_of(&key) else { continue };
            outcomes.insert(machine, serde_json::from_slice(&payload).context("reading the order's outcome")?);
        }
        Ok(Self { order, outcomes })
    }

    /// Wait up to `wait` for both machines to apply or refuse `order`, and [`REFUSED_WAIT`] once one refused it.
    async fn wait(js: &jetstream::Context, order: AdminOrder, mut wait: Duration) -> Result<Self> {
        let started = tokio::time::Instant::now();
        let mut decided = Self { order, outcomes: BTreeMap::new() };
        loop {
            decided = Self::read(js, decided.order).await?;
            if decided.refusal().is_some() {
                wait = wait.min(started.elapsed() + REFUSED_WAIT);
            }
            if decided.sides().iter().all(Side::settled) || started.elapsed() >= wait {
                return Ok(decided);
            }
            tokio::time::sleep(POLL).await;
        }
    }

    /// The machine the ant leaves and the one it moves to.
    fn sides(&self) -> [Side<'_>; 2] {
        let from = &self.order.machine;
        let to = if let AdminOp::Move { to, .. } = &self.order.op { to } else { from };
        [from, to].map(|machine| Side { machine, outcome: self.outcomes.get(machine) })
    }

    /// Why either machine refused the move, told once when one only passes on the other's reason.
    fn refusal(&self) -> Option<String> {
        let [source, target] = self.sides();
        let told = |side: &Side<'_>| Some(format!("the daemon of {} refused: {}", side.machine, side.refused()?));
        match (source.refused(), target.refused()) {
            (Some(passed_on), Some(why)) if passed_on.contains(why) => told(&target),
            (Some(why), Some(passed_on)) if passed_on.contains(why) => told(&source),
            (Some(_), Some(_)) => Some(format!("{}; {}", told(&target)?, told(&source)?)),
            _ => told(&source).or_else(|| told(&target)),
        }
    }

    /// What came of the order, a line each; an error when a machine refused it.
    fn told(&self, check: bool) -> Result<String> {
        let [source, target] = self.sides();
        let (ant, from, to) = (&self.order.ant, source.machine, target.machine);
        if let Some(why) = self.refusal() {
            let verb = if check { "cannot move" } else { "did not move" };
            let open = [&source, &target].into_iter().find(|side| !side.settled());
            let open = open.map_or_default(|side| format!("; {}", side.open()));
            bail!("{ant} {verb} from {from} to {to}: {why}{open}");
        }
        if !target.settled() {
            return Ok(format!(
                "order {} sent; {}; {}: `ants ant moves` shows how far it is, and the same command again waits for it",
                self.order.id,
                source.open(),
                target.open()
            ));
        }
        let (left, taken) = (source.report(), target.report());
        let done = if check { "can move" } else { "moved" };
        let starts = if check { "" } else { "; its daemon there starts it" };
        let mut lines = vec![format!("{ant} {done} from {from} to {to}{starts}.")];
        lines.extend(taken.workdir.map(|dir| format!("Workdir on {to}: {}.", dir.display())));
        lines.extend(taken.home.map(|home| format!("Home on {to}: {}.", home.display())));
        if check && taken.size > 0 {
            lines.push(format!("To copy: about {}.", ants_client::attachments::size(taken.size)));
        }
        lines.extend(taken.busy.map(|busy| format!("Busy now, which the move waits 2m for: {busy}.")));
        lines.extend(
            taken.missing.iter().map(|m| format!("Missing on {to}: {}, named by {}.", m.path.display(), m.named_by)),
        );
        let work = if left.left.is_empty() { taken.left } else { left.left };
        lines.extend(work.iter().map(|work| left_line(work, from)));
        if !check {
            lines.extend(left.home.map(|home| format!("Old home on {from}, kept for 7 days: {}.", home.display())));
        }
        for (machine, notes) in [(to, taken.notes), (from, left.notes)] {
            lines.extend(notes.iter().map(|note| format!("{machine}: {note}")));
        }
        if !source.settled() && !check {
            lines.push(format!("{from} still removes what it had of {ant}: `ants ant moves` shows how far it is."));
        }
        Ok(lines.join("\n"))
    }
}

/// One machine of a move order, with the outcome its daemon recorded.
struct Side<'a> {
    machine: &'a Machine,
    outcome: Option<&'a AdminOutcome>,
}

impl Side<'_> {
    fn state(&self) -> OrderState {
        self.outcome.map_or(OrderState::Pending, |o| o.state)
    }

    fn settled(&self) -> bool {
        matches!(self.state(), OrderState::Applied | OrderState::Refused)
    }

    /// Why the machine refused, if it did.
    fn refused(&self) -> Option<&str> {
        self.outcome.filter(|o| o.state == OrderState::Refused).map(|o| super::reason(&o.reason))
    }

    /// Where it stands, unless it refused.
    fn open(&self) -> String {
        match self.state() {
            OrderState::Pending | OrderState::Held => format!("the daemon of {} has not taken it yet", self.machine),
            OrderState::Underway => format!("the daemon of {} carries it out", self.machine),
            OrderState::Applied | OrderState::Refused => format!("the daemon of {} is done with it", self.machine),
        }
    }

    fn report(&self) -> MoveReport {
        let result = self.outcome.and_then(|o| o.result.clone());
        result.and_then(|result| serde_json::from_value(result).ok()).unwrap_or_default()
    }
}

fn left_line(work: &LeftWork, from: &Machine) -> String {
    let uncommitted = work.uncommitted.then(|| "uncommitted changes".to_owned());
    let unpushed = (work.unpushed > 0).then(|| format!("{} commits on no remote", work.unpushed));
    let has: Vec<String> = uncommitted.into_iter().chain(unpushed).collect();
    format!("Left on {from}: {} on branch {} with {}.", work.path.display(), work.branch, has.join(" and "))
}

/// A move as its two machines record it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Move {
    pub order: Uuid,
    pub ant: UserId,
    pub admin: UserId,
    pub from: Machine,
    pub to: Machine,
    /// Whether it only checks that the ant can move.
    pub check: bool,
    pub started_at: DateTime<Utc>,
    /// When either machine last got further.
    pub updated_at: DateTime<Utc>,
    /// Where it stands on the machine the ant leaves; none before that machine's daemon took the order.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<Stands>,
    /// Where it stands on the machine the ant moves to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<Stands>,
}

/// Where a move stands on one machine.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Stands {
    pub step: MoveStep,
    /// Why it failed, or what the step is tried again for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub updated_at: DateTime<Utc>,
}

impl Move {
    /// Whether either machine still has something to do for it.
    pub fn in_progress(&self) -> bool {
        self.source.iter().chain(&self.target).any(|stands| !stands.step.ended())
    }

    /// Its two machines, the one the ant leaves first, with where it stands on each.
    pub fn sides(&self) -> [(&Machine, Option<&Stands>); 2] {
        [(&self.from, self.source.as_ref()), (&self.to, self.target.as_ref())]
    }

    /// What holds it up, as its machines tell.
    pub fn errors(&self) -> Vec<String> {
        let error =
            |(machine, stands): (&Machine, Option<&Stands>)| Some(format!("{machine}: {}", stands?.error.as_ref()?));
        self.sides().into_iter().filter_map(error).collect()
    }
}

/// The step a move stands at on a machine, in a word or two.
pub fn step(stands: Option<&Stands>) -> &'static str {
    stands.map_or("not taken", |stands| stands.step.as_str())
}

/// The machines' records of the moves they take part in, read with a human's credentials.
pub async fn records(js: &jetstream::Context) -> Result<Vec<MoveRecord>> {
    let mut records = Vec::new();
    for (key, payload) in machines::latest(js, &subject::all_machine_moves()).await? {
        match serde_json::from_slice::<Moves>(&payload) {
            Ok(Moves { moves }) => records.extend(moves.into_iter().filter(|m| moves_key(&m.machine) == key)),
            Err(e) => tracing::warn!(key, error = %e, "skipping a machine's malformed moves"),
        }
    }
    Ok(records)
}

/// The moves `records` are of, oldest first.
pub fn merged(records: Vec<MoveRecord>) -> Vec<Move> {
    let mut moves: BTreeMap<Uuid, Move> = BTreeMap::new();
    for record in records {
        let AdminOp::Move { to, check, .. } = &record.order.op else { continue };
        let one = moves.entry(record.order.id).or_insert_with(|| Move {
            order: record.order.id,
            ant: record.order.ant.clone(),
            admin: record.order.admin.clone(),
            from: record.order.machine.clone(),
            to: to.clone(),
            check: *check,
            started_at: record.started_at,
            updated_at: record.updated_at,
            source: None,
            target: None,
        });
        one.started_at = one.started_at.min(record.started_at);
        one.updated_at = one.updated_at.max(record.updated_at);
        let stands = Stands { step: record.step, error: record.error, updated_at: record.updated_at };
        if record.machine == one.from {
            one.source = Some(stands);
        } else if record.machine == one.to {
            one.target = Some(stands);
        }
    }
    moves.into_values().collect()
}

/// `ants ant moves`: the moves in progress, a table or with `json` one per line.
pub async fn show(nats: &Nats<'_>, json: bool) -> Result<()> {
    if !nats.me.role.is_human() {
        bail!("the credentials of {} are an ant's; `ants ant moves` reads what a human reads", nats.me.id);
    }
    let (_, js) = nats.connect("ants-ant-moves").await?;
    let mut moves = merged(records(&js).await?);
    moves.retain(Move::in_progress);
    if json {
        for one in &moves {
            println!("{}", serde_json::to_string(one)?);
        }
    } else if moves.is_empty() {
        println!("no moves of ants between machines in progress");
    } else {
        println!("{}", table(&moves, Utc::now()));
    }
    Ok(())
}

fn table(moves: &[Move], now: DateTime<Utc>) -> String {
    let header = ["ANT", "FROM", "TO", "STARTED", "BY", "NOTE"].map(str::to_owned);
    let rows: Vec<[String; 6]> = std::iter::once(header)
        .chain(moves.iter().map(|m| {
            let [from, to] = m.sides().map(|(machine, stands)| format!("{machine} ({})", step(stands)));
            let check = m.check.then(|| "only a check".to_owned());
            let note: Vec<String> = check.into_iter().chain(m.errors()).collect();
            [m.ant.to_string(), from, to, ago(m.started_at, now), m.admin.to_string(), note.join("; ")]
        }))
        .collect();
    crate::text::columns(&rows)
}

#[cfg(test)]
mod tests;
