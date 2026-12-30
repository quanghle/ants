//! Shared trail run grammar.
use crate::text::{after_colon, ago, one_line};
use ants_proto::api::Spent;
use ants_proto::provider::Starter;
use ants_proto::{
    CallAnswer, GotoArgs, JournalEntry, LegVia, NavigationWait, PendingCall, QueuedCall, RunDetour, RunState, ThreadId,
    TrailFunction, TrailLeg, TrailRating, TrailRun, UserId,
};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::str::FromStr;

const MAX_SHOWN_REASON: usize = 200;

fn local(at: DateTime<Utc>) -> String {
    at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M").to_string()
}

/// Evidence the two hosts render together.
#[derive(Debug, Clone, Copy)]
pub struct Detail<'a> {
    pub run: &'a TrailRun,
    pub pending: &'a [PendingCall],
    pub queued: &'a [QueuedCall],
    pub journal: &'a [JournalEntry],
    pub children: &'a [TrailRun],
    pub ratings: &'a [TrailRating],
    pub navigation: Option<&'a NavigationWait>,
    pub spend: Option<&'a str>,
}

/// What the step threads of a run spent, in all, by ant and by the ants that counted nothing.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct RunSpend {
    #[serde(flatten)]
    pub total: Spent,
    /// The ants that spent anything, by name.
    pub by_ant: Vec<AntSpent>,
    /// The ants its agent() steps went to that counted no spend on their threads.
    pub uncounted: Vec<UserId>,
}

/// What one ant spent on a run's step threads.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct AntSpent {
    pub ant: UserId,
    #[serde(flatten)]
    pub spent: Spent,
}

/// Whether a recorded step's recipient is an ant the run asked, not a human() call's owner.
pub fn step_to_ant(
    call: u32,
    to: &UserId,
    owner: Option<&UserId>,
    journal: &[JournalEntry],
    pending: &[PendingCall],
) -> bool {
    let function = journal
        .iter()
        .find(|entry| entry.call == call)
        .map(|entry| entry.function)
        .or_else(|| pending.iter().find(|entry| entry.call == call).map(|entry| entry.function));
    match function {
        Some(function) => function == TrailFunction::Agent,
        None => owner != Some(to),
    }
}

/// The spend of each step thread, by ant, and the ants asked by agent() calls that counted nothing.
pub fn run_spend(spent: &HashMap<ThreadId, Vec<(UserId, Spent)>>, asked: &BTreeSet<UserId>) -> RunSpend {
    let mut by_ant: BTreeMap<UserId, Spent> = BTreeMap::new();
    for (ant, s) in spent.values().flatten() {
        *by_ant.entry(ant.clone()).or_default() += *s;
    }
    by_ant.retain(|_, s| s.tokens > 0 || s.cost > 0.0);
    let mut total = Spent::default();
    by_ant.values().for_each(|s| total += *s);
    let uncounted = asked.iter().filter(|ant| !by_ant.contains_key(*ant)).cloned().collect();
    let by_ant = by_ant.into_iter().map(|(ant, spent)| AntSpent { ant, spent }).collect();
    RunSpend { total, by_ant, uncounted }
}

/// What a run's step threads spent, in all and by ant, and the ants of its steps that counted none.
pub fn spent(spend: &RunSpend) -> String {
    let RunSpend { total, by_ant, uncounted } = spend;
    let mut out = format!("spent on its step threads: {} tokens, cost {:.2}", total.tokens, total.cost);
    match &by_ant[..] {
        [] => {}
        [one] => {
            let _ = write!(out, ", all by {}", one.ant);
        }
        all => {
            let by: Vec<String> =
                all.iter().map(|a| format!("{} {} tokens, cost {:.2}", a.ant, a.spent.tokens, a.spent.cost)).collect();
            let _ = write!(out, " ({})", by.join("; "));
        }
    }
    out.push('\n');
    if !uncounted.is_empty() {
        let names: Vec<&str> = uncounted.iter().map(UserId::as_str).collect();
        let _ = writeln!(out, "counted no spend, as a harness reporting none: {}", names.join(", "));
    }
    out
}

/// The public run listing in columns, shared with chat.
pub fn table(runs: &[ants_proto::TrailRun], now: chrono::DateTime<chrono::Utc>) -> String {
    table_with(runs, now, None)
}

/// A table with an optional rating column supplied by either host.
pub fn table_with(
    runs: &[ants_proto::TrailRun],
    now: chrono::DateTime<chrono::Utc>,
    rating: Option<&dyn Fn(&ants_proto::TrailRun) -> String>,
) -> String {
    let mut rows = vec![
        ["RUN", "TRAIL", "CONDUCTOR", "OWNER", "STATE", "PHASE", "STEPS", "TURNS", "STARTED", "ENDED"]
            .map(str::to_owned)
            .to_vec(),
    ];
    if rating.is_some() {
        rows[0].push("RATED".into());
    }
    for run in runs {
        let trail = if run.route.len() > 1 {
            run.legs_text()
        } else if run.route.is_empty() && run.goal.is_some() {
            "goal".into()
        } else {
            run.first_trail().map_or_else(|| "inline".to_owned(), ToString::to_string)
        };
        let state = run
            .navigation
            .as_ref()
            .filter(|_| !run.finished())
            .map_or_else(|| run.state.name().to_owned(), |nav| format!("{} ({})", run.state.name(), nav.kind.as_str()));
        let mut row = vec![
            run.run.to_string(),
            trail,
            run.conductor.to_string(),
            run.owner.as_ref().map_or_else(|| "-".into(), ToString::to_string),
            state,
            run.phase.as_deref().map_or_else(|| "-".into(), |p| ants_proto::one_line(p, 30)),
            format!("{}/{}", run.steps, run.limits.steps),
            format!("{}/{}", run.turns, run.limits.turns),
            crate::text::ago(run.started_at, now),
            run.ended_at.map_or_else(|| "-".into(), |at| crate::text::ago(at, now)),
        ];
        if let Some(rating) = rating {
            row.push(rating(run));
        }
        rows.push(row);
    }
    crate::text::columns(&rows)
}

/// What a call of `function` with `args` asks, in short: its label ([`TrailFunction::label`]), else its prompt or
/// questions.
pub fn gist(function: TrailFunction, args: &Value) -> String {
    let text = function.label(args).unwrap_or_else(|| {
        ["prompt", "questions"]
            .iter()
            .find_map(|key| args.get(key))
            .map_or_else(|| args.to_string(), |value| value.as_str().map_or_else(|| value.to_string(), str::to_owned))
    });
    one_line(&text, 60)
}

/// Where a goto() call asks to go: its trail, else the run's own, at its waypoint, else the trail's start.
pub fn destination(args: &Value) -> String {
    let GotoArgs { trail, at, .. } = GotoArgs::of(args).unwrap_or_default();
    let trail = trail.map_or_else(|| "the same trail".to_owned(), |t| format!("trail {t}"));
    let at = at.map_or_else(|| "its start".to_owned(), |at| format!("waypoint {at}"));
    one_line(&format!("{trail} at {at}"), 60)
}

/// Where `leg` entered its trail.
pub fn entered(leg: &TrailLeg) -> String {
    let trail = leg.trail.as_ref().map_or_else(|| "the inline script".to_owned(), |t| format!("trail {t}"));
    match &leg.at {
        Some(at) => format!("{trail} at waypoint {at}"),
        None => format!("{trail} at its start"),
    }
}

/// Whom an agent call asks: the ant it names, else the capability, else the conductor itself.
fn whom(args: &Value) -> String {
    match (args.get("ant").and_then(Value::as_str), args.get("capability").and_then(Value::as_str)) {
        (Some(ant), _) => one_line(ant, 60),
        (None, Some(capability)) => format!("capability {}", one_line(capability, 60)),
        (None, None) => "-".to_owned(),
    }
}

/// Who started the run's thread.
fn starter(by: &Starter) -> String {
    match by {
        Starter::Human { user } => format!("human {user}"),
        Starter::Ant { user } => format!("ant {user}"),
        Starter::Webhook { user } => format!("webhook {user}, untrusted"),
        Starter::Review { user } => format!("ant {user}, asking a review, untrusted"),
        Starter::Provider { name } => format!("provider {name}"),
        Starter::Unknown => "someone of a kind not known, untrusted".to_owned(),
    }
}

/// A row per leg of a run's route, counted from 0: its trail, the waypoint it entered at, the move that led there
/// ([`via`]), when it started, the steps it sent, and the state it took after the first.
fn legs(route: &[TrailLeg]) -> Vec<[String; 7]> {
    route
        .iter()
        .enumerate()
        .map(|(at, leg)| {
            let input = if at == 0 { String::new() } else { format!("state {}", one_line(&leg.args.to_string(), 60)) };
            [
                at.to_string(),
                leg.trail.as_ref().map_or_else(|| "inline".to_owned(), ToString::to_string),
                leg.at.clone().unwrap_or_else(|| "start".to_owned()),
                via(&leg.via),
                format!("started {}", local(leg.started_at)),
                format!("steps {}", leg.steps),
                input,
            ]
        })
        .collect()
}

/// The move that led to a leg: its kind and who made it, the outcome of the place left, and its reason in a line of
/// at most [`MAX_SHOWN_REASON`] characters, as in `via switch by dev-a, outcome bug: flaky test, bisect first`.
fn via(via: &LegVia) -> String {
    let mut out = format!("via {} by {}", via.kind.as_str(), via.by);
    if let Some(outcome) = &via.outcome {
        let _ = write!(out, ", outcome {outcome}");
    }
    if let Some(reason) = &via.reason {
        let _ = write!(out, ": {}", one_line(reason, MAX_SHOWN_REASON));
    }
    out
}

/// A row per detour of a run: the leg and step it was taken answering, its trail, who took it and why, its run, and
/// what came of it.
fn detours(detours: &[RunDetour]) -> Vec<[String; 5]> {
    detours
        .iter()
        .map(|d| {
            let trail = d.trail.as_ref().map_or_else(|| "inline".to_owned(), ToString::to_string);
            let result = match (&d.result, d.nested) {
                (Some(result), _) => one_line(result, MAX_SHOWN_REASON),
                (None, true) => "its own run".to_owned(),
                (None, false) => "under way".to_owned(),
            };
            [
                format!("leg {} call {}", d.leg, d.call),
                trail,
                format!("by {}: {}", d.by, one_line(&d.reason, MAX_SHOWN_REASON)),
                format!("run {}", d.run),
                result,
            ]
        })
        .collect()
}

/// A row per child run: its id, its route, its state and the call it answers.
fn children(children: &[TrailRun]) -> Vec<[String; 4]> {
    children
        .iter()
        .map(|child| {
            let call = child.parent.as_ref().map_or_default(|parent| format!("call {}", parent.call));
            [child.run.to_string(), child.legs_text(), child.state.name().to_owned(), call]
        })
        .collect()
}

/// The route of the run `r`: in a line, then a row per leg, its detours and the return points it keeps.
fn route(r: &TrailRun) -> String {
    let mut out = format!("\nroute: {}\n", r.route_text());
    out.push_str(&indented(&crate::text::columns(&legs(&r.route))));
    if !r.detours.is_empty() {
        out.push_str("\ndetours:\n");
        out.push_str(&indented(&crate::text::columns(&detours(&r.detours))));
    }
    for point in r.returns.iter().rev() {
        let back = r.route.get(point.leg as usize).and_then(|leg| leg.trail.as_ref());
        let trail = back.map_or_else(|| "the inline script".to_owned(), |t| format!("trail {t}"));
        let _ = writeln!(
            out,
            "returns to {trail} at {} once its route ends, by {}: {}",
            point.at,
            point.by,
            one_line(&point.reason, MAX_SHOWN_REASON)
        );
    }
    out
}

/// How the run `r` stands, a line each: its state, its phase, and its wait on its navigator, `navigation`.
fn standing(r: &TrailRun, navigation: Option<&NavigationWait>, now: DateTime<Utc>) -> String {
    let mut out = match &r.state {
        RunState::Stopped { by } => format!("state: stopped by {by}\n"),
        RunState::Done { result } => format!("state: done, result: {}\n", one_line(&result.to_string(), usize::MAX)),
        RunState::Failed { error, limit: Some(limit), .. } => {
            format!("state: failed on its {limit} limit:{}\n", after_colon(error))
        }
        RunState::Failed { error, limit: None, .. } => format!("state: failed:{}\n", after_colon(error)),
        other => format!("state: {}\n", other.name()),
    };
    if let Some(phase) = &r.phase {
        let _ = writeln!(out, "phase: {}", one_line(phase, usize::MAX));
    }
    if let Some(wait) = navigation {
        let asked = ago(wait.navigation.since, now);
        let _ = writeln!(out, "navigation: {}", ants_client::trails::waits::line(wait, &asked));
    }
    out
}

/// The run's header, limits, route, child runs, pending and queued calls and journal.
pub fn render(detail: Detail<'_>, now: DateTime<Utc>) -> String {
    let Detail { run: r, pending, queued, journal, children: kids, ratings, spend, navigation } = detail;
    let mut out = match (&r.goal, r.first_trail()) {
        (Some(goal), _) => format!("run {} for the goal {goal:?}\n", r.run),
        (None, Some(trail)) => format!("run {} of trail {trail}\n", r.run),
        (None, None) => format!("run {} of an inline script\n", r.run),
    };
    let owner = r.owner.as_ref().map_or_else(|| "no owner".to_owned(), |o| format!("owner {o}"));
    let channel = r.origin.channel.as_ref().map_or_default(|c| format!(" in #{c}"));
    let _ = writeln!(
        out,
        "conductor {}, {owner}, on thread {} started by {}{channel}",
        r.conductor,
        r.thread,
        starter(&r.origin.by)
    );
    if let Some(parent) = &r.parent {
        let _ = writeln!(out, "child run answering call {} of run {}", parent.call, parent.run);
    }
    if let Some(from) = &r.spends_from {
        let _ = writeln!(
            out,
            "started answering call {} of run {} of {}, spending from that run's grant of {} steps and {} turns",
            from.call, from.run, from.conductor, from.bounds.steps, from.bounds.turns
        );
    }
    out.push_str(&standing(r, navigation, now));
    let _ =
        write!(out, "started {} ({}), updated {}", local(r.started_at), ago(r.started_at, now), ago(r.updated_at, now));
    if let Some(at) = r.ended_at {
        let _ = write!(out, ", ended {} ({})", local(at), ago(at, now));
    }
    out.push('\n');
    let l = &r.limits;
    let _ = writeln!(
        out,
        "limits: steps {} of {}, turns {} of {}, {} steps at once, wall time {}, compute {} between suspensions, \
         session {} KiB",
        r.steps,
        l.steps,
        r.turns,
        l.turns,
        l.concurrency,
        ants_proto::duration::format(l.wall_time()),
        ants_proto::duration::format(l.compute()),
        l.session_bytes / 1024
    );
    out.push_str(spend.unwrap_or_default());
    let args = r.route.first().map_or(&Value::Null, |leg| &leg.args);
    if !args.is_null() {
        let _ = writeln!(out, "args: {}", one_line(&args.to_string(), 200));
    }
    out.push_str(&route(r));
    if !kids.is_empty() {
        out.push_str("\nchild runs:\n");
        out.push_str(&indented(&crate::text::columns(&children(kids))));
    }
    if !pending.is_empty() {
        out.push_str("\npending calls:\n");
        let rows: Vec<[String; 6]> = pending
            .iter()
            .map(|c| {
                [
                    c.call.to_string(),
                    c.function.name().to_owned(),
                    waits_on(c),
                    format!("sent {}", ago(c.sent_at, now)),
                    format!("thread {}", c.thread),
                    gist(c.function, &c.args),
                ]
            })
            .collect();
        out.push_str(&indented(&crate::text::columns(&rows)));
    }
    if !queued.is_empty() {
        out.push_str("\nqueued calls:\n");
        let row = |c: &QueuedCall| [c.call.to_string(), c.function.name().to_owned(), gist(c.function, &c.args)];
        let rows: Vec<[String; 3]> = queued.iter().map(row).collect();
        out.push_str(&indented(&crate::text::columns(&rows)));
    }
    if !journal.is_empty() {
        out.push_str("\njournal:\n");
        out.push_str(&indented(&crate::text::columns(&answered(r, journal))));
    }
    if !ratings.is_empty() {
        out.push_str(&crate::trails::ratings::of_run_section(ratings, now));
    }
    out
}

/// What the pending call `call` waits on: its child run, else whom its step went to, and the human that one asked.
fn waits_on(call: &PendingCall) -> String {
    match call.child() {
        Some(child) => format!("run {child}"),
        None if call.asked => format!("to {}, waiting on a human it asked", call.to),
        None => format!("to {}", call.to),
    }
}

/// A row per call of the journal of `run`: its function, whom it asked, what, and its answer.
fn answered(run: &TrailRun, journal: &[JournalEntry]) -> Vec<[String; 5]> {
    journal
        .iter()
        .map(|e| {
            let answer = match &e.answer {
                CallAnswer::Ok(value) => {
                    format!("ok: {}", one_line(&value.as_str().map_or_else(|| value.to_string(), str::to_owned), 40))
                }
                CallAnswer::Error(error) => format!("error: {}", one_line(error, 60)),
            };
            let whom = match e.function {
                TrailFunction::Agent => whom(&e.args),
                TrailFunction::Human => run.owner.as_ref().map_or_else(|| "-".to_owned(), ToString::to_string),
                TrailFunction::Trail
                | TrailFunction::Goto
                | TrailFunction::Fork
                | TrailFunction::Command
                | TrailFunction::ReadFile
                | TrailFunction::Bd
                | TrailFunction::Thread => run.conductor.to_string(),
            };
            let gist = if e.function == TrailFunction::Goto { destination(&e.args) } else { gist(e.function, &e.args) };
            [e.call.to_string(), e.function.name().to_owned(), whom, gist, answer]
        })
        .collect()
}

fn indented(text: &str) -> String {
    text.lines().map(|line| format!("  {line}\n")).collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pick(String);

impl Pick {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn starts(&self, run: &ants_proto::RunId) -> bool {
        run.as_str().starts_with(&self.0)
    }
}

impl FromStr for Pick {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.to_ascii_lowercase();
        if s.is_empty() || s.len() > 36 || !s.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            return Err("a run's id, or a unique start of one, is hex digits and '-'".to_owned());
        }
        Ok(Self(s))
    }
}

impl std::fmt::Display for Pick {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run() -> TrailRun {
        serde_json::from_value(serde_json::json!({
            "run": ants_proto::Uuid::new_v4(), "conductor": "dev", "route": [], "thread": ants_proto::ThreadId::generate(),
            "origin": {"by": {"kind": "human", "user": "alice"}}, "limits": ants_proto::TrailLimits::default(),
            "state": "running", "steps": 0, "turns": 0, "started_at": chrono::Utc::now(), "updated_at": chrono::Utc::now()
        })).unwrap()
    }

    #[test]
    fn run_detail_prints_the_owner_once_and_does_not_invent_one() {
        let mut run = run();
        run.owner = Some("alice".parse().unwrap());
        let detail = |run: &TrailRun| {
            render(
                Detail {
                    run,
                    pending: &[],
                    queued: &[],
                    journal: &[],
                    children: &[],
                    ratings: &[],
                    navigation: None,
                    spend: None,
                },
                Utc::now(),
            )
        };
        let text = detail(&run);
        assert_eq!(text.matches("owner alice").count(), 1, "{text}");
        assert_eq!(text.matches("alice").count(), 2, "{text}");
        run.owner = None;
        let text = detail(&run);
        assert!(!text.contains("owner alice"), "{text}");
        assert!(text.contains("no owner"), "{text}");
    }

    #[test]
    fn full_run_detail_renders_journal_pending_queued_and_children_but_no_empty_sections() {
        let run = run();
        let mut child = self::run();
        child.parent =
            Some(ants_proto::TrailParent { run: run.run.clone(), call: 3, origin_thread: run.thread.clone() });
        let pending = PendingCall {
            call: 2,
            function: TrailFunction::Agent,
            args: serde_json::json!({"prompt": "pending prompt"}),
            to: "dev".parse().unwrap(),
            thread: ants_proto::ThreadId::generate(),
            message: ants_proto::Uuid::new_v4(),
            sent_at: Utc::now(),
            sent: true,
            turn_budget: 3,
            retries: 0,
            asked: true,
            phase: None,
        };
        let queued = QueuedCall {
            call: 4,
            function: TrailFunction::Agent,
            args: serde_json::json!({"prompt": "queued prompt"}),
            phase: None,
        };
        let journal = [
            JournalEntry {
                call: 1,
                function: TrailFunction::Agent,
                args: serde_json::json!({"prompt": "journal prompt"}),
                answer: CallAnswer::Ok(serde_json::json!("journal answer")),
            },
            JournalEntry {
                call: 5,
                function: TrailFunction::Agent,
                args: serde_json::json!({"prompt": "failed prompt"}),
                answer: CallAnswer::Error("failed answer".into()),
            },
        ];
        let empty = render(
            Detail {
                run: &run,
                pending: &[],
                queued: &[],
                journal: &[],
                children: &[],
                ratings: &[],
                navigation: None,
                spend: None,
            },
            Utc::now(),
        );
        for section in ["pending calls:", "queued calls:", "journal:", "child runs:"] {
            assert!(!empty.contains(section), "{empty}");
        }
        let text = render(
            Detail {
                run: &run,
                pending: &[pending],
                queued: &[queued],
                journal: &journal,
                children: &[child],
                ratings: &[],
                navigation: None,
                spend: None,
            },
            Utc::now(),
        );
        for evidence in [
            "pending calls:",
            "waiting on a human it asked",
            "pending prompt",
            "queued calls:",
            "queued prompt",
            "journal:",
            "journal prompt",
            "journal answer",
            "failed prompt",
            "error: failed answer",
            "child runs:",
            "call 3",
        ] {
            assert!(text.contains(evidence), "{text}");
        }
    }
}
