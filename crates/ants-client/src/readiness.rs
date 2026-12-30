//! Public worker settings and ability to take work at the time a client reads a heartbeat, and what holds an ant from
//! the tasks due to it ([`hold_of`], [`at_cap`]), as the leads' digests and the blocker views share it.

use ants_proto::{Assignee, ColonyEntry, DueReason, LimitKind, TaskDue, TaskId, UserId, WaitKind};
use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;

use crate::teams::is_live;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Settings<'a> {
    pub harness: &'a str,
    pub model: Option<&'a str>,
    pub reasoning_effort: Option<&'a str>,
}

#[derive(Debug, Serialize)]
pub struct Readiness<'a> {
    pub effective: Settings<'a>,
    pub requested: Option<Settings<'a>>,
    pub drain_started_at: Option<DateTime<Utc>>,
    pub drain_seconds: Option<u64>,
    pub drain_deadline: Option<DateTime<Utc>>,
    pub accepting: Option<bool>,
    pub next_action: &'static str,
}

impl<'a> Readiness<'a> {
    pub fn of(e: &'a ColonyEntry, now: DateTime<Utc>) -> Self {
        let primary = Settings {
            harness: &e.harness,
            model: e.model.as_ref().and_then(|m| m.model.as_deref()),
            reasoning_effort: e.model.as_ref().and_then(|m| m.reasoning_effort.as_deref()),
        };
        let effective = e.fallback.as_ref().map_or(primary, |f| {
            let (harness, model) = f.name.split_once(':').map_or((f.name.as_str(), None), |(h, m)| (h, Some(m)));
            Settings { harness, model, reasoning_effort: None }
        });
        let live = is_live(e, now);
        let drain = e.unserved.as_ref().and_then(|status| status.reload.as_ref().map(|reload| (status, reload)));
        let drain_started_at = drain.map(|(status, _)| status.since);
        let drain_deadline = drain.and_then(|(status, reload)| reload.requested.as_ref().map(|_| status.retry_at));
        let requested = if let Some((_, reload)) = drain {
            reload.requested.as_ref().map(|r| Settings {
                harness: &r.harness,
                model: r.model.as_deref(),
                reasoning_effort: r.reasoning_effort.as_deref(),
            })
        } else if e.accepting.is_some() {
            Some(primary)
        } else {
            None
        };
        let (mut accepting, mut next_action) = if let Some((status, reload)) = drain {
            let action = match &reload.requested {
                None => "Wait for removal",
                Some(_) if now >= status.retry_at => "Reload overdue. Inspect daemon logs before retrying",
                Some(_) => "Wait for reload",
            };
            (Some(false), action)
        } else if e.unserved.is_some() {
            (Some(false), "Check the serving error and retry time")
        } else if e.spend_cap.as_ref().is_some_and(|cap| cap.until > now) {
            (Some(false), "Wait for the daily spend cap to renew at 00:00 UTC")
        } else if e.accepting == Some(true) {
            (Some(true), "No action needed")
        } else if e.paused.is_some() {
            (Some(false), "Check the pause before resuming")
        } else if e.fallback.is_none() && e.signed_out.is_some() {
            (Some(false), "Sign in to the harness")
        } else if e.fallback.is_none() && e.failing.is_some() {
            (Some(false), "Check the harness startup error")
        } else if e.fallback.is_none() && e.limited.is_some() {
            (Some(false), "Wait for the provider limit to clear")
        } else {
            (e.accepting, "Check daemon status and logs")
        };
        if !live {
            accepting = None;
            next_action = "Check the daemon and bus connection";
        }
        let drain_seconds = drain_started_at.map(|start| {
            let end = if live { now } else { e.heartbeat_at };
            (end - start).to_std().unwrap_or_default().as_secs()
        });
        Self { effective, requested, drain_started_at, drain_seconds, drain_deadline, accepting, next_action }
    }

    /// Whether a worker needs an operator's look: it is not known to accept work, a drain is under way, or the settings
    /// requested differ from the effective ones.
    pub fn needs_attention(&self) -> bool {
        self.accepting != Some(true)
            || self.drain_started_at.is_some()
            || self.requested.is_some_and(|requested| requested != self.effective)
    }
}

/// How long an inbox may take no work, holding nothing it names (a hub stall, a start or hand-over), before a lead is
/// told.
pub const NOT_ACCEPTING_GRACE: TimeDelta = TimeDelta::minutes(10);

/// The operator note for a prompt that passed its stall report limit, including how to stop it.
pub fn silent_prompt(ant: &UserId, silent: &ants_proto::SilentPrompt, now: DateTime<Utc>) -> String {
    format!(
        "{ant}: its prompt on thread {} has shown no progress for {}. Run `ants cancel {ant} {}` to stop it.",
        silent.thread,
        crate::text::short(crate::text::since(silent.since, now)),
        silent.thread
    )
}

/// What holds an ant from the tasks due to it, as its newest live colony entry shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hold {
    /// No live entry: no daemon serves it. `last_seen` is the newest heartbeat of a stale entry, if any.
    Offline {
        last_seen: Option<DateTime<Utc>>,
    },
    /// Its daemon cannot read its inbox: a serving error, or a config drain ([`Drain`]).
    Unserved {
        since: DateTime<Utc>,
        drain: Option<Drain>,
    },
    Paused {
        since: DateTime<Utc>,
    },
    SignedOut {
        since: DateTime<Utc>,
    },
    Limited {
        since: DateTime<Utc>,
        kind: LimitKind,
    },
    SpendCap {
        since: DateTime<Utc>,
        until: DateTime<Utc>,
    },
    Failing {
        since: DateTime<Utc>,
    },
    /// Its daemon stopped taking work to stop, since `since`, while the prompts in hand finish.
    Stopping {
        since: DateTime<Utc>,
    },
    /// Live and taking work, but a prompt of it has shown no progress since `since`, past its report limit.
    Silent {
        since: DateTime<Utc>,
    },
    /// Live and held by nothing it names, but its inbox takes no new work, since `since` where its daemon says;
    /// `settled` once past [`NOT_ACCEPTING_GRACE`], or with no `since`.
    NotAccepting {
        since: Option<DateTime<Utc>>,
        settled: bool,
    },
    /// Its daemon starts no board tasks (`dispatch = false`); messages still reach it.
    DispatchOff,
}

/// A config drain an unserved entry reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Drain {
    /// A reload still within its deadline.
    Reloading,
    /// A reload past its deadline.
    ReloadOverdue,
    /// The ant was removed from its daemon's config.
    Removal,
}

impl Hold {
    /// The hold as a lead's digest says it: `ANT is …`.
    pub fn text(self) -> &'static str {
        match self {
            Self::Offline { .. } => "served by no daemon",
            Self::Unserved { drain: None, .. } => "not served: its daemon cannot read its inbox",
            Self::Unserved { drain: Some(Drain::Reloading), .. } => "draining for a config reload",
            Self::Unserved { drain: Some(Drain::ReloadOverdue), .. } => {
                "draining for a config reload past its replacement deadline"
            }
            Self::Unserved { drain: Some(Drain::Removal), .. } => "draining, removed from its daemon's config",
            Self::Paused { .. } => "paused",
            Self::SignedOut { .. } => "signed out",
            Self::Limited { kind: LimitKind::RateLimit, .. } => "held by a provider limit (rate limited)",
            Self::Limited { kind: LimitKind::Quota, .. } => "held by a provider limit (out of quota)",
            Self::Limited { kind: LimitKind::OpenFiles, .. } => "held by a provider limit (out of open files)",
            Self::Limited { kind: LimitKind::ModelUnavailable, .. } => "held by a provider limit (model unavailable)",
            Self::Limited { kind: LimitKind::DailyCap, .. } => "held by a provider limit (daily cap)",
            Self::Limited { kind: LimitKind::Unknown, .. } => "held by a provider limit",
            Self::SpendCap { .. } => "held for the daily spend cap until 00:00 UTC",
            Self::Failing { .. } => "failing to start its harness",
            Self::Stopping { .. } => "stopping: its daemon finishes the prompts in hand",
            Self::Silent { .. } => "live, but a prompt of it shows no progress",
            Self::NotAccepting { .. } => "live, but takes no new work and names no hold",
            Self::DispatchOff => "messages only (dispatch = false): starts no board tasks",
        }
    }

    /// A stable machine-readable name of the hold.
    pub fn code(self) -> &'static str {
        match self {
            Self::Offline { .. } => "served_by_no_daemon",
            Self::Unserved { drain: Some(Drain::Reloading), .. } => "reload_draining",
            Self::Unserved { drain: Some(Drain::ReloadOverdue), .. } => "reload_overdue",
            Self::Unserved { drain: Some(Drain::Removal), .. } => "removal_draining",
            Self::Unserved { drain: None, .. } => "not_served",
            Self::Paused { .. } => "paused",
            Self::SignedOut { .. } => "signed_out",
            Self::Limited { .. } => "provider_limit",
            Self::SpendCap { .. } => "spend_cap",
            Self::Failing { .. } => "harness_failing",
            Self::Stopping { .. } => "stopping",
            Self::Silent { .. } => "prompt_silent",
            Self::NotAccepting { .. } => "not_accepting",
            Self::DispatchOff => "dispatch_off",
        }
    }

    /// Whether a lead is told of it: not a reload drain still within its deadline, a daemon stopping nor an inbox taking
    /// no work within [`NOT_ACCEPTING_GRACE`], which end on their own.
    pub fn told(self) -> bool {
        !matches!(
            self,
            Self::Unserved { drain: Some(Drain::Reloading), .. }
                | Self::Stopping { .. }
                | Self::NotAccepting { settled: false, .. }
        )
    }

    /// Since when it holds the ant, as far as the colony tells.
    pub fn since(self) -> Option<DateTime<Utc>> {
        match self {
            Self::Offline { last_seen } => last_seen,
            Self::Unserved { since, .. }
            | Self::Paused { since }
            | Self::SignedOut { since }
            | Self::Limited { since, .. }
            | Self::SpendCap { since, .. }
            | Self::Failing { since }
            | Self::Stopping { since }
            | Self::Silent { since } => Some(since),
            Self::NotAccepting { since, .. } => since,
            Self::DispatchOff => None,
        }
    }

    /// Whether this hold affects an entry of `reason`: dispatch off blocks starts and fired wakes, not work in hand.
    pub fn affects(self, reason: DueReason) -> bool {
        self != Self::DispatchOff || matches!(reason, DueReason::Ready | DueReason::WaitFired)
    }
}

/// What holds `ant`, as the colony's `entries` show it at `now`: none while a daemon serves it and nothing holds it. A
/// fallback answering for the ant's harness lifts a sign-out, a provider limit, a failing start and an inbox taking no
/// work. A daemon not reporting readiness or silent prompts is taken to take work.
pub fn hold_of(ant: &UserId, entries: &[ColonyEntry], now: DateTime<Utc>) -> Option<Hold> {
    let own = entries.iter().filter(|e| e.ant == *ant);
    let Some(entry) = own.clone().filter(|e| is_live(e, now)).max_by_key(|e| e.heartbeat_at) else {
        return Some(Hold::Offline { last_seen: own.map(|e| e.heartbeat_at).max() });
    };
    if let Some(unserved) = &entry.unserved {
        let drain = unserved.reload.as_ref().map(|reload| match &reload.requested {
            None => Drain::Removal,
            Some(_) if now >= unserved.retry_at => Drain::ReloadOverdue,
            Some(_) => Drain::Reloading,
        });
        Some(Hold::Unserved { since: unserved.since, drain })
    } else if let Some(paused) = &entry.paused {
        Some(Hold::Paused { since: paused.since })
    } else if let Some(cap) = entry.spend_cap.as_ref().filter(|cap| cap.until > now) {
        Some(Hold::SpendCap { since: cap.since, until: cap.until })
    } else if let Some(signed_out) = entry.signed_out.as_ref().filter(|_| entry.fallback.is_none()) {
        Some(Hold::SignedOut { since: signed_out.since })
    } else if let Some(limit) = entry.limited.as_ref().filter(|l| l.until > now && entry.fallback.is_none()) {
        Some(Hold::Limited { since: limit.since, kind: limit.kind })
    } else if let Some(failing) = entry.failing.as_ref().filter(|_| entry.fallback.is_none()) {
        Some(Hold::Failing { since: failing.since })
    } else if let Some(since) = entry.stopping {
        Some(Hold::Stopping { since })
    } else if let Some(silent) = &entry.silent {
        Some(Hold::Silent { since: silent.since })
    } else if !entry.dispatches() {
        Some(Hold::DispatchOff)
    } else {
        let since = entry.refusing_since;
        let settled = since.is_none_or(|since| now - since >= NOT_ACCEPTING_GRACE);
        (entry.accepting == Some(false) && entry.fallback.is_none()).then_some(Hold::NotAccepting { since, settled })
    }
}

/// How many of an ant's queue entries `own` count against its `max_held`: its live attempts other than reviews.
pub fn held_tasks(own: &[TaskDue]) -> usize {
    own.iter()
        .filter(|d| matches!(d.reason, DueReason::Running | DueReason::Parked | DueReason::WaitFired) && !d.is_review())
        .count()
}

/// Whether a parked entry of the same ant waits on `due`, a ready task of that ant. Pool tasks and any other wait
/// never pass the cap; reviews still count as parked entries here, as in the queue.
pub fn ready_dependency(own: &[TaskDue], due: &TaskDue) -> bool {
    let Assignee::Ant { ant } = &due.holder else { return false };
    due.reason == DueReason::Ready
        && own.iter().any(|d| {
            d.reason == DueReason::Parked
                && d.holder.is_ant(ant)
                && d.task != due.task
                && d.wait.as_ref().is_some_and(|w| task_waits_on(w.kind, w.on.as_deref(), &due.task))
        })
}

/// Whether a wait of `kind` names `task`, rather than a wait of another kind or on another task.
pub fn task_waits_on(kind: WaitKind, on: Option<&str>, task: &TaskId) -> bool {
    kind == WaitKind::Task && on == Some(task.as_str())
}

/// The tasks `ant` holds and its `max_held`, when it holds as many as that allows and no own ready task a parked
/// entry waits on is due, as the colony's `entries` name the cap and the `queue` counts what it holds at `now`.
pub fn at_cap(ant: &UserId, entries: &[ColonyEntry], queue: &[TaskDue], now: DateTime<Utc>) -> Option<(usize, u32)> {
    let live = entries.iter().filter(|e| e.ant == *ant && is_live(e, now));
    let max = live.max_by_key(|e| e.heartbeat_at)?.max_held?;
    let own: Vec<TaskDue> = queue.iter().filter(|d| d.holder.is_ant(ant)).cloned().collect();
    let held = held_tasks(&own);
    (held >= max as usize && !own.iter().any(|d| ready_dependency(&own, d))).then_some((held, max))
}

#[cfg(test)]
mod tests {
    //! Tests of what holds an ant: the digest's words for each hold, a fallback lifting a sign-out, and a config drain
    //! told apart by its deadline and whether the ant is being removed.

    use ants_proto::{Assignee, TaskKind, WaitSpec};
    use chrono::TimeDelta;

    use super::*;
    use crate::p;

    fn entry(now: DateTime<Utc>) -> ColonyEntry {
        let entry = serde_json::json!({
            "ant": "dev-a", "machine": "m1", "instance": "run-1", "harness": "claude", "started_at": now,
            "heartbeat_at": now, "activity": "idle", "handling": 0, "harnesses": 0, "version": "0", "perms": 1,
            "capabilities": [], "escalate_to": [],
        });
        serde_json::from_value(entry).unwrap()
    }

    fn due(task: &str, ant: &str, reason: DueReason, wait: Option<(WaitKind, &str)>) -> TaskDue {
        TaskDue {
            task: task.parse().unwrap(),
            holder: Assignee::Ant { ant: p(ant) },
            reason,
            priority: 2,
            created_at: Utc::now(),
            kind: TaskKind::Task,
            area: None,
            thread: None,
            since: Utc::now(),
            fence: None,
            wait: wait.map(|(kind, on)| WaitSpec {
                review_target: None,
                kind,
                on: Some(on.to_owned()),
                deadline: Utc::now(),
            }),
            dispatch_rank: 0,
            focus_seq: 0,
        }
    }

    #[test]
    fn an_own_ready_task_a_parked_entry_waits_on_lifts_the_cap_but_other_parked_tasks_still_count() {
        let now = Utc::now();
        let ant = p("dev-a");
        let mut e = entry(now);
        e.max_held = Some(2);
        let entries = [e.clone()];
        let first = due("sq-first", "dev-a", DueReason::Parked, Some((WaitKind::Task, "sq-ready")));
        let second = due("sq-second", "dev-a", DueReason::Parked, Some((WaitKind::Time, "sq-other")));
        let ready = due("sq-ready", "dev-a", DueReason::Ready, None);
        let mut queue = vec![first.clone(), second.clone(), ready.clone()];
        assert_eq!(held_tasks(&queue), 2);
        assert_eq!(at_cap(&ant, &entries, &queue, now), None);
        assert!(!ready_dependency(&queue, &second));

        queue.push(due("sq-other", "dev-a", DueReason::Ready, None));
        assert_eq!(at_cap(&ant, &entries, &queue, now), None, "another ready task does not hide the dependency");
        assert!(!ready_dependency(&queue, &queue[3]));
        queue[0] = TaskDue { holder: Assignee::Ant { ant: p("dev-b") }, ..first.clone() };
        assert!(!ready_dependency(&queue, &ready), "another ant's wait does not pass the cap");
        let at_one = ColonyEntry { max_held: Some(1), ..e.clone() };
        assert_eq!(at_cap(&ant, &[at_one], &queue, now), Some((1, 1)));
        queue[0] = first.clone();
        queue[2] = TaskDue { reason: DueReason::Running, ..ready.clone() };
        assert_eq!(held_tasks(&queue), 3);
        assert_eq!(at_cap(&ant, &entries, &queue, now), Some((3, 2)), "only a ready task passes");
        queue[2] = TaskDue { holder: Assignee::Ant { ant: p("dev-b") }, ..ready.clone() };
        assert_eq!(at_cap(&ant, &entries, &queue, now), Some((2, 2)), "only the same ant's ready task passes");
        queue[2] = TaskDue { holder: Assignee::Team { team: p("backend") }, reason: DueReason::Pool, ..ready.clone() };
        assert_eq!(at_cap(&ant, &entries, &queue, now), Some((2, 2)), "a pool task never passes");
        queue[2] = ready.clone();
        queue[0] =
            TaskDue { wait: Some(WaitSpec { kind: WaitKind::CiRun, ..first.wait.clone().unwrap() }), ..first.clone() };
        assert_eq!(at_cap(&ant, &entries, &queue, now), Some((2, 2)), "a different wait kind does not pass");
        queue[0] = TaskDue { reason: DueReason::WaitFired, ..first.clone() };
        assert_eq!(at_cap(&ant, &entries, &queue, now), Some((2, 2)), "a fired wait does not pass");
        queue[0] = TaskDue { kind: TaskKind::Review, ..first };
        assert_eq!(held_tasks(&queue), 1, "a parked review is not held by the cap");
        queue.push(due("sq-third", "dev-a", DueReason::Running, None));
        assert_eq!(held_tasks(&queue), 2);
        assert_eq!(at_cap(&ant, &entries, &queue, now), None, "a parked review can wait on the own ready task");
        queue[2] = TaskDue { kind: TaskKind::Review, ..ready };
        assert_eq!(at_cap(&ant, &entries, &queue, now), None, "a ready review may be the dependency");
        assert_eq!(at_cap(&p("dev-b"), &entries, &queue, now), None, "no cap for another ant");
        e.max_held = None;
        assert_eq!(at_cap(&ant, &[e], &queue, now), None, "no cap set");
    }

    #[test]
    fn a_hold_is_named_as_the_digest_says_it_and_a_drain_by_its_deadline() {
        let now = Utc::now();
        let ant = p("dev-a");
        let mut e = entry(now);
        assert_eq!(hold_of(&ant, std::slice::from_ref(&e), now), None);
        let stale = now + TimeDelta::hours(1);
        let hold = hold_of(&ant, std::slice::from_ref(&e), stale).unwrap();
        assert_eq!((hold.text(), hold.code(), hold.since()), ("served by no daemon", "served_by_no_daemon", Some(now)));
        e.signed_out = Some(ants_proto::SignInNeeded { since: now, sign_in: None });
        assert_eq!(hold_of(&ant, std::slice::from_ref(&e), now).map(Hold::text), Some("signed out"));
        e.fallback = Some(ants_proto::ServingFallback { name: "codex".into(), since: now });
        assert_eq!(hold_of(&ant, std::slice::from_ref(&e), now), None, "a fallback answers for it");
        let requested = serde_json::from_value(serde_json::json!({ "harness": "claude" })).unwrap();
        let retry_at = now + TimeDelta::seconds(20);
        e.unserved = Some(ants_proto::Unserved {
            since: now,
            error: "reloading".into(),
            retry_at,
            reload: Some(ants_proto::ReloadDrain { requested: Some(requested) }),
        });
        let code = |e: &ColonyEntry, at| hold_of(&ant, std::slice::from_ref(e), at).map(Hold::code);
        assert_eq!(code(&e, now), Some("reload_draining"));
        assert_eq!(code(&e, retry_at), Some("reload_overdue"));
        let text = |e: &ColonyEntry, at| hold_of(&ant, std::slice::from_ref(e), at).map(Hold::text);
        assert_eq!(text(&e, now), Some("draining for a config reload"));
        assert!(!hold_of(&ant, std::slice::from_ref(&e), now).unwrap().told(), "a drain within its deadline");
        assert_eq!(text(&e, retry_at), Some("draining for a config reload past its replacement deadline"));
        assert!(hold_of(&ant, std::slice::from_ref(&e), retry_at).unwrap().told());
        e.unserved.as_mut().unwrap().reload = Some(ants_proto::ReloadDrain { requested: None });
        assert_eq!(code(&e, now), Some("removal_draining"));
        assert_eq!(text(&e, now), Some("draining, removed from its daemon's config"));
        e.unserved.as_mut().unwrap().reload = None;
        assert_eq!(text(&e, now), Some("not served: its daemon cannot read its inbox"));
    }

    #[test]
    fn a_daily_spend_cap_is_a_live_hold_until_midnight_even_with_a_fallback() {
        let now = Utc::now();
        let ant = p("dev-a");
        let mut e = entry(now);
        e.accepting = Some(true);
        e.fallback = Some(ants_proto::ServingFallback { name: "codex".into(), since: now });
        let since = now - TimeDelta::minutes(10);
        let until = now + TimeDelta::minutes(10);
        e.spend_cap = Some(ants_proto::DailySpendCap { since, until });
        let hold = hold_of(&ant, std::slice::from_ref(&e), now).unwrap();
        assert_eq!(hold, Hold::SpendCap { since, until });
        assert_eq!(hold.code(), "spend_cap");
        assert!(hold.text().contains("00:00 UTC"));
        assert!(hold.affects(DueReason::Ready) && hold.affects(DueReason::WaitFired));
        assert_eq!(Readiness::of(&e, now).next_action, "Wait for the daily spend cap to renew at 00:00 UTC");
        e.heartbeat_at = until;
        assert_eq!(hold_of(&ant, std::slice::from_ref(&e), until), None);
    }

    #[test]
    fn provider_limits_keep_the_kind_and_unknown_limits_keep_the_generic_hold() {
        let now = Utc::now();
        let ant = p("dev-a");
        let mut e = entry(now);
        let since = now - TimeDelta::minutes(5);
        let until = now + TimeDelta::minutes(5);
        for (kind, wording) in [
            (ants_proto::LimitKind::RateLimit, "held by a provider limit (rate limited)"),
            (ants_proto::LimitKind::Quota, "held by a provider limit (out of quota)"),
            (ants_proto::LimitKind::OpenFiles, "held by a provider limit (out of open files)"),
            (ants_proto::LimitKind::ModelUnavailable, "held by a provider limit (model unavailable)"),
            (ants_proto::LimitKind::DailyCap, "held by a provider limit (daily cap)"),
            (ants_proto::LimitKind::Unknown, "held by a provider limit"),
        ] {
            e.limited = Some(ants_proto::HarnessLimit { kind, since, until });
            let hold = hold_of(&ant, std::slice::from_ref(&e), now).unwrap();
            assert_eq!(hold, Hold::Limited { since, kind });
            assert_eq!(hold.text(), wording);
            assert_eq!(hold.code(), "provider_limit");
            assert_eq!(hold.since(), Some(since));
        }
    }

    #[test]
    fn a_live_worker_with_a_silent_prompt_or_taking_no_work_is_held_unless_a_fallback_answers() {
        let now = Utc::now();
        let ant = p("dev-a");
        let mut e = entry(now);
        let hold = |e: &ColonyEntry| hold_of(&ant, std::slice::from_ref(e), now);
        e.accepting = Some(true);
        assert_eq!(hold(&e), None);
        e.accepting = None;
        assert_eq!(hold(&e), None, "a daemon not reporting readiness");
        e.accepting = Some(false);
        assert_eq!(hold(&e).map(Hold::code), Some("not_accepting"));
        assert_eq!(hold(&e).and_then(Hold::since), None);
        assert!(hold(&e).unwrap().told(), "a daemon not saying since when");
        e.refusing_since = Some(now - TimeDelta::minutes(2));
        assert!(!hold(&e).unwrap().told(), "a short stall or hand-over, within the grace");
        e.refusing_since = Some(now - NOT_ACCEPTING_GRACE);
        assert!(hold(&e).unwrap().told());
        assert_eq!(hold(&e).and_then(Hold::since), e.refusing_since);
        e.fallback = Some(ants_proto::ServingFallback { name: "codex".into(), since: now });
        assert_eq!(hold(&e), None, "a fallback answers for it");
        let since = now - TimeDelta::minutes(40);
        e.silent = Some(ants_proto::SilentPrompt { since, thread: "t-1".parse().unwrap() });
        assert_eq!(hold(&e), Some(Hold::Silent { since }));
        assert_eq!(hold(&e).map(Hold::code), Some("prompt_silent"));
        e.stopping = Some(since);
        assert_eq!(hold(&e), Some(Hold::Stopping { since }), "a stop comes before what it leaves in hand");
        assert!(!hold(&e).unwrap().told(), "a stop ends on its own");
    }

    #[test]
    fn disabled_task_dispatch_is_a_deliberate_hold_but_not_an_inbox_outage() {
        let now = Utc::now();
        let ant = p("dev-a");
        let mut e = entry(now);
        e.accepting = Some(true);
        e.dispatch = Some(false);
        let hold = |e: &ColonyEntry| hold_of(&ant, std::slice::from_ref(e), now);
        assert_eq!(hold(&e), Some(Hold::DispatchOff));
        assert_eq!(hold(&e).unwrap().code(), "dispatch_off");
        assert!(hold(&e).unwrap().told());
        assert_eq!(hold(&e).unwrap().since(), None);
        assert!(hold(&e).unwrap().affects(DueReason::Ready));
        assert!(hold(&e).unwrap().affects(DueReason::WaitFired));
        assert!(!hold(&e).unwrap().affects(DueReason::Running));
        assert!(!hold(&e).unwrap().affects(DueReason::Parked));
        assert_eq!(Readiness::of(&e, now).accepting, Some(true));
        e.fallback = Some(ants_proto::ServingFallback { name: "codex".into(), since: now });
        assert_eq!(hold(&e), Some(Hold::DispatchOff), "fallbacks do not lift the switch");
        e.paused = Some(ants_proto::Paused { since: now, by: None });
        assert_eq!(hold(&e), Some(Hold::Paused { since: now }), "an actual pause takes precedence");
        e.paused = None;
        e.dispatch = Some(true);
        assert_eq!(hold(&e), None);
    }
}
