//! A human asking a run's conductor to start, stop or resume it ([`TrailRequest`]), and its answer ([`TrailReply`]).

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{MAX_MAP_GOAL, TrailLimits};
#[cfg(doc)]
use crate::Envelope;
use crate::questions::breaks_line;
use crate::{Error, RunId, ThreadId, TrailName, UserId, subject};

/// A human asking `ant`'s daemon, the conductor of the run, to start, stop or resume one, on [`subject::trail`] with core
/// NATS. The daemon answers with a [`TrailReply`] on [`subject::trailed`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TrailRequest {
    pub id: Uuid,
    pub ant: UserId,
    /// Who asks: a human, as only human credentials publish to [`subject::trail`].
    pub by: UserId,
    pub sent_at: DateTime<Utc>,
    #[serde(flatten)]
    pub action: TrailAction,
}

/// What a [`TrailRequest`] asks of a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum TrailAction {
    /// Start a run of `trail`, or for its goal, with `args`, reporting on `thread`, which the asking human owns: its owner record names
    /// the human for the conductor ([`crate::owner_key`]) before the request goes, so the steps' recipients trust it.
    /// The run takes the request's id, so a start asked again under the same id starts one run.
    Start {
        trail: TrailSource,
        #[serde(default)]
        args: Value,
        thread: ThreadId,
        #[serde(default)]
        limits: TrailLimits,
    },
    /// Stop a run: it sends no step until resumed, and the steps it waits on are withdrawn.
    Stop { run: RunId },
    /// Resume a stopped run, or one failed on a limit given `limits` raising it.
    Resume {
        run: RunId,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limits: Option<TrailLimits>,
    },
    /// Credit the moves of `run` on the map, as a human.
    Credit {
        run: RunId,
        outcome: super::RatingOutcome,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        why: Option<String>,
    },
}

/// The run a schedule's message asks its recipient to start, as the run's conductor ([`Envelope::trail_start`]): the
/// saved trail `trail`, or a run for the goal `goal`, whose navigator chooses its first place, with `args`, under
/// `limits`, which the conductor refuses over [`TrailLimits::MAX`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TrailStart {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    #[serde(default)]
    pub args: Value,
    #[serde(default)]
    pub limits: TrailLimits,
}

impl TrailStart {
    /// A start of the saved trail `trail`.
    pub fn saved(trail: TrailName, args: Value, limits: TrailLimits) -> Self {
        Self { trail: Some(trail), goal: None, args, limits }
    }

    /// What the run starts: its saved trail, or its goal; refused unless the start names exactly one, a goal checked
    /// ([`check_goal`]).
    pub fn source(&self) -> Result<TrailSource, String> {
        match (&self.trail, &self.goal) {
            (Some(trail), None) => Ok(TrailSource::Saved(trail.clone())),
            (None, Some(goal)) => Ok(TrailSource::Goal(check_goal(goal)?)),
            _ => Err("a trail start names exactly one of a saved trail and a goal".to_owned()),
        }
    }

    /// What it starts, for telling: `trail review`, or `the goal "…"`.
    pub fn what(&self) -> String {
        match (&self.trail, &self.goal) {
            (Some(trail), _) => format!("trail {trail}"),
            (None, Some(goal)) => format!("the goal {goal:?}"),
            (None, None) => "nothing".to_owned(),
        }
    }
}

/// What a run starts: a saved trail's script, by name, one given inline, or a goal, for which its navigator chooses
/// the run's first place among the saved trails ([`crate::NavigationKind::Start`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TrailSource {
    Saved(TrailName),
    Script(String),
    Goal(String),
}

/// `goal`, trimmed, as a run's goal: one line of 1 to [`MAX_MAP_GOAL`] characters.
pub fn check_goal(goal: &str) -> Result<String, String> {
    let goal = goal.trim();
    if goal.is_empty() {
        return Err("the goal is empty: say in a line what the run is for".to_owned());
    }
    if goal.chars().any(breaks_line) {
        return Err("the goal is one line".to_owned());
    }
    let chars = goal.chars().count();
    if chars > MAX_MAP_GOAL {
        return Err(format!("the goal has {chars} characters; a goal has at most {MAX_MAP_GOAL}"));
    }
    Ok(goal.to_owned())
}

impl TrailRequest {
    pub fn new(ant: UserId, by: UserId, action: TrailAction) -> Self {
        Self { id: Uuid::now_v7(), ant, by, sent_at: Utc::now(), action }
    }

    pub fn subject(&self) -> String {
        subject::trail(&self.ant)
    }

    pub fn reply_subject(&self) -> String {
        subject::trailed(&self.ant)
    }

    /// Check that the request arrived on its own [`TrailRequest::subject`].
    pub fn check_subject(&self, subject: &str) -> Result<(), Error> {
        if subject == self.subject() {
            return Ok(());
        }
        Err(Error::ForeignUser { kind: "trail request", user: self.ant.clone(), at: subject.to_owned() })
    }

    pub fn answer(&self, outcome: TrailOutcome) -> TrailReply {
        TrailReply { request_id: self.id, ant: self.ant.clone(), outcome }
    }
}

/// The answer of the conductor's daemon to a [`TrailRequest`], on [`subject::trailed`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TrailReply {
    pub request_id: Uuid,
    pub ant: UserId,
    #[serde(flatten)]
    pub outcome: TrailOutcome,
}

impl TrailReply {
    pub fn subject(&self) -> String {
        subject::trailed(&self.ant)
    }

    /// Check that the answer arrived on its own [`TrailReply::subject`], which credentials pin to the ant's own.
    pub fn check_subject(&self, subject: &str) -> Result<(), Error> {
        if subject == self.subject() {
            return Ok(());
        }
        Err(Error::ForeignUser { kind: "trail answer", user: self.ant.clone(), at: subject.to_owned() })
    }
}

/// What came of a [`TrailRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum TrailOutcome {
    Started {
        run: RunId,
    },
    /// The run stopped. Its steps to other ants that waited for an answer are for the asking human to withdraw if
    /// queued or cancel if running ([`crate::message_mark_key`]); the conductor ends its own.
    Stopped {
        run: RunId,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        waiting: Vec<WaitingStep>,
    },
    Resumed {
        run: RunId,
    },
    Credited {
        run: RunId,
    },
    /// The stop of a run whose script computes: it takes effect once that pass ends, and a [`TrailOutcome::Stopped`]
    /// answers the same request then. A stop asked again of the stopped run lists the steps still to withdraw.
    Stopping {
        run: RunId,
    },
    Refused {
        error: String,
    },
}

/// A step a stopped run waited on: its message and thread, to `to`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WaitingStep {
    pub to: UserId,
    pub message: Uuid,
    pub thread: ThreadId,
    /// Whether the recipient started it; none when its mark could not be read.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub running: Option<bool>,
}

impl WaitingStep {
    /// The line listing this step and the command ending it.
    pub fn line(&self) -> String {
        let state = match self.running {
            Some(true) => " (running)",
            Some(false) => " (queued)",
            None => " (state unknown)",
        };
        format!("{} message {}{state}: {}", self.to, self.message, self.command())
    }

    /// The command a human can run to end this step, or both when its state could not be read.
    pub fn command(&self) -> String {
        match self.running {
            Some(true) => format!("ants cancel {} {}", self.to, self.thread),
            Some(false) => format!("ants withdraw {} {}", self.to, self.message),
            None => format!(
                "ants withdraw {} {} (if queued); ants cancel {} {} (if running)",
                self.to, self.message, self.to, self.thread
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::p;

    #[test]
    fn a_trail_start_names_a_saved_trail_or_a_goal_of_one_line() {
        let saved = TrailStart::saved("review".parse().unwrap(), Value::Null, TrailLimits::DEFAULT);
        assert_eq!(saved.source(), Ok(TrailSource::Saved("review".parse().unwrap())));
        assert_eq!(saved.what(), "trail review");
        let goal = TrailStart { trail: None, goal: Some(" triage the new issues ".to_owned()), ..saved.clone() };
        assert_eq!(goal.source(), Ok(TrailSource::Goal("triage the new issues".to_owned())));
        let both = TrailStart { goal: goal.goal, ..saved };
        assert!(both.source().unwrap_err().contains("exactly one"));
        assert!(check_goal("  ").unwrap_err().contains("empty"));
        assert!(check_goal("two\nlines").unwrap_err().contains("one line"));
        assert!(check_goal(&"g".repeat(MAX_MAP_GOAL + 1)).unwrap_err().contains("at most 300"));
        assert_eq!(check_goal(&"g".repeat(MAX_MAP_GOAL)).map(|goal| goal.len()), Ok(MAX_MAP_GOAL));
    }

    #[test]
    fn a_trail_request_and_its_answer_go_on_the_conductors_subjects() {
        let action = TrailAction::Start {
            trail: TrailSource::Saved("release".parse().unwrap()),
            args: json!({"version": "1.2"}),
            thread: ThreadId::generate(),
            limits: TrailLimits::DEFAULT,
        };
        let request = TrailRequest::new(p("planner"), p("alice"), action);
        assert_eq!(
            (request.subject(), request.reply_subject()),
            ("ants.trail.planner".into(), "ants.trailed.planner".into())
        );
        assert!(request.check_subject("ants.trail.dev-a").is_err());
        let json = serde_json::to_value(&request).unwrap();
        assert_eq!((json["action"].as_str(), json["trail"]["saved"].as_str()), (Some("start"), Some("release")));
        let back: TrailRequest = serde_json::from_value(json).unwrap();
        assert_eq!(back, request);
        let stopped = request.answer(TrailOutcome::Stopped {
            run: RunId::generate(),
            waiting: vec![WaitingStep {
                to: p("dev-a"),
                message: Uuid::now_v7(),
                thread: ThreadId::generate(),
                running: Some(false),
            }],
        });
        assert_eq!(stopped.check_subject("ants.trailed.planner"), Ok(()));
        let json = serde_json::to_value(&stopped).unwrap();
        assert_eq!(json["outcome"], "stopped");
        assert_eq!(serde_json::from_value::<TrailReply>(json).unwrap(), stopped);
    }

    #[test]
    fn waiting_steps_distinguish_running_queued_and_unreadable_marks() {
        let (message, thread) = (Uuid::now_v7(), ThreadId::generate());
        for (running, state, command) in [
            (Some(true), "running", format!("ants cancel dev-a {thread}")),
            (Some(false), "queued", format!("ants withdraw dev-a {message}")),
            (
                None,
                "state unknown",
                format!("ants withdraw dev-a {message} (if queued); ants cancel dev-a {thread} (if running)"),
            ),
        ] {
            let step = WaitingStep { to: p("dev-a"), message, thread: thread.clone(), running };
            let json = serde_json::to_value(&step).unwrap();
            assert_eq!(json["thread"], thread.to_string());
            assert_eq!(json.get("running").cloned(), running.map(serde_json::Value::Bool));
            assert_eq!(serde_json::from_value::<WaitingStep>(json).unwrap(), step);
            assert_eq!(step.line(), format!("dev-a message {message} ({state}): {command}"));
        }
    }
}
