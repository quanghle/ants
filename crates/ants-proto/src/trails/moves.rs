//! The trail map's vocabulary: a [`Place`] a run can be at, described by a [`PlaceSpec`], which a trail's meta
//! declares as a [`TrailPlace`]; the move that entered each leg of a run's route ([`LegVia`]: its [`MoveKind`], its
//! [`Mover`], its reason and the outcome of the place left); how a trail takes the route changes the ants answering
//! its steps ask for ([`RouteChanges`]); and those changes ([`RouteChange`]), as a run holds them ([`HeldChange`])
//! and keeps what came of them: the detours it took ([`RunDetour`]) and the places it comes back to
//! ([`ReturnPoint`]).

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{JournalEntry, MAX_TRAIL_DESCRIPTION};
#[cfg(doc)]
use super::{TrailRun, TrailSession};
use crate::questions::breaks_line;
use crate::{RunId, ThreadId, TrailName, UserId, one_line};

/// Most characters of a move's reason.
pub const MAX_MOVE_REASON: usize = 500;
/// Most characters of a move's reason a route shows in its line ([`LegVia::arrow`]).
pub const MAX_ROUTE_REASON: usize = 100;
/// Most characters of a detour's result a run keeps ([`RunDetour::result`]).
pub const MAX_DETOUR_RESULT: usize = 300;
/// Most outcomes a place declares.
pub const MAX_PLACE_OUTCOMES: usize = 16;
/// Most characters of an outcome's name: letters, digits, `-` and `_`.
pub const MAX_OUTCOME_NAME: usize = 40;
/// Most characters of a freehand place's instructions ([`PlaceSpec::freehand`]).
pub const MAX_FREEHAND: usize = 4000;

/// A place on the map: a saved trail, entered at one of its waypoints, or at its start for a trail without waypoints.
/// Shown as `trail@waypoint`, or `trail`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Place {
    pub trail: TrailName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
}

impl fmt::Display for Place {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.at {
            Some(at) => write!(f, "{}@{at}", self.trail),
            None => write!(f, "{}", self.trail),
        }
    }
}

/// What a trail's meta says of one of its places: what it is for, what state it takes, the outcomes it ends with,
/// and, for a freehand place, the instructions its navigator follows in its own turns in place of a script.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PlaceSpec {
    pub description: String,
    /// What the state entering the place holds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub takes: Option<String>,
    /// Each outcome the place may end with, by name, with what it means.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub outcomes: BTreeMap<String, String>,
    /// For a freehand place, which names no `async def`: what its navigator does there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub freehand: Option<String>,
}

impl PlaceSpec {
    /// Check the spec's bounds: a description, what it takes and each outcome's meaning one line of at most
    /// [`MAX_TRAIL_DESCRIPTION`] characters; at most [`MAX_PLACE_OUTCOMES`] outcomes, each named as
    /// [`is_outcome_name`] takes; freehand instructions of 1 to [`MAX_FREEHAND`] characters, lines and tabs their
    /// only control characters. Why not, naming the part.
    pub fn check(&self) -> Result<(), String> {
        let line = |text: &str| text.chars().count() <= MAX_TRAIL_DESCRIPTION && !text.chars().any(breaks_line);
        if !line(&self.description) {
            return Err(format!("its description is one line of at most {MAX_TRAIL_DESCRIPTION} characters"));
        }
        if self.takes.as_deref().is_some_and(|takes| !line(takes)) {
            return Err(format!("what it takes is one line of at most {MAX_TRAIL_DESCRIPTION} characters"));
        }
        if self.outcomes.len() > MAX_PLACE_OUTCOMES {
            return Err(format!(
                "it declares {} outcomes; a place has at most {MAX_PLACE_OUTCOMES}",
                self.outcomes.len()
            ));
        }
        for (outcome, meaning) in &self.outcomes {
            if !is_outcome_name(outcome) {
                return Err(format!(
                    "its outcome {outcome:?} is no name of 1-{MAX_OUTCOME_NAME} letters, digits, '-' and '_'"
                ));
            }
            if !line(meaning) {
                return Err(format!(
                    "its outcome {outcome}'s meaning is one line of at most {MAX_TRAIL_DESCRIPTION} characters"
                ));
            }
        }
        let instructed = |c: char| c == '\n' || c == '\t' || !breaks_line(c);
        if let Some(freehand) = &self.freehand
            && (freehand.trim().is_empty()
                || freehand.chars().count() > MAX_FREEHAND
                || !freehand.chars().all(instructed))
        {
            return Err(format!(
                "its freehand instructions have 1-{MAX_FREEHAND} characters, lines and tabs their only control \
                 characters"
            ));
        }
        Ok(())
    }

    /// The outcomes declared, by name, as a list for telling: `bug, question`, or `none`.
    pub fn outcome_names(&self) -> String {
        if self.outcomes.is_empty() {
            return "none".to_owned();
        }
        self.outcomes.keys().map(String::as_str).collect::<Vec<_>>().join(", ")
    }
}

/// One of a trail's places as its meta declares it: the waypoint a run enters the trail at, and what the place is.
/// A trail without waypoints has one place, its start, described by the trail's description, with the outcomes its meta
/// gives beside it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct TrailPlace {
    /// The waypoint; none for the start of a trail without waypoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    #[serde(flatten)]
    pub spec: PlaceSpec,
}

impl TrailPlace {
    /// Whether the place is freehand: its navigator works it in its own turns, no script.
    pub fn freehand(&self) -> bool {
        self.spec.freehand.is_some()
    }
}

/// Whether `name` may name an outcome: 1 to [`MAX_OUTCOME_NAME`] letters, digits, `-` and `_`.
pub fn is_outcome_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_OUTCOME_NAME
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

/// How a leg of a run was entered: the move that led to it ([`crate::TrailLeg::via`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LegVia {
    pub kind: MoveKind,
    #[serde(default, skip_serializing_if = "Mover::is_script")]
    pub by: Mover,
    /// Why, at most [`MAX_MOVE_REASON`] characters: required of a move an ant makes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The outcome the place left ended with; none for a run's first leg, a detour or a goto() naming none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
}

/// The kind of a move ([`LegVia::kind`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MoveKind {
    /// The run's first leg.
    #[default]
    Start,
    /// A goto() of the script.
    Goto,
    /// The navigator's choice after a fork() or a freehand place.
    Fork,
    /// A route change ending the leg, asked by an ant answering a step.
    Switch,
    /// A detour: a child run after which the leg goes on where it was.
    Detour,
    /// Back to a trail a switch left, at the waypoint it named.
    Return,
}

/// Who made a move ([`LegVia::by`]).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "who", rename_all = "snake_case")]
pub enum Mover {
    /// The trail's script, by its own code.
    #[default]
    Script,
    Ant {
        ant: UserId,
    },
    Human {
        human: UserId,
    },
    /// The conductor's daemon, following an edge of the map strong enough to need no navigator's turn.
    Autopilot,
}

impl Mover {
    pub fn is_script(&self) -> bool {
        matches!(self, Self::Script)
    }
}

/// `script`, the ant's or the human's name, or `autopilot`.
impl fmt::Display for Mover {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Script => f.write_str("script"),
            Self::Ant { ant } => write!(f, "{ant}"),
            Self::Human { human } => write!(f, "{human}"),
            Self::Autopilot => f.write_str("autopilot"),
        }
    }
}

impl MoveKind {
    /// Its name on the wire, as serde writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Start => "start",
            Self::Goto => "goto",
            Self::Fork => "fork",
            Self::Switch => "switch",
            Self::Detour => "detour",
            Self::Return => "return",
        }
    }
}

impl LegVia {
    /// How a route shows the move from the place left to the leg: ` -> `, or, with its [`LegVia::label`], ` -[bug:
    /// switch by dev-a: flaky test, bisect first]-> `.
    pub fn arrow(&self) -> String {
        match self.label() {
            None => " -> ".to_owned(),
            Some(label) => format!(" -[{label}]-> "),
        }
    }

    /// What the move records, in a line: the outcome of the place left, the move's kind and who made it, but for a
    /// script's goto(), and its reason, cut to [`MAX_ROUTE_REASON`] characters, as in `bug: switch by dev-a: flaky
    /// test, bisect first`; none for a script's goto() naming neither outcome nor reason.
    pub fn label(&self) -> Option<String> {
        let mut parts: Vec<String> = Vec::new();
        parts.extend(self.outcome.clone());
        match (self.kind, &self.by) {
            (MoveKind::Goto | MoveKind::Start, Mover::Script) => {}
            (kind, Mover::Script) => parts.push(kind.as_str().to_owned()),
            (kind, by) => parts.push(format!("{} by {by}", kind.as_str())),
        }
        parts.extend(self.reason.as_deref().map(|reason| one_line(reason, MAX_ROUTE_REASON)));
        (!parts.is_empty()).then(|| parts.join(": "))
    }
}

/// The reason given a move, trimmed: none when blank, refused past [`MAX_MOVE_REASON`] characters.
pub fn move_reason(reason: Option<&str>) -> Result<Option<String>, String> {
    let Some(reason) = reason.map(str::trim).filter(|reason| !reason.is_empty()) else { return Ok(None) };
    let chars = reason.chars().count();
    if chars > MAX_MOVE_REASON {
        return Err(format!("the reason has {chars} characters; a move's reason has at most {MAX_MOVE_REASON}"));
    }
    Ok(Some(reason.to_owned()))
}

/// What an ant answering a trail step asks of the step's run with change_route, or tells it of, the run it started
/// with run_trail answering the step ([`RouteChange::run`]): its [`crate::NoticeKind::RouteChange`] notice on the
/// step's thread carries it to the step's conductor ([`crate::Envelope::route_change`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RouteChange {
    pub kind: ChangeKind,
    /// The saved trail to go to; none only for a run told of that runs a script given inline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailName>,
    /// The waypoint to enter the trail at; its start without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// The input of the leg or detour; the step's answer without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<Value>,
    /// For a switch and return, the waypoint of the trail the step's leg is on to come back to once the route ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub return_at: Option<String>,
    /// Why, 1 to [`MAX_MOVE_REASON`] characters.
    pub reason: String,
    /// The run the ant already started answering the step, with run_trail: a detour told, not asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<RunId>,
}

/// The kind of a route change ([`RouteChange::kind`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    /// A child run of the trail, after which the script goes on where it was with the step's answer unchanged.
    Detour,
    /// The leg ends as a goto() would end it, the run going on in the trail.
    Switch,
    /// A switch, the run coming back to [`RouteChange::return_at`] once the route it switched to ends with a result.
    SwitchAndReturn,
}

impl ChangeKind {
    /// Its name on the wire, as serde writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Detour => "detour",
            Self::Switch => "switch",
            Self::SwitchAndReturn => "switch_and_return",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        [Self::Detour, Self::Switch, Self::SwitchAndReturn].into_iter().find(|kind| kind.as_str() == name)
    }
}

impl RouteChange {
    /// Check the change is whole: a reason of 1 to [`MAX_MOVE_REASON`] characters, a trail unless a run is told of, a
    /// waypoint to return to for a switch and return alone, and a run told of only as a detour.
    pub fn check(&self) -> Result<(), String> {
        if move_reason(Some(&self.reason))?.is_none() {
            return Err("a route change takes a reason: why the run should go there".to_owned());
        }
        if self.run.is_some() {
            return match self.kind {
                ChangeKind::Detour => Ok(()),
                kind => Err(format!("a run started answering a step is a detour, not a {}", kind.as_str())),
            };
        }
        if self.trail.is_none() {
            return Err("a route change names a saved trail to go to".to_owned());
        }
        match (self.kind, &self.return_at) {
            (ChangeKind::SwitchAndReturn, None) => {
                Err("a switch_and_return names the waypoint to come back to, return_at".to_owned())
            }
            (ChangeKind::Detour | ChangeKind::Switch, Some(_)) => {
                Err("only a switch_and_return comes back, to its return_at".to_owned())
            }
            _ => Ok(()),
        }
    }

    /// Where it goes: `trail@waypoint`, `trail`, or `an inline script`.
    pub fn place(&self) -> String {
        match &self.trail {
            Some(trail) => Place { trail: trail.clone(), at: self.at.clone() }.to_string(),
            None => "an inline script".to_owned(),
        }
    }
}

/// A route change an ant asked while answering a step of a run, held in the run's session ([`TrailSession::changes`])
/// until the step is answered, then with the step's answer, held from the script until the change is applied or
/// refused.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct HeldChange {
    /// The step's call.
    pub call: u32,
    /// The ant asking: the step's recipient.
    pub by: UserId,
    /// The step's thread, where a refusal is told the ant.
    pub thread: ThreadId,
    pub change: RouteChange,
    /// The step's answer, once it arrived: what the script takes when the change is a detour or refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer: Option<JournalEntry>,
}

/// A detour a run took while answering one of its steps ([`TrailRun::detours`]): a child run a change_route started,
/// or a run the step's ant started with run_trail.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RunDetour {
    /// The leg of the route it was taken on, counted from 0.
    pub leg: u32,
    /// The step's call.
    pub call: u32,
    /// Its trail; none for a script given inline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailName>,
    pub by: UserId,
    pub reason: String,
    /// The run taking it: the run's child, or, nested, the ant's own run.
    pub run: RunId,
    /// Whether the step's ant started the run itself, with run_trail, the run its own.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub nested: bool,
    /// How it ended, `done: …` or `failed: …`, cut to [`MAX_DETOUR_RESULT`] characters; none while it runs, or for a
    /// nested run, which the ant tells of only as it starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
}

impl RunDetour {
    /// The detour in the line of a route: ` (detour bisect by dev-a: flaky test)`, its reason cut to
    /// [`MAX_ROUTE_REASON`] characters.
    pub fn aside(&self) -> String {
        let trail = self.trail.as_ref().map_or("inline", TrailName::as_str);
        format!(" (detour {trail} by {}: {})", self.by, one_line(&self.reason, MAX_ROUTE_REASON))
    }
}

/// Where a switch and return left its run to come back to ([`TrailRun::returns`]): when the route it switched to ends
/// with a result, the run enters the trail and script of leg `leg` again, at `at`, the result its state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ReturnPoint {
    /// The leg of the route whose trail, pinned script included, the run comes back to, counted from 0.
    pub leg: u32,
    pub at: String,
    /// The ant whose switch and return left it.
    pub by: UserId,
    pub reason: String,
}

/// How a trail takes the route changes ants answering its steps ask for (its meta's `route_changes`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RouteChanges {
    /// Applied when the step is answered.
    #[default]
    Auto,
    /// Put to the run's navigator, which takes or refuses each.
    Ask,
    /// Refused.
    Off,
}

impl RouteChanges {
    pub fn name(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Ask => "ask",
            Self::Off => "off",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        [Self::Auto, Self::Ask, Self::Off].into_iter().find(|kind| kind.name() == name)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_move_reads_and_writes_its_mover_by_who() {
        let via = LegVia {
            kind: MoveKind::Switch,
            by: Mover::Ant { ant: "dev-a".parse().unwrap() },
            reason: Some("flaky test, bisect first".to_owned()),
            outcome: None,
        };
        let value = serde_json::to_value(&via).unwrap();
        assert_eq!(
            value,
            json!({"kind": "switch", "by": {"who": "ant", "ant": "dev-a"}, "reason": "flaky test, bisect first"})
        );
        assert_eq!(serde_json::from_value::<LegVia>(value).unwrap(), via);
        assert_eq!(serde_json::to_value(LegVia::default()).unwrap(), json!({"kind": "start"}));
    }

    #[test]
    fn a_route_shows_each_move_with_its_outcome_kind_mover_and_reason() {
        let ant = Mover::Ant { ant: "dev-a".parse().unwrap() };
        let via = |kind, by: &Mover, reason: Option<&str>, outcome: Option<&str>| LegVia {
            kind,
            by: by.clone(),
            reason: reason.map(str::to_owned),
            outcome: outcome.map(str::to_owned),
        };
        assert_eq!(via(MoveKind::Goto, &Mover::Script, None, None).arrow(), " -> ");
        assert_eq!(via(MoveKind::Goto, &Mover::Script, Some("ok"), Some("bug")).arrow(), " -[bug: ok]-> ");
        let switch = via(MoveKind::Switch, &ant, Some("flaky test, bisect first"), Some("bug"));
        assert_eq!(switch.arrow(), " -[bug: switch by dev-a: flaky test, bisect first]-> ");
        let long = "x".repeat(MAX_MOVE_REASON);
        let arrow = via(MoveKind::Return, &ant, Some(&long), None).arrow();
        assert!(arrow.starts_with(" -[return by dev-a: xxx") && arrow.chars().count() < MAX_ROUTE_REASON + 40);
        assert_eq!(move_reason(Some("  ")), Ok(None));
        assert!(move_reason(Some(&format!("{long}x"))).is_err());
    }

    #[test]
    fn a_route_change_is_whole_before_it_goes() {
        let change = RouteChange {
            kind: ChangeKind::SwitchAndReturn,
            trail: Some("bisect".parse().unwrap()),
            at: None,
            state: None,
            return_at: Some("report".to_owned()),
            reason: "flaky test".to_owned(),
            run: None,
        };
        assert_eq!(change.check(), Ok(()));
        assert_eq!(change.place(), "bisect");
        assert!(RouteChange { return_at: None, ..change.clone() }.check().unwrap_err().contains("return_at"));
        assert!(RouteChange { kind: ChangeKind::Switch, ..change.clone() }.check().is_err());
        assert!(RouteChange { reason: " ".to_owned(), ..change.clone() }.check().unwrap_err().contains("reason"));
        assert!(RouteChange { trail: None, ..change.clone() }.check().is_err());
        let run = Some(RunId::generate());
        let told = RouteChange { kind: ChangeKind::Detour, trail: None, return_at: None, run, ..change };
        assert_eq!(told.check(), Ok(()));
        assert_eq!(ChangeKind::parse("switch_and_return"), Some(ChangeKind::SwitchAndReturn));
    }

    #[test]
    fn places_show_as_trail_at_waypoint_and_outcomes_are_names() {
        let place = Place { trail: "fix".parse().unwrap(), at: Some("patch".to_owned()) };
        assert_eq!(place.to_string(), "fix@patch");
        assert_eq!(Place { at: None, ..place }.to_string(), "fix");
        assert!(is_outcome_name("cannot_reproduce") && !is_outcome_name("two words") && !is_outcome_name(""));
        assert_eq!(RouteChanges::parse("ask"), Some(RouteChanges::Ask));
        assert_eq!(RouteChanges::parse("sometimes"), None);
    }
}
