//! The trail map's vocabulary: a [`Place`] a run can be at, described by a [`PlaceSpec`], which a trail's meta
//! declares as a [`TrailPlace`]; the move that entered each leg of a run's route ([`LegVia`]: its [`MoveKind`], its
//! [`Mover`], its reason and the outcome of the place left); and how a trail takes the route changes the ants
//! answering its steps ask for ([`RouteChanges`]).

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use super::MAX_TRAIL_DESCRIPTION;
use crate::questions::breaks_line;
use crate::{TrailName, UserId};

/// Most characters of a move's reason.
pub const MAX_MOVE_REASON: usize = 500;
/// Most outcomes a place declares.
pub const MAX_PLACE_OUTCOMES: usize = 16;
/// Most characters of an outcome's name: letters, digits, `-` and `_`.
pub const MAX_OUTCOME_NAME: usize = 40;
/// Most characters of a freehand place's instructions ([`PlaceSpec::freehand`]).
pub const MAX_FREEHAND: usize = 4000;

/// A place on the map: a saved trail, entered at one of its waypoints, or at its start for a trail without waypoints.
/// Shown as `trail@waypoint`, or `trail`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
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

/// How a trail takes the route changes ants answering its steps ask for (its meta's `route_changes`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
    fn places_show_as_trail_at_waypoint_and_outcomes_are_names() {
        let place = Place { trail: "fix".parse().unwrap(), at: Some("patch".to_owned()) };
        assert_eq!(place.to_string(), "fix@patch");
        assert_eq!(Place { at: None, ..place }.to_string(), "fix");
        assert!(is_outcome_name("cannot_reproduce") && !is_outcome_name("two words") && !is_outcome_name(""));
        assert_eq!(RouteChanges::parse("ask"), Some(RouteChanges::Ask));
        assert_eq!(RouteChanges::parse("sometimes"), None);
    }
}
