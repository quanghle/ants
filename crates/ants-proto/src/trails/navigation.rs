//! A run's navigation: the turn a run waits on its navigator for ([`Navigation`]), at a fork, at a freehand place, for
//! a route change under `ask` or for the first place of a run started for a goal; the message waking the navigator, which names the run ([`NavigatorWake`]); and the
//! navigator's answer with the `navigate` tool ([`Navigate`]), carried to the run's conductor in a notice when the
//! navigator is another ant ([`crate::NoticeKind::Navigate`]).

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{ChangeKind, HeldChange, Place, move_reason};
#[cfg(doc)]
use crate::{Envelope, StatusUpdate, TrailSession};
use crate::{RunId, TrailName, TrailRun, UserId};

/// Most bytes of a run's compact journey summary, which waking its navigator carries.
pub const MAX_JOURNEY_SUMMARY: usize = 4096;
/// Why a run waits on its navigator ([`Navigation::kind`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NavigationKind {
    /// A fork() ended the leg at an outcome its place declares: the navigator chooses where the run goes next.
    Fork,
    /// The leg is at a freehand place: the navigator works it in its own turns, then names the place's outcome and
    /// where the run goes next.
    Freehand,
    /// An ant answering a step asked a route change, which the trail's meta puts to the navigator
    /// (`route_changes` ask): the navigator takes or refuses it.
    Request,
    /// The run was started for a goal ([`crate::TrailRun::goal`]) and has no place yet: the navigator chooses its
    /// first, the move entering it a start by the navigator.
    Start,
}

impl NavigationKind {
    /// Its name on the wire, as serde writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fork => "fork",
            Self::Freehand => "freehand",
            Self::Request => "request",
            Self::Start => "start",
        }
    }
}

/// The turn a run waits on its navigator for ([`TrailRun::navigation`]): the conductor's daemon wakes the navigator
/// once on the run's thread, the message's id derived from the run and [`Navigation::since`], so a restarted daemon
/// sending it again sends the same message, which the bus keeps once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Navigation {
    pub kind: NavigationKind,
    /// The ant choosing: the run's conductor, or the colony's navigator when its settings name one.
    pub navigator: UserId,
    /// The leg of the route the run waits at, counted from 0; 0 for a start, the run on no leg yet.
    pub leg: u32,
    /// The fork() call the leg ended with, or the call of the step whose route change waits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub call: Option<u32>,
    /// When the navigator was asked, or asked again after a detour of its own ended.
    pub since: DateTime<Utc>,
    /// Whether the message waking the navigator is stored.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub woken: bool,
    /// The detour the navigator took, under way: the run comes back to the navigator once it ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detour: Option<RunId>,
}

/// A run's wait on its navigator as humans see it: what its record holds ([`TrailRun::navigation`]), with the outcome
/// its leg forked at and the route change put to the navigator, from the run's session ([`TrailSession::changes`]).
/// Its conductor's daemon tells each change of it on the run's thread ([`StatusUpdate::Navigation`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NavigationWait {
    #[serde(flatten)]
    pub navigation: Navigation,
    /// The outcome the leg forked at, for a fork.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// The route change the navigator takes or refuses, for a request, while the run's session holds it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<AskedChange>,
}

impl NavigationWait {
    /// The wait of `run` on its navigator, `changes` the route changes its session holds; none while it waits on none.
    pub fn of(run: &TrailRun, changes: &[HeldChange]) -> Option<Self> {
        let navigation = run.navigation.clone()?;
        let leg = usize::try_from(navigation.leg).ok().and_then(|leg| run.route.get(leg));
        let outcome = leg.and_then(|leg| leg.outcome.clone()).filter(|_| navigation.kind == NavigationKind::Fork);
        let change = match (navigation.kind, navigation.call) {
            (NavigationKind::Request, Some(call)) => {
                changes.iter().find(|held| held.call == call).map(|held| AskedChange {
                    kind: held.change.kind,
                    trail: held.change.trail.clone(),
                    at: held.change.at.clone(),
                    by: held.by.clone(),
                    reason: held.change.reason.clone(),
                })
            }
            _ => None,
        };
        Some(Self { navigation, outcome, change })
    }
}

/// A route change an ant asked answering a step, put to the run's navigator ([`NavigationWait::change`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct AskedChange {
    pub kind: ChangeKind,
    /// The saved trail it goes to; none for a run the ant started with an inline script.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// The ant asking: the step's recipient.
    pub by: UserId,
    pub reason: String,
}

impl AskedChange {
    /// Where it goes: `trail@waypoint`, `trail`, or `an inline script`.
    pub fn place(&self) -> String {
        match &self.trail {
            Some(trail) => Place { trail: trail.clone(), at: self.at.clone() }.to_string(),
            None => "an inline script".to_owned(),
        }
    }
}

/// What a message waking a run's navigator names ([`Envelope::navigates`]): the run and where it waits, so that the
/// navigator's `navigate`, `leave_tip` and `trail_tips` know them. Only the run's conductor's daemon sets it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct NavigatorWake {
    pub run: RunId,
    pub kind: NavigationKind,
    /// The place the run waits at; none for an inline script's.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<Place>,
    /// When the navigator was asked ([`Navigation::since`]): the navigation an answer to this wake names
    /// ([`Navigate::since`]).
    pub since: DateTime<Utc>,
}

/// What a navigator does with `navigate` ([`Navigate::action`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum NavigateAction {
    /// Enter a place: a saved trail at a waypoint, or the leg's own trail at another.
    Go,
    /// Run a saved trail as a child run, then come back to the navigator with its result.
    Detour,
    /// End the run, its state the result.
    Finish,
    /// Take the route change the run waits on, as asked.
    Take,
    /// Refuse the route change the run waits on: the script goes on with the step's answer.
    Refuse,
}

impl NavigateAction {
    pub const ALL: [Self; 5] = [Self::Go, Self::Detour, Self::Finish, Self::Take, Self::Refuse];

    /// Its name on the wire, as serde writes it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Go => "go",
            Self::Detour => "detour",
            Self::Finish => "finish",
            Self::Take => "take",
            Self::Refuse => "refuse",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|action| action.as_str() == name)
    }

    /// Whether the action answers a route change ([`NavigationKind::Request`]): take or refuse.
    pub fn answers_request(self) -> bool {
        matches!(self, Self::Take | Self::Refuse)
    }
}

impl fmt::Display for NavigateAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A navigator's answer to a run waiting on it, as `navigate` gives it ([`Envelope::navigate`] on its notice to the
/// run's conductor when the navigator is another ant).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Navigate {
    pub run: RunId,
    /// When the navigator was asked, as the wake it answers says ([`NavigatorWake::since`]): an answer to a navigation
    /// the run no longer waits on, delivered late, is refused.
    pub since: DateTime<Utc>,
    pub action: NavigateAction,
    /// The saved trail to go to or take a detour on: the leg's own without one, for go.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trail: Option<TrailName>,
    /// The waypoint to enter it at; its start without one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// The input of the place or detour, or the run's result for finish.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<Value>,
    /// The outcome of the place left: one a freehand place declares.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    /// Why, 1 to [`crate::MAX_MOVE_REASON`] characters.
    pub reason: String,
}

impl Navigate {
    /// Check the answer is whole: a reason of 1 to [`crate::MAX_MOVE_REASON`] characters, a trail for a detour, a
    /// trail or waypoint for go, and neither for the other actions.
    pub fn check(&self) -> Result<(), String> {
        if move_reason(Some(&self.reason))?.is_none() {
            return Err("navigate takes a reason: why the run goes there".to_owned());
        }
        let places = self.trail.is_some() || self.at.is_some();
        match self.action {
            NavigateAction::Go if !places => Err("go names the place to enter: a trail, a waypoint or both".to_owned()),
            NavigateAction::Detour if self.trail.is_none() => {
                Err("a detour names the saved trail to run, `trail`".to_owned())
            }
            NavigateAction::Finish | NavigateAction::Take | NavigateAction::Refuse if places => {
                Err(format!("{} names no place; go and detour do", self.action))
            }
            _ => Ok(()),
        }
    }

    /// Where it goes: `trail@waypoint`, `trail`, `@waypoint` for a waypoint of the leg's own trail, or nowhere.
    pub fn place(&self) -> String {
        match (&self.trail, &self.at) {
            (Some(trail), at) => Place { trail: trail.clone(), at: at.clone() }.to_string(),
            (None, Some(at)) => format!("@{at}"),
            (None, None) => String::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn go() -> Navigate {
        Navigate {
            run: RunId::generate(),
            since: DateTime::UNIX_EPOCH,
            action: NavigateAction::Go,
            trail: Some("fix".parse().unwrap()),
            at: Some("patch".to_owned()),
            state: Some(json!({"issue": 7})),
            outcome: None,
            reason: "a bug the map says fix patches".to_owned(),
        }
    }

    #[test]
    fn a_navigate_answer_is_whole_before_it_goes() {
        assert_eq!(go().check(), Ok(()));
        assert_eq!(go().place(), "fix@patch");
        assert!(Navigate { reason: " ".to_owned(), ..go() }.check().unwrap_err().contains("reason"));
        assert!(Navigate { trail: None, at: None, ..go() }.check().unwrap_err().contains("names the place"));
        assert_eq!(Navigate { trail: None, ..go() }.place(), "@patch");
        let detour = Navigate { action: NavigateAction::Detour, trail: None, ..go() };
        assert!(detour.check().unwrap_err().contains("saved trail"));
        let finish = Navigate { action: NavigateAction::Finish, ..go() };
        assert!(finish.check().unwrap_err().contains("finish names no place"));
        assert_eq!(Navigate { trail: None, at: None, ..finish }.check(), Ok(()));
        assert_eq!(NavigateAction::parse("refuse"), Some(NavigateAction::Refuse));
        assert!(NavigateAction::Take.answers_request() && !NavigateAction::Go.answers_request());
    }

    #[test]
    fn a_navigation_not_yet_woken_leaves_woken_out() {
        let navigation = Navigation {
            kind: NavigationKind::Fork,
            navigator: "lead".parse().unwrap(),
            leg: 0,
            call: Some(3),
            since: DateTime::UNIX_EPOCH,
            woken: false,
            detour: None,
        };
        let value = serde_json::to_value(&navigation).unwrap();
        assert_eq!(
            value,
            json!({"kind": "fork", "navigator": "lead", "leg": 0, "call": 3, "since": "1970-01-01T00:00:00Z"})
        );
        assert_eq!(serde_json::from_value::<Navigation>(value).unwrap(), navigation);
    }
}
