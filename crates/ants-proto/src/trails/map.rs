//! The trail map: every move a run of a saved trail took is an edge ([`MapEdge`]) from the place it left, or the run's
//! start, and the outcome that place ended with, to the place it entered. The conductor's daemon keeps one
//! [`MapMove`] per run and leg in [`TRAIL_MAP_BUCKET`], written as the leg starts, and credits the run once it is known
//! how the run served what it was for ([`MapCredit`]): its own rating (weight 1), the outcome of the task attempt the
//! run is linked to (2), or a human's credit (3), the strongest given counting. Humans pin and ban edges
//! ([`MapMark`]). A [`TrailMap`] folds the bucket on read: per edge the runs that took it, their weighted credits,
//! the latest reasons, its last use and its marks, leaving out the moves of untrusted runs and those older than
//! [`TRAIL_MAP_FADE`]; it ranks the edges from a place by a seeded draw from Beta(1 + worked + partly/2, 1 + failed +
//! partly/2) of their weighted credits, as a search for trails ranks them by their ratings. Humans retire places too
//! ([`PlaceRetired`]): the edges into a retired place show, marked, but no search ranks them; nor the edges of a trail
//! the colony removed, once the map is told the trails it has saved ([`TrailMap::saved`]). The map folds each run's
//! moves into its route too ([`RouteSummary`]), for a dream to find the routes runs take often with good outcomes. Each
//! ant's daemon puts the proposals of its dreams on the map beside its moves ([`MapProposals`]), for humans to see.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::ratings::{Fit, Query, beta_draw};
#[cfg(doc)]
use crate::TRAIL_MAP_BUCKET;
use crate::{
    Error, MAP_CREDIT, MAP_DREAM, MAP_HUMAN_CREDIT, MAP_MARK, MAP_RETIRED, MAX_MOVE_REASON, MAX_RATING_TASK,
    MAX_RATING_WHY, MAX_TITLE, MoveKind, Mover, Place, RatingOutcome, RunId, TRAIL_CLOCK_SKEW, ThreadId, TrailLeg,
    TrailName, TrailPlace, TrailRun, UserId, is_outcome_name, trail_map_credit_key, trail_map_human_credit_key,
    trail_map_mark_key, trail_map_move_key, trail_map_retired_key,
};

mod proposals;
mod routes;

pub use proposals::{
    MAX_MAP_PROPOSALS, MAX_PROPOSAL_PLACES, MAX_PROPOSAL_TEXT, MapProposal, MapProposals, ProposalKind, ProposalState,
};
pub use routes::RouteSummary;

/// How long a move counts on the map: an older one has faded out of it.
pub const TRAIL_MAP_FADE: Duration = Duration::from_hours(90 * 24);
/// How long [`TRAIL_MAP_BUCKET`] keeps a conductor's move or credit after its put: a day past [`TRAIL_MAP_FADE`].
pub const TRAIL_MAP_KEPT: Duration = Duration::from_hours(91 * 24);
/// Most of an edge's latest reasons an [`EdgeSummary`] keeps.
pub const MAP_LATEST_REASONS: usize = 3;
/// Most characters of a move's goal and a credit's task: what the run was for.
pub const MAX_MAP_GOAL: usize = MAX_RATING_TASK;
/// Most characters of a credit's reason.
pub const MAX_CREDIT_WHY: usize = MAX_RATING_WHY;
/// Fewest credited runs of an edge autopilot takes without a human's pin ([`EdgeSummary::autopilot`]).
pub const AUTOPILOT_RUNS: u32 = 5;
/// Least weighted share of an edge's credits that worked for autopilot to take it ([`EdgeSummary::autopilot`]).
pub const AUTOPILOT_WORKED: f64 = 0.8;
/// Fewest credited runs of an edge with a good record ([`EdgeSummary::proven`]): where none leaves a place, its
/// navigator is asked to explore.
pub const PROVEN_RUNS: u32 = 3;

/// An edge of the map: from a place, or a run's start (`from` none), and the outcome that place ended with (none when
/// the move named none), to a place. Shown as `start -> fix`, `triage@classify -> fix` or
/// `triage@classify -[bug]-> fix`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MapEdge {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<Place>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    pub to: Place,
}

/// 16 lowercase hex digits of the SHA-256 of `parts`, a 0 byte between each two.
fn short_hash(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for (n, part) in parts.iter().enumerate() {
        if n > 0 {
            hash.update([0]);
        }
        hash.update(part);
    }
    hash.finalize()[..8].iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A place's id in a key ([`trail_map_retired_key`]): 16 lowercase hex digits of the SHA-256 of the place as shown.
pub fn place_id(place: &Place) -> String {
    short_hash(&[&place.to_string()])
}

/// The tip key of the tips left at a fork of `place`, in the tips of the place's trail: `fork:` and the place as
/// shown, `fork:triage@classify`.
pub fn fork_tip_key(place: &Place) -> String {
    format!("{FORK_TIP_PREFIX}{place}")
}

/// What the tip key of a tip left at a fork starts with ([`fork_tip_key`]).
pub const FORK_TIP_PREFIX: &str = "fork:";

/// Whether `tip_key` is that of tips left at a fork ([`fork_tip_key`]), which navigation turns carry, not steps.
pub fn is_fork_tip_key(tip_key: &str) -> bool {
    tip_key.starts_with(FORK_TIP_PREFIX)
}

/// The places of the saved trail `trail`, described as `description` with `places` its meta's, each with what it is
/// for: its waypoints, or its start for a trail without waypoints, a place without a description of its own taking
/// the trail's.
pub fn trail_places(trail: &TrailName, description: &str, places: &[TrailPlace]) -> Vec<(Place, String)> {
    let described = |spec: &str| if spec.trim().is_empty() { description.to_owned() } else { spec.to_owned() };
    if places.is_empty() {
        return vec![(Place { trail: trail.clone(), at: None }, description.to_owned())];
    }
    places
        .iter()
        .map(|place| (Place { trail: trail.clone(), at: place.at.clone() }, described(&place.spec.description)))
        .collect()
}

/// A place as shown, `trail@waypoint` or `trail`: a trail's name, and a waypoint of 1 to [`MAX_TITLE`] letters,
/// digits and `_`.
impl FromStr for Place {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (trail, at) = match s.split_once('@') {
            Some((trail, at)) => (trail, Some(at)),
            None => (s, None),
        };
        let trail = trail.parse().map_err(|e| format!("{s:?} is no place, trail or trail@waypoint: {e}"))?;
        let named = |at: &str| {
            !at.is_empty() && at.len() <= MAX_TITLE && at.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        };
        if let Some(at) = at.filter(|at| !named(at)) {
            return Err(format!(
                "{s:?} is no place: waypoint {at:?} is no name of 1-{MAX_TITLE} letters, digits and '_'"
            ));
        }
        Ok(Self { trail, at: at.map(str::to_owned) })
    }
}

impl MapEdge {
    /// The edge's id in a key ([`trail_map_mark_key`]): 16 lowercase hex digits of the SHA-256 of its places and
    /// outcome.
    pub fn id(&self) -> String {
        let from = self.from.as_ref().map_or_default(ToString::to_string);
        short_hash(&[&from, self.outcome.as_deref().unwrap_or_default(), &self.to.to_string()])
    }

    /// Check its outcome: a name ([`is_outcome_name`]).
    pub fn check(&self) -> Result<(), Error> {
        match &self.outcome {
            Some(outcome) if !is_outcome_name(outcome) => {
                Err(Error::InvalidMapRecord(format!("an outcome {outcome:?} is no name")))
            }
            _ => Ok(()),
        }
    }
}

impl fmt::Display for MapEdge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.from {
            Some(from) => write!(f, "{from}")?,
            None => f.write_str("start")?,
        }
        match &self.outcome {
            Some(outcome) => write!(f, " -[{outcome}]-> {}", self.to),
            None => write!(f, " -> {}", self.to),
        }
    }
}

/// The place a leg is at, as the map knows it: none for an inline script's, and none for a trail only the conductor's
/// machine has ([`TrailLeg::local`]).
pub fn leg_place(leg: &TrailLeg) -> Option<Place> {
    let trail = leg.trail.clone().filter(|_| !leg.local)?;
    Some(Place { trail, at: leg.at.clone() })
}

/// A move of a run in [`TRAIL_MAP_BUCKET`], under [`MapMove::key`]: how leg `leg` of the run was entered, put by the
/// run's conductor as the leg starts. Readers should treat unknown fields as additions, not errors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MapMove {
    pub conductor: UserId,
    pub run: RunId,
    /// The leg's index in the run's route.
    pub leg: u32,
    #[serde(flatten)]
    pub edge: MapEdge,
    pub kind: MoveKind,
    #[serde(default, skip_serializing_if = "Mover::is_script")]
    pub by: Mover,
    /// Why, as the mover said.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// When the leg started.
    pub at: DateTime<Utc>,
    /// Whether the run was untrusted ([`crate::TrailRating::untrusted`]): its moves count for nothing.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untrusted: bool,
    /// What the run was for, when it was started for a goal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
}

impl MapMove {
    /// The move that entered leg `leg` of `run`'s route: none when that leg is at no place ([`leg_place`]). A leg
    /// after one at no place, an inline script's, enters the map there, as a start does.
    pub fn of(run: &TrailRun, leg: usize) -> Option<Self> {
        let entered = run.route.get(leg)?;
        let to = leg_place(entered)?;
        let from = leg.checked_sub(1).and_then(|left| run.route.get(left)).and_then(leg_place);
        let outcome = entered.via.outcome.clone().filter(|_| from.is_some());
        Some(Self {
            conductor: run.conductor.clone(),
            run: run.run.clone(),
            leg: u32::try_from(leg).ok()?,
            edge: MapEdge { from, outcome, to },
            kind: entered.via.kind,
            by: entered.via.by.clone(),
            reason: entered.via.reason.clone(),
            at: entered.started_at,
            untrusted: !run.origin.trusted(),
            goal: run.goal.as_deref().map(|goal| crate::one_line(goal, MAX_MAP_GOAL)).filter(|goal| !goal.is_empty()),
        })
    }

    /// Its key in [`TRAIL_MAP_BUCKET`] ([`trail_map_move_key`]).
    pub fn key(&self) -> String {
        trail_map_move_key(&self.conductor, &self.run, self.leg)
    }

    /// Check what a reader takes from the bucket: the move is stored under its own key, and within its bounds: an
    /// outcome that is a name, a reason of at most [`MAX_MOVE_REASON`] characters and a goal of at most
    /// [`MAX_MAP_GOAL`].
    pub fn check_key(&self, key: &str) -> Result<(), Error> {
        if key != self.key() {
            return Err(Error::ForeignMapRecord { key: self.key(), at: key.to_owned() });
        }
        self.edge.check()?;
        if self.reason.as_ref().is_some_and(|reason| reason.chars().count() > MAX_MOVE_REASON) {
            return Err(Error::InvalidMapRecord(format!("a reason has at most {MAX_MOVE_REASON} characters")));
        }
        if self.goal.as_ref().is_some_and(|goal| goal.chars().count() > MAX_MAP_GOAL) {
            return Err(Error::InvalidMapRecord(format!("a goal has at most {MAX_MAP_GOAL} characters")));
        }
        Ok(())
    }

    /// Whether it counts on the map at `now`: of a trusted run, no older than [`TRAIL_MAP_FADE`] and dated no more than
    /// [`TRAIL_CLOCK_SKEW`] ahead.
    pub fn counts(&self, now: DateTime<Utc>) -> bool {
        let age = (now - self.at).to_std().unwrap_or_default();
        !self.untrusted && self.at <= now + TRAIL_CLOCK_SKEW && age <= TRAIL_MAP_FADE
    }
}

/// Where a run's credit came from, weakest first: the source of the strongest credit given counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CreditSource {
    /// The conductor's own rating of the run (`rate_trail`).
    Own,
    /// The outcome of the task attempt the run is linked to.
    Task,
    /// A human's credit (`ants trail credit`).
    Human,
}

impl CreditSource {
    /// What a credit of this source weighs on the map: 1, 2 or 3.
    pub fn weight(self) -> f64 {
        match self {
            Self::Own => 1.0,
            Self::Task => 2.0,
            Self::Human => 3.0,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Own => "own",
            Self::Task => "task",
            Self::Human => "human",
        }
    }
}

impl fmt::Display for CreditSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How a run served what it was for, crediting each of its moves on the map: in [`TRAIL_MAP_BUCKET`] under
/// [`MapCredit::key`], the conductor's beside its run's moves, a human's under a key only humans write. Crediting the
/// run again from the same place replaces it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MapCredit {
    pub conductor: UserId,
    pub run: RunId,
    pub outcome: RatingOutcome,
    pub source: CreditSource,
    /// Who gave it: the conductor, of its own rating or its task's outcome, or the human.
    pub by: UserId,
    /// What the run was for: the rating's task, or the title of the task the run is linked to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    pub at: DateTime<Utc>,
}

impl MapCredit {
    /// Its key in [`TRAIL_MAP_BUCKET`]: [`trail_map_human_credit_key`] for a human's, else [`trail_map_credit_key`].
    pub fn key(&self) -> String {
        match self.source {
            CreditSource::Human => trail_map_human_credit_key(&self.conductor, &self.run),
            CreditSource::Own | CreditSource::Task => trail_map_credit_key(&self.conductor, &self.run),
        }
    }

    /// Check its bounds: a task of at most [`MAX_MAP_GOAL`] characters, a reason of at most [`MAX_CREDIT_WHY`], and a
    /// conductor's credit given by the conductor.
    pub fn check(&self) -> Result<(), Error> {
        if self.task.as_ref().is_some_and(|task| task.chars().count() > MAX_MAP_GOAL) {
            return Err(Error::InvalidMapRecord(format!("a task has at most {MAX_MAP_GOAL} characters")));
        }
        if self.why.as_ref().is_some_and(|why| why.chars().count() > MAX_CREDIT_WHY) {
            return Err(Error::InvalidMapRecord(format!("a reason has at most {MAX_CREDIT_WHY} characters")));
        }
        if self.source != CreditSource::Human && self.by != self.conductor {
            return Err(Error::InvalidMapRecord(format!("{} credits only its own runs", self.by)));
        }
        Ok(())
    }

    /// [`MapCredit::check`], and that it is stored under its own key: a human's credit under a key only humans
    /// write.
    pub fn check_key(&self, key: &str) -> Result<(), Error> {
        if key != self.key() {
            return Err(Error::ForeignMapRecord { key: self.key(), at: key.to_owned() });
        }
        self.check()
    }

    /// Whether it outweighs `other`, a credit of the same run: of a stronger source, or of the same and later.
    pub fn outweighs(&self, other: &Self) -> bool {
        (self.source, self.at) > (other.source, other.at)
    }
}

/// A human's mark on an edge ([`MapMark`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EdgeMark {
    /// To be taken: it ranks first.
    Pinned,
    /// Not to be taken: it ranks last.
    Banned,
}

/// A human's pin or ban of an edge in [`TRAIL_MAP_BUCKET`], under [`MapMark::key`]: one per edge, a later mark
/// replacing it, a delete lifting it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MapMark {
    #[serde(flatten)]
    pub edge: MapEdge,
    pub mark: EdgeMark,
    pub by: UserId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    pub at: DateTime<Utc>,
}

impl MapMark {
    /// Its key in [`TRAIL_MAP_BUCKET`] ([`trail_map_mark_key`]).
    pub fn key(&self) -> String {
        trail_map_mark_key(&self.edge)
    }

    /// Check that it is stored under its own key, with a reason of at most [`MAX_CREDIT_WHY`] characters.
    pub fn check_key(&self, key: &str) -> Result<(), Error> {
        if key != self.key() {
            return Err(Error::ForeignMapRecord { key: self.key(), at: key.to_owned() });
        }
        self.edge.check()?;
        if self.why.as_ref().is_some_and(|why| why.chars().count() > MAX_CREDIT_WHY) {
            return Err(Error::InvalidMapRecord(format!("a reason has at most {MAX_CREDIT_WHY} characters")));
        }
        Ok(())
    }
}

/// A human's retirement of a place from the map in [`TRAIL_MAP_BUCKET`], under [`PlaceRetired::key`]: one per place, a
/// later one replacing it, a delete restoring the place. A retired place is no longer offered: the edges into it show,
/// marked, but no search ranks them, nor a search for a goal's start the place itself. Runs whose scripts go there
/// still do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PlaceRetired {
    pub place: Place,
    pub by: UserId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
    pub at: DateTime<Utc>,
}

impl PlaceRetired {
    /// Its key in [`TRAIL_MAP_BUCKET`] ([`trail_map_retired_key`]).
    pub fn key(&self) -> String {
        trail_map_retired_key(&self.place)
    }

    /// Check that it is stored under its own key, with a reason of at most [`MAX_CREDIT_WHY`] characters.
    pub fn check_key(&self, key: &str) -> Result<(), Error> {
        if key != self.key() {
            return Err(Error::ForeignMapRecord { key: self.key(), at: key.to_owned() });
        }
        if self.why.as_ref().is_some_and(|why| why.chars().count() > MAX_CREDIT_WHY) {
            return Err(Error::InvalidMapRecord(format!("a reason has at most {MAX_CREDIT_WHY} characters")));
        }
        Ok(())
    }
}

/// A record of [`TRAIL_MAP_BUCKET`], told apart by its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MapRecord {
    Move(MapMove),
    Credit(MapCredit),
    Mark(MapMark),
    Retired(PlaceRetired),
    Proposals(MapProposals),
}

impl MapRecord {
    /// The record `value` stored under `key`: none when it does not read, or is not stored under its own key.
    pub fn read(key: &str, value: &[u8]) -> Option<Self> {
        let record = if key.ends_with(&format!(".{MAP_DREAM}.proposals")) {
            Self::Proposals(serde_json::from_slice(value).ok()?)
        } else if key.starts_with(&format!("{MAP_MARK}.")) {
            Self::Mark(serde_json::from_slice(value).ok()?)
        } else if key.starts_with(&format!("{MAP_RETIRED}.")) {
            Self::Retired(serde_json::from_slice(value).ok()?)
        } else if key.starts_with(&format!("{MAP_HUMAN_CREDIT}.")) || key.ends_with(&format!(".{MAP_CREDIT}")) {
            Self::Credit(serde_json::from_slice(value).ok()?)
        } else {
            Self::Move(serde_json::from_slice(value).ok()?)
        };
        let checked = match &record {
            Self::Move(found) => found.check_key(key),
            Self::Credit(found) => found.check_key(key),
            Self::Mark(found) => found.check_key(key),
            Self::Retired(found) => found.check_key(key),
            Self::Proposals(found) => found.check_key(key),
        };
        checked.is_ok().then_some(record)
    }
}

/// The credits of the runs that took an edge, each weighing its source's weight ([`CreditSource::weight`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Credits {
    pub worked: f64,
    pub partly: f64,
    pub failed: f64,
}

impl Credits {
    pub fn add(&mut self, outcome: RatingOutcome, weight: f64) {
        match outcome {
            RatingOutcome::Worked => self.worked += weight,
            RatingOutcome::Partly => self.partly += weight,
            RatingOutcome::Failed => self.failed += weight,
        }
    }

    /// The first parameter of the edge's draw: 1 + worked + partly/2.
    pub fn alpha(&self) -> f64 {
        1.0 + self.worked + self.partly / 2.0
    }

    /// The second parameter of the edge's draw: 1 + failed + partly/2.
    pub fn beta(&self) -> f64 {
        1.0 + self.failed + self.partly / 2.0
    }

    /// The weighted share that worked, a partly counting half; none without credits.
    pub fn rate(&self) -> Option<f64> {
        let total = self.worked + self.partly + self.failed;
        (total > 0.0).then(|| (self.worked + self.partly / 2.0) / total)
    }
}

/// The weighted credits as told: `8 worked, 1.5 partly, 0 failed`.
impl fmt::Display for Credits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} worked, {} partly, {} failed", self.worked, self.partly, self.failed)
    }
}

/// One of an edge's latest reasons: why a run took it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct EdgeReason {
    pub reason: String,
    pub kind: MoveKind,
    #[serde(default, skip_serializing_if = "Mover::is_script")]
    pub by: Mover,
    pub run: RunId,
    pub at: DateTime<Utc>,
}

/// What the map knows of an edge: the runs that took it within [`TRAIL_MAP_FADE`], trusted ones only, and how they
/// were credited.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct EdgeSummary {
    #[serde(flatten)]
    pub edge: MapEdge,
    /// Runs that took it.
    pub runs: u32,
    /// Of those, the runs credited.
    pub credited: u32,
    pub credits: Credits,
    /// Its [`MAP_LATEST_REASONS`] latest reasons, latest first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<EdgeReason>,
    /// When a run last took it; none for an edge only marked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pinned: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub banned: bool,
    /// Whether a human retired the place it enters ([`PlaceRetired`]): no search ranks it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retired: bool,
    /// Whether the place it leaves or enters is of a trail the colony no longer has saved ([`TrailMap::saved`]): no
    /// search ranks it until a trail of that name is saved again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub removed: bool,
}

impl EdgeSummary {
    fn new(edge: MapEdge) -> Self {
        Self {
            edge,
            runs: 0,
            credited: 0,
            credits: Credits::default(),
            reasons: Vec::new(),
            last_used: None,
            pinned: false,
            banned: false,
            retired: false,
            removed: false,
        }
    }

    /// Whether searches and navigators offer it: neither into a retired place nor of a removed trail.
    pub fn offered(&self) -> bool {
        !self.retired && !self.removed
    }

    /// Why autopilot takes the edge without a navigator's turn, as the move's reason: `pinned` for one a human pinned,
    /// or its record, `7 credited runs, 86% worked`, for one with at least [`AUTOPILOT_RUNS`] credited runs of which
    /// at least [`AUTOPILOT_WORKED`] worked by weight ([`Credits::rate`], a partly counting half). None for any other,
    /// and for one banned or not offered ([`EdgeSummary::offered`]).
    pub fn autopilot(&self) -> Option<String> {
        if self.banned || !self.offered() {
            return None;
        }
        if self.pinned {
            return Some("pinned".to_owned());
        }
        let rate = self.credits.rate()?;
        (self.credited >= AUTOPILOT_RUNS && rate >= AUTOPILOT_WORKED)
            .then(|| format!("{} credited runs, {:.0}% worked", self.credited, rate * 100.0))
    }

    /// Whether the edge has a good record: at least [`PROVEN_RUNS`] credited runs, of which more than half worked by
    /// weight, neither banned nor left unoffered ([`EdgeSummary::offered`]).
    pub fn proven(&self) -> bool {
        !self.banned
            && self.offered()
            && self.credited >= PROVEN_RUNS
            && self.credits.rate().is_some_and(|rate| rate > 0.5)
    }

    fn took(&mut self, taken: &MapMove, credit: Option<&MapCredit>) {
        self.runs += 1;
        if let Some(credit) = credit {
            self.credited += 1;
            self.credits.add(credit.outcome, credit.source.weight());
        }
        self.last_used = self.last_used.max(Some(taken.at));
        let Some(reason) = &taken.reason else { return };
        let reason = EdgeReason {
            reason: reason.clone(),
            kind: taken.kind,
            by: taken.by.clone(),
            run: taken.run.clone(),
            at: taken.at,
        };
        let at = self.reasons.partition_point(|kept| (kept.at, &kept.run) > (reason.at, &reason.run));
        if at < MAP_LATEST_REASONS {
            self.reasons.insert(at, reason);
            self.reasons.truncate(MAP_LATEST_REASONS);
        }
    }
}

/// An edge as [`TrailMap::ranked`] ranks it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct RankedEdge {
    #[serde(flatten)]
    pub summary: EdgeSummary,
    /// Its draw, which ranks it among the edges neither pinned nor banned.
    pub draw: f64,
}

/// The map as [`TRAIL_MAP_BUCKET`] holds it at `now`, given its records as they come. Pure: the time is given.
#[derive(Debug, Clone)]
pub struct TrailMap {
    now: DateTime<Utc>,
    /// The moves that count, shared with the records a reader keeps between reads ([`TrailMap::add_move`]).
    moves: Vec<Arc<MapMove>>,
    /// The strongest credit of each run, by conductor and run.
    credits: HashMap<(UserId, RunId), MapCredit>,
    marks: BTreeMap<MapEdge, MapMark>,
    retired: BTreeMap<Place, PlaceRetired>,
    /// The latest proposals of each ant's dreams.
    proposals: BTreeMap<UserId, MapProposals>,
    /// The trails the colony has saved, when told ([`TrailMap::saved`]).
    saved: Option<BTreeSet<TrailName>>,
}

impl TrailMap {
    pub fn new(now: DateTime<Utc>) -> Self {
        Self {
            now,
            moves: Vec::new(),
            credits: HashMap::new(),
            marks: BTreeMap::new(),
            retired: BTreeMap::new(),
            proposals: BTreeMap::new(),
            saved: None,
        }
    }

    /// Tell the map `trails`, the names of the trails the colony has saved: an edge leaving or entering a place of
    /// another trail is of a removed trail ([`EdgeSummary::removed`]), listed but offered by no search, as the records
    /// of other ants' runs stay until they fade. Until told, every trail counts as saved.
    pub fn saved(&mut self, trails: impl IntoIterator<Item = TrailName>) {
        self.saved = Some(trails.into_iter().collect());
    }

    /// Whether `place` is of a trail the colony has saved, as far as the map was told ([`TrailMap::saved`]).
    pub fn is_saved(&self, place: &Place) -> bool {
        self.saved.as_ref().is_none_or(|saved| saved.contains(&place.trail))
    }

    /// Fold in the record `value` under `key` of the bucket, unless it does not read ([`MapRecord::read`]).
    pub fn read(&mut self, key: &str, value: &[u8]) {
        if let Some(record) = MapRecord::read(key, value) {
            self.add(record);
        }
    }

    /// Fold in `record`: a move that does not count ([`MapMove::counts`]) is left out, a credit dated ahead too, and of
    /// a run's credits the one that outweighs the others ([`MapCredit::outweighs`]) is kept, as is an edge's latest
    /// mark and a place's latest retirement.
    pub fn add(&mut self, record: MapRecord) {
        match record {
            MapRecord::Move(taken) => self.add_move(Arc::new(taken)),
            MapRecord::Credit(credit) if credit.at <= self.now + TRAIL_CLOCK_SKEW => {
                let run = (credit.conductor.clone(), credit.run.clone());
                match self.credits.get(&run) {
                    Some(kept) if !credit.outweighs(kept) => {}
                    _ => {
                        self.credits.insert(run, credit);
                    }
                }
            }
            MapRecord::Credit(_) => {}
            MapRecord::Mark(mark) => match self.marks.get(&mark.edge) {
                Some(kept) if kept.at >= mark.at => {}
                _ => {
                    self.marks.insert(mark.edge.clone(), mark);
                }
            },
            MapRecord::Retired(retired) => match self.retired.get(&retired.place) {
                Some(kept) if kept.at >= retired.at => {}
                _ => {
                    self.retired.insert(retired.place.clone(), retired);
                }
            },
            MapRecord::Proposals(proposals) => match self.proposals.get(&proposals.ant) {
                Some(kept) if kept.at >= proposals.at => {}
                _ => {
                    self.proposals.insert(proposals.ant.clone(), proposals);
                }
            },
        }
    }

    /// Fold in `taken`, a move a reader keeps between reads, sharing it: left out when it does not count
    /// ([`MapMove::counts`]), as [`TrailMap::add`] leaves it.
    pub fn add_move(&mut self, taken: Arc<MapMove>) {
        if taken.counts(self.now) {
            self.moves.push(taken);
        }
    }

    /// The places humans retired, by place.
    pub fn retired(&self) -> impl Iterator<Item = &PlaceRetired> {
        self.retired.values()
    }

    /// The proposals of each ant's dreams on the map, by ant.
    pub fn proposals(&self) -> impl Iterator<Item = &MapProposals> {
        self.proposals.values()
    }

    /// The retirement of `place`, if a human retired it.
    pub fn retirement(&self, place: &Place) -> Option<&PlaceRetired> {
        self.retired.get(place)
    }

    /// The mark a human put on `edge`, if any.
    pub fn mark(&self, edge: &MapEdge) -> Option<&MapMark> {
        self.marks.get(edge)
    }

    /// The credit counting for `conductor`'s run `run`, if any.
    pub fn credit(&self, conductor: &UserId, run: &RunId) -> Option<&MapCredit> {
        self.credits.get(&(conductor.clone(), run.clone()))
    }

    /// Every edge a counted move took or a human marked, by edge.
    pub fn edges(&self) -> Vec<EdgeSummary> {
        self.summaries(|_| true)
    }

    /// The edges from `from`, a place or the start (none), and of the outcome `outcome`, or of any outcome when it is
    /// none, by edge.
    pub fn edges_from(&self, from: Option<&Place>, outcome: Option<&str>) -> Vec<EdgeSummary> {
        self.summaries(|edge| {
            edge.from.as_ref() == from && outcome.is_none_or(|outcome| edge.outcome.as_deref() == Some(outcome))
        })
    }

    /// [`TrailMap::edges_from`], ranked for a search on `thread`, the edges not offered left out
    /// ([`EdgeSummary::offered`]: into a retired place, or of a removed trail): the
    /// pinned edges first, then the others neither pinned nor banned by a draw from Beta([`Credits::alpha`],
    /// [`Credits::beta`]) seeded by the thread, the place and the outcome, highest first, then the banned ones; ties by
    /// edge.
    pub fn ranked(&self, from: Option<&Place>, outcome: Option<&str>, thread: &ThreadId) -> Vec<RankedEdge> {
        let from_text = from.map_or_default(ToString::to_string);
        let seed: [u8; 32] = Sha256::new()
            .chain_update(thread.as_str())
            .chain_update([0])
            .chain_update(from_text)
            .chain_update([0])
            .chain_update(outcome.unwrap_or("*"))
            .finalize()
            .into();
        rank(
            &seed,
            self.edges_from(from, outcome).into_iter().filter(EdgeSummary::offered).map(|edge| (edge, Fit::Close)),
        )
    }

    /// The places a run for the goal `query` may start at, ranked for a search on `thread`: of `places`, each given
    /// with its description, those of saved trails ([`TrailMap::is_saved`]) that no human retired and whose trail's name, waypoint and description match the
    /// goal ([`Query::matches_trail`]), each as the start edge into it, one no run took yet when none did, ranked as
    /// [`TrailMap::ranked`] ranks edges, by a draw seeded by the thread and the goal's words.
    pub fn starts<'a>(
        &self,
        places: impl IntoIterator<Item = (&'a Place, &'a str)>,
        query: &Query,
        thread: &ThreadId,
    ) -> Vec<RankedEdge> {
        let mut known: BTreeMap<Place, EdgeSummary> =
            self.edges_from(None, None).into_iter().map(|summary| (summary.edge.to.clone(), summary)).collect();
        let candidates: BTreeMap<&Place, BTreeSet<String>> = places
            .into_iter()
            .filter(|(place, _)| !self.retired.contains_key(*place) && self.is_saved(place))
            .map(|(place, description)| {
                let described = format!("{} {description}", place.at.as_deref().unwrap_or_default());
                (place, Query::own_words(&place.trail, &described))
            })
            .collect();
        let fits = query.fits(candidates.values());
        let mut matching = Vec::new();
        for ((place, _), fit) in candidates.into_iter().zip(fits) {
            if fit == Fit::Rated {
                continue;
            }
            let start = MapEdge { from: None, outcome: None, to: place.clone() };
            matching.push((known.remove(place).unwrap_or_else(|| EdgeSummary::new(start)), fit));
        }
        let seed: [u8; 32] = Sha256::new().chain_update(query.seed(thread)).chain_update(b"start").finalize().into();
        rank(&seed, matching)
    }

    fn summaries(&self, wanted: impl Fn(&MapEdge) -> bool) -> Vec<EdgeSummary> {
        let mut edges: BTreeMap<&MapEdge, EdgeSummary> = BTreeMap::new();
        for taken in self.moves.iter().filter(|taken| wanted(&taken.edge)) {
            let credit = self.credit(&taken.conductor, &taken.run);
            edges.entry(&taken.edge).or_insert_with(|| EdgeSummary::new(taken.edge.clone())).took(taken, credit);
        }
        for (edge, mark) in self.marks.iter().filter(|(edge, _)| wanted(edge)) {
            let summary = edges.entry(edge).or_insert_with(|| EdgeSummary::new(edge.clone()));
            summary.pinned = mark.mark == EdgeMark::Pinned;
            summary.banned = mark.mark == EdgeMark::Banned;
        }
        let mut edges: Vec<EdgeSummary> = edges.into_values().collect();
        for summary in &mut edges {
            let edge = &summary.edge;
            summary.retired = self.retired.contains_key(&edge.to);
            summary.removed = !edge.from.iter().chain([&edge.to]).all(|place| self.is_saved(place));
        }
        edges
    }
}

/// `edges`, each with how its place fits a goal, ranked by their draws from `seed`: the pinned ones first, then the
/// others neither pinned nor banned, the closer fit first, by a draw from Beta([`Credits::alpha`], [`Credits::beta`]),
/// highest first, then the banned ones; ties by edge.
fn rank(seed: &[u8; 32], edges: impl IntoIterator<Item = (EdgeSummary, Fit)>) -> Vec<RankedEdge> {
    let mut ranked: Vec<(Fit, RankedEdge)> = edges
        .into_iter()
        .map(|(summary, fit)| {
            let (alpha, beta) = (summary.credits.alpha(), summary.credits.beta());
            let draw = beta_draw(seed, &summary.edge.to_string(), alpha, beta);
            (fit, RankedEdge { summary, draw })
        })
        .collect();
    let tier = |edge: &RankedEdge| match (edge.summary.pinned, edge.summary.banned) {
        (_, true) => 2,
        (true, false) => 0,
        (false, false) => 1,
    };
    ranked.sort_by(|(fit_a, a), (fit_b, b)| {
        tier(a)
            .cmp(&tier(b))
            .then_with(|| fit_b.cmp(fit_a))
            .then_with(|| b.draw.total_cmp(&a.draw))
            .then_with(|| a.summary.edge.cmp(&b.summary.edge))
    });
    ranked.into_iter().map(|(_, edge)| edge).collect()
}

#[cfg(test)]
mod tests;
