//! The findings of a dream on the trail map ([`super`], decision ants-yg6tz C17): paving and pruning, gathered from
//! the map and the places of the colony's saved trails the daemon read ([`ColonyMap`]), never thread text. For the ant
//! dreaming:
//!
//! - paving ([`FindingKind::Pave`]): a freehand place runs entered often with good outcomes, to script with an
//!   `async def`, and a route runs took often with good outcomes, a navigator choosing its moves in half of them or
//!   more, to code as a scripted trail with goto(): each with at least [`PAVE_CREDITED`] runs credited, of which a
//!   weighted [`PAVE_WORKED`] worked, the ant among their conductors or navigators, no edge of a route banned and no
//!   place of it retired;
//! - merging ([`FindingKind::MergePlaces`]): a place of a trail the ant keeps and another place alike, by their
//!   descriptions ([`MERGE_DESCRIPTIONS`]) and their declared outcomes ([`MERGE_OUTCOMES`]);
//! - pruning ([`FindingKind::UnusedPlaces`]): a trail the ant keeps, saved [`UNUSED_DAYS`] or more ago, with places no
//!   run entered since, or with edges at its places last taken [`FADING_DAYS`] or more ago, which fade out of the map
//!   at [`TRAIL_MAP_FADE`].
//!
//! The ant keeps the trails it saved, and, as the colony's navigator ([`ColonyMap::read`]), those humans saved, which
//! no ant may replace: a finding on one of those is for humans ([`OnMap::humans`]), applied by proposing it to them,
//! the verdict's reason saying how, rather than by saving a trail. Each other one is applied by saving a trail with
//! save_trail, named in the verdict's trails; none changes the map: pinning, banning and retiring stay with humans,
//! whom the text names the commands of. An applied one rests as a rejected one does ([`super::Rested`]), as its
//! ground, the runs of the last 90 days, stays; a proposal to humans shows to them while it rests and the map still
//! gathers it ([`map_proposals`]). Each carries what humans see of it ([`OnMap`]): the places it touches and a line
//! saying what it proposes. At most [`MAX_MAP_FINDINGS`] a dream, paving first, then merging, then pruning.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::{
    Credits, EdgeSummary, MapEdge, Place, PlaceSpec, RouteSummary, SavedTrail, Saver, TRAIL_MAP_FADE, TrailMap,
    TrailName, TrailPlace, UserId,
};
use chrono::{DateTime, Utc};

use super::identity_findings::{step, subject};
use super::{FindingKind, Gathered, OnMap};
use crate::memory::{NEAR_DUPLICATE, similarity};

mod published;

pub use published::map_proposals;

/// The credited runs a freehand place or route takes at least before a dream proposes paving it.
pub const PAVE_CREDITED: u32 = 5;
/// The weighted share of a freehand place's or route's credits that worked, at least, before a dream proposes paving
/// it.
pub const PAVE_WORKED: f64 = 0.8;
/// How alike two places' descriptions are, at least, for a dream to propose merging them ([`similarity`]).
pub const MERGE_DESCRIPTIONS: f64 = NEAR_DUPLICATE;
/// How alike two places' declared outcomes are, at least, for a dream to propose merging them: the names they share of
/// all their names; two places declaring none are alike.
pub const MERGE_OUTCOMES: f64 = 0.5;
/// The days since a trail was saved after which its places no run entered are reported.
pub const UNUSED_DAYS: i64 = 30;
/// The days since an edge was last taken after which it is reported as fading.
pub const FADING_DAYS: i64 = 60;
/// The most findings on the map a dream gathers.
pub const MAX_MAP_FINDINGS: usize = 5;
/// The most characters of a place's description a finding quotes.
const MAX_QUOTED: usize = 120;
/// The most places or edges a pruning finding names.
const MAX_NAMED: usize = 5;

/// A place of the colony's saved trails, as a dream reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MapPlace {
    place: Place,
    /// What it is for: its own description, or its trail's for the start of a trail without waypoints.
    description: String,
    /// The outcomes it declares, by name.
    outcomes: Vec<String>,
    /// Whether it is freehand: its navigator works it in its own turns, no script.
    freehand: bool,
    /// Who saved its trail.
    saved_by: Saver,
    /// When its trail was saved.
    saved_at: DateTime<Utc>,
}

impl MapPlace {
    /// The places of the saved trail `trail`: its waypoints, or its start for a trail without waypoints.
    fn of(trail: SavedTrail) -> Vec<Self> {
        let SavedTrail { name, description, places, saved_by, saved_at, .. } = trail;
        let places = if places.is_empty() { vec![TrailPlace { at: None, spec: PlaceSpec::default() }] } else { places };
        places
            .into_iter()
            .map(|place| Self {
                description: match place.at {
                    None if place.spec.description.trim().is_empty() => description.clone(),
                    _ => place.spec.description.clone(),
                },
                outcomes: place.spec.outcomes.keys().cloned().collect(),
                freehand: place.freehand(),
                place: Place { trail: name.clone(), at: place.at },
                saved_by: saved_by.clone(),
                saved_at,
            })
            .collect()
    }
}

/// The trail map and the places of the colony's saved trails as the daemon read them for a dream, with the colony's
/// navigator, or that they could not be read: the open findings on the map then hold as they were.
#[derive(Debug, Clone, PartialEq)]
pub struct ColonyMap(Option<Read>);

#[derive(Debug, Clone, PartialEq)]
struct Read {
    places: Vec<MapPlace>,
    routes: Vec<RouteSummary>,
    edges: Vec<EdgeSummary>,
    retired: BTreeSet<Place>,
    navigator: Option<UserId>,
}

impl ColonyMap {
    /// None read: the map, the saved trails or the colony's settings could not be.
    pub const UNREAD: Self = Self(None);

    /// The map `map` as read, with `trails`, the colony's saved trails, whose scripts it needs not, and `navigator`,
    /// the colony's navigator as its settings name it (`ants colony set --navigator`): the ant that keeps the trails
    /// humans saved, hearing of the merging and pruning findings on them.
    pub fn read(map: &TrailMap, trails: Vec<SavedTrail>, navigator: Option<UserId>) -> Self {
        Self(Some(Read {
            places: trails.into_iter().flat_map(MapPlace::of).collect(),
            routes: map.routes(),
            edges: map.edges(),
            retired: map.retired().map(|retired| retired.place.clone()).collect(),
            navigator,
        }))
    }

    /// Whether it was read.
    pub(super) fn is_read(&self) -> bool {
        self.0.is_some()
    }
}

/// The findings on `map` for `ant`, dreaming at `now`: paving, then merging, then pruning, each it may act on; none
/// when the map was not read. A dream takes at most [`MAX_MAP_FINDINGS`] of them.
pub(super) fn gather(map: &ColonyMap, ant: &UserId, now: DateTime<Utc>) -> Vec<Gathered> {
    let Some(read) = &map.0 else { return Vec::new() };
    let mut found = read.freehand(ant);
    found.extend(read.routes(ant));
    found.extend(read.merging(ant));
    found.extend(read.unused(ant, now));
    found
}

/// Whether runs `credited`, credited `credits`, are enough and good enough to pave.
fn good(credited: u32, credits: &Credits) -> bool {
    credited >= PAVE_CREDITED && credits.rate().is_some_and(|rate| rate >= PAVE_WORKED)
}

fn saved_by(place: &MapPlace, ant: &UserId) -> bool {
    matches!(&place.saved_by, Saver::Ant { user } if user == ant)
}

/// How an ant keeps the trail of a place.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Keeper {
    /// It saved the trail: it replaces it with save_trail.
    Saver,
    /// A human saved the trail, and the ant is the colony's navigator: it proposes changes to humans.
    Navigator,
}

/// `text` on one line, cut to `max` characters.
fn cut(text: &str, max: usize) -> String {
    let words = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match words.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &words[..end]),
        None => words,
    }
}

/// `text` on one line, cut to [`MAX_QUOTED`] characters.
fn quoted(text: &str) -> String {
    cut(text, MAX_QUOTED)
}

/// What humans see of a finding touching `places`, proposing `summary`, for humans or not.
fn on_map(places: Vec<Place>, summary: String, humans: bool) -> Option<OnMap> {
    let mut places = places;
    let mut seen = BTreeSet::new();
    places.retain(|place| seen.insert(place.clone()));
    places.truncate(ants_proto::MAX_PROPOSAL_PLACES);
    Some(OnMap { places, summary: cut(&summary, ants_proto::MAX_PROPOSAL_TEXT - 1), humans })
}

/// How alike the outcome names `a` and `b` are: the names they share of all their names, 1 when both are empty.
fn outcomes_alike(a: &[String], b: &[String]) -> f64 {
    let (a, b): (BTreeSet<_>, BTreeSet<_>) = (a.iter().collect(), b.iter().collect());
    let all = a.union(&b).count();
    if all == 0 { 1.0 } else { a.intersection(&b).count() as f64 / all as f64 }
}

/// `named` joined by commas, the first [`MAX_NAMED`] of them and how many more.
fn listed(named: &[String]) -> String {
    let mut shown: Vec<_> = named.iter().take(MAX_NAMED).cloned().collect();
    if named.len() > MAX_NAMED {
        shown.push(format!("{} more", named.len() - MAX_NAMED));
    }
    shown.join(", ")
}

/// How the colony's navigator applies a finding on a trail a human saved, as its text tells.
const FOR_HUMANS: &str = "No ant replaces a trail a human saved: as the colony's navigator, judge it for humans. Apply \
                          it by proposing it to them, the verdict's reason saying in a line what to change, naming no \
                          trail: humans see the proposal in `ants trail map` while it rests and the map still shows its \
                          ground, and carry it out themselves (ants trail save FILE replacing the trail, ants trail rm \
                          NAME, ants trail place retire PLACE, ants trail map pin EDGE).";

impl Read {
    /// The routes entering `place`.
    fn entering<'a>(&'a self, place: &'a Place) -> impl Iterator<Item = &'a RouteSummary> {
        self.routes.iter().filter(move |route| route.enters(place))
    }

    /// The runs that entered `place`: a run enters a place once.
    fn entered(&self, place: &Place) -> u32 {
        self.entering(place).map(|route| route.runs).sum()
    }

    fn banned(&self, edge: &MapEdge) -> bool {
        self.edges.iter().any(|summary| summary.edge == *edge && summary.banned)
    }

    /// How `ant` keeps the trail of `place`, if it does.
    fn keeper(&self, place: &MapPlace, ant: &UserId) -> Option<Keeper> {
        match &place.saved_by {
            Saver::Ant { user } if user == ant => Some(Keeper::Saver),
            Saver::Human { .. } if self.navigator.as_ref() == Some(ant) => Some(Keeper::Navigator),
            _ => None,
        }
    }

    /// Paving the freehand places runs entered often with good outcomes, the ant among their conductors or navigators.
    fn freehand(&self, ant: &UserId) -> Vec<Gathered> {
        let mut found = Vec::new();
        for place in self.places.iter().filter(|place| place.freehand && !self.retired.contains(&place.place)) {
            let into: Vec<_> = self.entering(&place.place).collect();
            if !into.iter().any(|route| route.ants.contains(ant)) {
                continue;
            }
            let (mut runs, mut credited, mut credits) = (0, 0, Credits::default());
            for route in into {
                runs += route.runs;
                credited += route.credited;
                credits.worked += route.credits.worked;
                credits.partly += route.credits.partly;
                credits.failed += route.credits.failed;
            }
            if !good(credited, &credits) {
                continue;
            }
            let (name, trail) = (&place.place, &place.place.trail);
            let save = if saved_by(place, ant) {
                format!("save {trail} anew with save_trail and replace")
            } else {
                format!(
                    "save a trail of it under a name of the ant's own with save_trail, as {} saved {trail}",
                    place.saved_by
                )
            };
            let text = format!(
                "Freehand place {name} was entered by {runs} runs, {credited} of them credited ({credits} by weight), \
                 some of them the ant's: script it with an async def doing what its navigators did (the ants-trails \
                 skill), try it with run_trail, {save} naming this finding in finding, and name the trail saved in \
                 the verdict's trails; reject this finding if the place needs a navigator's judgement."
            );
            let summary =
                format!("script freehand place {name}: {runs} runs entered it, {credited} credited ({credits})");
            let mut gathered = subject(FindingKind::Pave, &name.to_string(), step(credited, PAVE_CREDITED), text);
            gathered.map = on_map(vec![name.clone()], summary, false);
            found.push(gathered);
        }
        found
    }

    /// Paving the routes taken often with good outcomes, a navigator choosing their moves in half their runs or more,
    /// the ant among their conductors or navigators.
    fn routes(&self, ant: &UserId) -> Vec<Gathered> {
        let mut found = Vec::new();
        for route in &self.routes {
            let open = route.edges.iter().all(|edge| !self.banned(edge) && !self.retired.contains(&edge.to));
            if route.edges.len() < 2
                || !route.ants.contains(ant)
                || route.steered * 2 < route.runs
                || !good(route.credited, &route.credits)
                || !open
            {
                continue;
            }
            let (runs, credited, credits, steered) = (route.runs, route.credited, &route.credits, route.steered);
            let text = format!(
                "Route {route} was taken by {runs} runs, {credited} of them credited ({credits} by weight), a \
                 navigator choosing its moves in {steered}, some of them the ant's: code it as a scripted trail going \
                 on by goto() where navigators chose (the ants-trails skill), try it with run_trail, save it with \
                 save_trail naming this finding in finding, and name it in the verdict's trails; reject this finding \
                 naming the trail if a saved one already codes the route."
            );
            let summary = format!(
                "code route {route} as a scripted trail: {runs} runs took it, {credited} credited ({credits}), a \
                 navigator choosing its moves in {steered}"
            );
            let places = route.edges.iter().flat_map(|edge| edge.from.iter().chain([&edge.to])).cloned().collect();
            let mut gathered = subject(FindingKind::Pave, &route.to_string(), step(credited, PAVE_CREDITED), text);
            gathered.map = on_map(places, summary, false);
            found.push(gathered);
        }
        found
    }

    /// Merging a place of a trail the ant keeps with another place alike, once a pair: of the trails it saved first.
    fn merging(&self, ant: &UserId) -> Vec<Gathered> {
        let live = |place: &&MapPlace| !self.retired.contains(&place.place) && !place.description.trim().is_empty();
        let mut kept: Vec<_> =
            self.places.iter().filter(live).filter_map(|place| Some((self.keeper(place, ant)?, place))).collect();
        kept.sort_by_key(|(keeper, _)| *keeper);
        let mut seen = BTreeSet::new();
        let mut found = Vec::new();
        for (keeper, mine) in kept {
            for other in self.places.iter().filter(live).filter(|other| other.place != mine.place) {
                let pair =
                    if mine.place < other.place { (&mine.place, &other.place) } else { (&other.place, &mine.place) };
                if seen.contains(&pair)
                    || similarity(&mine.description, &other.description) < MERGE_DESCRIPTIONS
                    || outcomes_alike(&mine.outcomes, &other.outcomes) < MERGE_OUTCOMES
                {
                    continue;
                }
                seen.insert(pair);
                let shown = |place: &MapPlace| {
                    let outcomes = if place.outcomes.is_empty() {
                        "no outcomes".to_owned()
                    } else {
                        format!("outcomes {}", place.outcomes.join(", "))
                    };
                    format!(
                        "{} (\"{}\", {outcomes}, entered by {} runs, saved by {})",
                        place.place,
                        quoted(&place.description),
                        self.entered(&place.place),
                        place.saved_by
                    )
                };
                let alike = format!(
                    "Places {} and {} look alike by their descriptions and outcomes",
                    shown(mine),
                    shown(other)
                );
                let text = match keeper {
                    Keeper::Saver => format!(
                        "{alike}: merge them, saving {} anew with save_trail and replace so that its place goes on to \
                         the other by goto() or the two become one, naming this finding in finding, and name the \
                         trail saved in the verdict's trails; reject this finding to keep both.",
                        mine.place.trail
                    ),
                    Keeper::Navigator => format!(
                        "{alike}, and {} saved {}. {FOR_HUMANS} Reject this finding to keep both.",
                        mine.saved_by, mine.place.trail
                    ),
                };
                let about = format!("{},{}", pair.0, pair.1);
                let summary = format!("merge places {} and {}, alike by description and outcomes", pair.0, pair.1);
                found.push(Gathered {
                    count: None,
                    map: on_map(vec![pair.0.clone(), pair.1.clone()], summary, keeper == Keeper::Navigator),
                    ..subject(FindingKind::MergePlaces, &about, 0, text)
                });
            }
        }
        found
    }

    /// Pruning the trails the ant keeps: places no run entered [`UNUSED_DAYS`] after the trail was saved, and edges at
    /// their places last taken [`FADING_DAYS`] or more ago.
    fn unused(&self, ant: &UserId, now: DateTime<Utc>) -> Vec<Gathered> {
        let mut trails: BTreeMap<&TrailName, (Keeper, Vec<&MapPlace>)> = BTreeMap::new();
        for place in &self.places {
            if let Some(keeper) = self.keeper(place, ant) {
                trails.entry(&place.place.trail).or_insert((keeper, Vec::new())).1.push(place);
            }
        }
        let kept = TRAIL_MAP_FADE.as_secs() / (24 * 60 * 60);
        let mut found = Vec::new();
        for (trail, (keeper, places)) in trails {
            let days = places.iter().map(|place| (now - place.saved_at).num_days()).min().unwrap_or_default();
            let live: Vec<_> = places.iter().filter(|place| !self.retired.contains(&place.place)).collect();
            let unused: Vec<String> = live
                .iter()
                .filter(|place| days >= UNUSED_DAYS && self.entering(&place.place).next().is_none())
                .map(|place| place.place.to_string())
                .collect();
            let at_trail =
                |edge: &MapEdge| edge.to.trail == *trail || edge.from.as_ref().is_some_and(|from| from.trail == *trail);
            let fading: Vec<String> = self
                .edges
                .iter()
                .filter(|summary| at_trail(&summary.edge) && !summary.pinned && !summary.retired)
                .filter_map(|summary| {
                    let idle = (now - summary.last_used?).num_days();
                    (idle >= FADING_DAYS).then(|| format!("{} ({idle} days)", summary.edge))
                })
                .collect();
            if unused.is_empty() && fading.is_empty() {
                continue;
            }
            let mut told = Vec::new();
            if !unused.is_empty() {
                let window = days.min(i64::try_from(kept).unwrap_or(i64::MAX));
                let entered = if unused.len() == live.len() { "any of its places".to_owned() } else { listed(&unused) };
                told.push(format!("no run entered {entered} within {window} days"));
            }
            if !fading.is_empty() {
                told.push(format!(
                    "these edges at its places were last taken long ago and fade out of the map at {kept} days: {}",
                    listed(&fading)
                ));
            }
            let told = told.join("; ");
            let text = match keeper {
                Keeper::Saver => format!(
                    "Trail {trail}, saved by the ant {days} days ago: {told}. Rewrite it without what no route uses \
                     with save_trail and replace, naming this finding in finding, and name it in the verdict's trails; \
                     a trail no run needs any more is removed with remove_trail, and this finding with it. Only a \
                     human retires a place (ants trail place retire PLACE) or pins an edge to keep it (ants trail map \
                     pin EDGE). Reject this finding to keep the trail as it is."
                ),
                Keeper::Navigator => format!(
                    "Trail {trail}, saved by {} {days} days ago: {told}. {FOR_HUMANS} Reject this finding to keep the \
                     trail as it is.",
                    places[0].saved_by
                ),
            };
            let count = u32::try_from(unused.len() + fading.len()).unwrap_or(u32::MAX);
            let summary = format!("prune trail {trail}: {told}");
            let touched = places.iter().map(|place| place.place.clone()).collect();
            let mut gathered = subject(FindingKind::UnusedPlaces, trail.as_str(), step(count, 1), text);
            gathered.map = on_map(touched, summary, keeper == Keeper::Navigator);
            found.push(gathered);
        }
        found
    }
}
