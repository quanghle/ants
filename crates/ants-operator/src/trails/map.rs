//! The trail map ([`TRAIL_MAP_BUCKET`]) as `ants trail map` and `/trail map` in `ants chat` show it, listed as every
//! client lists it ([`ants_client::trails::map`]): its edges, leaving a place or anywhere, with their records, marks,
//! latest reasons and the tips left at the fork, and the paving and pruning proposals of the ants' dreams touching the
//! places shown, which only the ant that dreamed answers. And a human's hand on it, under keys no ant writes: `ants trail
//! credit` credits a run, which outweighs the conductor's own rating of the run and its task's outcome on every move
//! the run took; `ants trail map pin|ban|unpin` marks an edge; `ants trail place retire|restore` takes a place off the
//! map's searches and puts it back.

use std::fmt::Write as _;

use ants_client::trails::map::proposals::{self, Proposed};
use ants_client::trails::map::{self as listing, Leaving, Listed};
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::{
    CreditSource, EdgeMark, JsDomain, MAX_CREDIT_WHY, MapCredit, MapEdge, MapMark, MapRecord, Place, PlaceRetired,
    RatingOutcome, SavedTrail, TRAIL_MAP_BUCKET, TrailMap, TrailName, TrailRun, UserId, fork_tip_key, is_outcome_name,
    leg_place, subject, trail_map_mark_key, trail_map_retired_key, trail_places,
};
use anyhow::{Context as _, Result, anyhow, bail};
use async_nats::jetstream;
use chrono::{DateTime, Utc};

use crate::buckets::latest_in;
use crate::text::{ago, columns, one_line};

/// Most of the tips left at a fork `ants trail map PLACE` shows.
const FORK_TIPS: usize = 5;
/// Most characters of a tip's text, a reason or a description `ants trail map` shows.
const EXCERPT: usize = 100;
/// Most characters of a proposal's summary or reason `ants trail map` shows.
const PROPOSAL_EXCERPT: usize = 300;
/// How often `ants trail credit` reads the human's credit of a run again while other credits of it are stored.
const CREDIT_TRIES: usize = 8;

/// `ants trail map`: which edges it lists.
#[derive(clap::Args, Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MapArgs {
    /// Only the edges leaving this place, `trail@waypoint` or `trail`, or `start` for the start of runs, with their
    /// latest reasons, the places they enter and the tips left at that fork.
    #[arg(value_name = "PLACE")]
    pub(crate) place: Option<Leaving>,
    /// Only the edges taken after the place left ended with this outcome.
    #[arg(long, value_name = "OUTCOME", value_parser = outcome)]
    pub(crate) outcome: Option<String>,
}

/// An edge as `ants trail map pin|ban|unpin` names it: by its id, or by the places it leaves and enters and the
/// outcome between.
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub(crate) struct EdgeName {
    /// The edge's id, as `ants trail map` lists it; or, with TO, the place it leaves: `trail@waypoint`, `trail`, or
    /// `start` for the start of runs.
    #[arg(value_name = "EDGE")]
    pub(crate) edge: String,
    /// The place the edge enters, after the place it leaves.
    #[arg(value_name = "TO")]
    pub(crate) to: Option<Place>,
    /// With TO, the outcome the place left ended with; none for an edge of moves naming none.
    #[arg(long, value_name = "OUTCOME", requires = "to", value_parser = outcome)]
    pub(crate) outcome: Option<String>,
}

/// `ants trail map pin|ban|unpin`.
#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum MapCommand {
    /// Pin an edge of the trail map: searches (find_trails with from) and navigators rank it first, whatever its
    /// credits; pinning it again replaces the mark, a ban too. An edge no run took yet may be pinned by FROM TO,
    /// places of the colony's saved trails. Needs a human's credentials.
    Pin {
        #[command(flatten)]
        edge: EdgeName,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// Ban an edge of the trail map: searches and navigators rank it last, whatever its credits; banning it again
    /// replaces the mark, a pin too. Needs a human's credentials.
    Ban {
        #[command(flatten)]
        edge: EdgeName,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// Lift the pin or the ban of an edge of the trail map: it ranks by its credits again. Needs a human's credentials.
    Unpin {
        #[command(flatten)]
        edge: EdgeName,
    },
}

/// `ants trail place retire|restore`.
#[derive(clap::Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum PlaceCommand {
    /// Retire a place of the trail map: searches and navigators offer it no more, neither the edges into it nor as a
    /// start, while `ants trail map` still lists them, marked; runs whose scripts go there still do. Retiring it again
    /// replaces the reason. Needs a human's credentials.
    Retire {
        /// The place, `trail@waypoint` or `trail`, of a trail the colony saved.
        place: Place,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// Restore a place retired: searches and navigators offer it again. Needs a human's credentials.
    Restore {
        /// The place, `trail@waypoint` or `trail`.
        place: Place,
    },
}

/// An outcome's name, as `--outcome` takes it.
fn outcome(name: &str) -> Result<String, String> {
    if is_outcome_name(name) {
        Ok(name.to_owned())
    } else {
        Err(format!("{name:?} is no outcome's name: letters, digits, '-' and '_'"))
    }
}

/// The map as the bucket holds it at `now`.
pub(crate) async fn read(js: &jetstream::Context, now: DateTime<Utc>) -> Result<TrailMap> {
    let entries = latest_in(js, TRAIL_MAP_BUCKET, &subject::kv(TRAIL_MAP_BUCKET, ">"))
        .await
        .context("reading ants_trail_map (`ants init` creates it)")?;
    Ok(listing::read(now, entries))
}

/// How many edges of the map at `now` leave or enter a place of the trail `trail`, as `ants trail rm` tells of a trail
/// removed: none when the map cannot be read.
pub(crate) async fn trail_edges(js: &jetstream::Context, trail: &TrailName, now: DateTime<Utc>) -> usize {
    match read(js, now).await {
        Ok(map) => map
            .edges()
            .iter()
            .filter(|summary| summary.edge.from.iter().chain([&summary.edge.to]).any(|place| place.trail == *trail))
            .count(),
        Err(e) => {
            tracing::debug!("not counting the edges of trail {trail} on the trail map: {e:#}");
            0
        }
    }
}

/// What `ants trail rm` tells of the `edges` the trail map holds of the trail removed, which the conductors' records
/// keep until they fade: nothing for none.
pub(crate) fn removed_edges(edges: usize) -> String {
    let edges = match edges {
        0 => return String::new(),
        1 => "its 1 edge".to_owned(),
        n => format!("its {n} edges"),
    };
    format!(
        "; searches and navigators no longer offer {edges} on the trail map, which fade within 90 days and count again \
         once a trail of that name is saved"
    )
}

/// The places of the colony's saved trails `colony`, each described.
fn places(colony: &[SavedTrail]) -> Vec<(Place, String)> {
    colony.iter().flat_map(|trail| trail_places(&trail.name, &trail.description, &trail.places)).collect()
}

/// Check `place`, and `outcome` an outcome it ended with, against the colony's saved trails `colony`: a place of a
/// trail the colony no longer saves passes when `known` is false, as runs left edges from there.
fn check(place: &Place, outcome: Option<&str>, colony: &[SavedTrail], known: bool) -> Result<()> {
    match colony.iter().find(|trail| trail.name == place.trail) {
        Some(trail) => {
            listing::check(place, outcome, &trail.name, &trail.description, &trail.places).map_err(|e| anyhow!(e))
        }
        None if known => bail!("{place} is no place of a trail the colony saved: `ants trail list` lists them"),
        None => Ok(()),
    }
}

/// What `ants trail map` shows.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Shown {
    pub(crate) args: MapArgs,
    pub(crate) edges: Vec<Listed>,
    pub(crate) retired: Vec<PlaceRetired>,
    /// The places of the colony's saved trails, each described.
    pub(crate) places: Vec<(Place, String)>,
    /// The live tips left at the fork of the place given, best first: id, writer, votes and text.
    pub(crate) tips: Vec<[String; 4]>,
    /// The proposals of the ants' dreams touching the places shown: every one when the whole map is.
    pub(crate) proposals: Vec<Proposed>,
}

/// What `ants trail map` shows of `args` at `now`.
pub(crate) async fn show(js: &jetstream::Context, args: &MapArgs, now: DateTime<Utc>) -> Result<Shown> {
    let colony = super::saved::colony(js).await?;
    if let Some(Leaving::Place(place)) = &args.place {
        check(place, args.outcome.as_deref(), &colony, false)?;
    }
    let mut map = read(js, now).await?;
    map.saved(colony.iter().map(|trail| trail.name.clone()));
    let edges = listing::listed(&map, args.place.as_ref(), args.outcome.as_deref());
    let mut tips = Vec::new();
    if let Some(Leaving::Place(place)) = &args.place
        && colony.iter().any(|trail| trail.name == place.trail)
    {
        let (board, script) = super::tips::read(js, &place.trail).await?;
        for ranked in board.under(&fork_tip_key(place), now, script.as_deref()).iter().take(FORK_TIPS) {
            let tip = ranked.tip;
            let text = one_line(&tip.text, EXCERPT);
            tips.push([tip.id.to_string(), tip.writer.to_string(), super::tips::votes(ranked), text]);
        }
    }
    let shown_places: Option<Vec<Place>> = (args.place.is_some() || args.outcome.is_some()).then(|| {
        let given = args.place.as_ref().and_then(Leaving::place).cloned();
        let edges = edges.iter().flat_map(|listed| listed.summary.edge.from.iter().chain([&listed.summary.edge.to]));
        given.into_iter().chain(edges.cloned()).collect()
    });
    let proposals = proposals::listed(&map, shown_places.as_deref());
    Ok(Shown {
        args: args.clone(),
        edges,
        retired: map.retired().cloned().collect(),
        places: places(&colony),
        tips,
        proposals,
    })
}

impl Shown {
    /// Where the edges shown leave from and after which outcome: `leaving triage@classify after outcome bug`.
    fn scope(&self) -> String {
        let mut scope = self.args.place.as_ref().map_or_default(|from| format!(" leaving {from}"));
        if let Some(outcome) = &self.args.outcome {
            let _ = write!(scope, " after outcome {outcome}");
        }
        scope
    }

    /// The line `/trail map` tells it in: how many edges, marked or of removed trails, how many places retired, and the
    /// proposals of the ants' dreams.
    pub(crate) fn summary(&self) -> String {
        let count = |n: usize, one: &str, many: &str| if n == 1 { format!("1 {one}") } else { format!("{n} {many}") };
        let proposed = if self.proposals.is_empty() {
            String::new()
        } else {
            format!("; {}", count(self.proposals.len(), "proposal", "proposals"))
        };
        if self.edges.is_empty() {
            return format!("no edges on the trail map{}{proposed}", self.scope());
        }
        let mut line = format!("{}{}", count(self.edges.len(), "edge", "edges"), self.scope());
        let pinned = self.edges.iter().filter(|e| e.summary.pinned).count();
        let banned = self.edges.iter().filter(|e| e.summary.banned).count();
        let removed = self.edges.iter().filter(|e| e.summary.removed).count();
        for (n, what) in [(pinned, "pinned"), (banned, "banned"), (removed, "of removed trails")] {
            if n > 0 {
                let _ = write!(line, ", {n} {what}");
            }
        }
        if !self.retired.is_empty() {
            let _ = write!(line, "; {} retired", count(self.retired.len(), "place", "places"));
        }
        line.push_str(&proposed);
        line
    }
}

/// What `ants trail map` prints of `shown` at `now`: how many edges, a row per edge, and given a place, the latest
/// reasons, the places entered and the tips left at the fork; then the places retired, and the proposals of the ants'
/// dreams touching the places shown.
pub(crate) fn render(shown: &Shown, now: DateTime<Utc>) -> String {
    let mut out = shown.summary();
    if !shown.edges.is_empty() {
        let header = ["EDGE", "ID", "RUNS", "CREDITED", "W/P/F", "WORKED", "LAST", "MARKS"].map(str::to_owned);
        let rows: Vec<[String; 8]> = std::iter::once(header)
            .chain(shown.edges.iter().map(|listed| {
                let summary = &listed.summary;
                let credits = &summary.credits;
                [
                    summary.edge.to_string(),
                    listed.id.clone(),
                    summary.runs.to_string(),
                    summary.credited.to_string(),
                    format!("{}/{}/{}", credits.worked, credits.partly, credits.failed),
                    listed.rate.map_or_else(|| "-".to_owned(), |rate| format!("{:.0}%", rate * 100.0)),
                    summary.last_used.map_or_else(|| "-".to_owned(), |at| ago(at, now)),
                    listing::marks(summary).join(", "),
                ]
            }))
            .collect();
        out.push('\n');
        out.push_str(&columns(&rows));
    }
    if shown.args.place.is_some() {
        let reasons: Vec<String> = shown
            .edges
            .iter()
            .flat_map(|listed| listed.summary.reasons.iter().map(move |reason| (&listed.summary.edge, reason)))
            .map(|(edge, reason)| {
                let why = one_line(&reason.reason, EXCERPT);
                format!("  {edge}: {} {}: {why}", listing::reason(reason), ago(reason.at, now))
            })
            .collect();
        if !reasons.is_empty() {
            out.push_str("\n\nlatest reasons:\n");
            out.push_str(&reasons.join("\n"));
        }
        let mut entered: Vec<&Place> = shown.edges.iter().map(|listed| &listed.summary.edge.to).collect();
        entered.dedup();
        if !entered.is_empty() {
            out.push_str("\n\nplaces entered:");
            for place in entered {
                let described = shown.places.iter().find(|(known, _)| known == place);
                let described = described.map_or_else(|| "no longer saved".to_owned(), |(_, d)| one_line(d, EXCERPT));
                let _ = write!(out, "\n  {place}: {described}");
            }
        }
    }
    if let Some(Leaving::Place(place)) = &shown.args.place
        && !shown.tips.is_empty()
    {
        let key = fork_tip_key(place);
        let _ = write!(out, "\n\ntips left at this fork, which `ants trail tips {} --key {key}` lists:\n", place.trail);
        out.push_str(&columns(&shown.tips).lines().map(|line| format!("  {line}")).collect::<Vec<_>>().join("\n"));
    }
    if !shown.retired.is_empty() {
        out.push_str("\n\nretired places, which searches and navigators no longer offer:");
        for retired in &shown.retired {
            let why = retired.why.as_deref().map_or_default(|why| format!(": {}", one_line(why, EXCERPT)));
            let _ = write!(out, "\n  {}, by {} {}{why}", retired.place, retired.by, ago(retired.at, now));
        }
    }
    if !shown.proposals.is_empty() {
        out.push_str("\n\npaving and pruning proposals of the ants' dreams:");
        for proposed in &shown.proposals {
            let proposal = &proposed.proposal;
            let _ = write!(out, "\n  {}: {}", proposal.kind, one_line(&proposal.summary, PROPOSAL_EXCERPT));
            let why = proposal.reason.as_deref().map_or_default(|why| format!(": {}", one_line(why, PROPOSAL_EXCERPT)));
            let (standing, since) = (proposals::standing(proposed), ago(proposal.since, now));
            let _ = write!(out, "\n    {standing} {since}, finding {}{why}", proposal.finding);
            let saved = |place: &Place| shown.places.iter().any(|(known, _)| known.trail == place.trail);
            let removed: Vec<String> =
                proposal.places.iter().filter(|place| !saved(place)).map(ToString::to_string).collect();
            if !removed.is_empty() {
                let _ = write!(out, "\n    of removed trails: {}", removed.join(", "));
            }
        }
        out.push_str(
            "\nonly the ant answers its finding (sense_dream); a human carries out a proposal with `ants trail save \
             FILE`, `ants trail rm NAME`, `ants trail place retire PLACE` or `ants trail map pin EDGE`",
        );
    }
    out.push('\n');
    out
}

/// A human's mark as `ants trail map pin|ban|unpin` stored or lifted it: the edge, its mark now (none once lifted),
/// and the mark it replaced or lifted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Marked {
    pub(crate) edge: MapEdge,
    pub(crate) mark: Option<MapMark>,
    pub(crate) earlier: Option<MapMark>,
}

/// The record stored under `key`, if one reads.
async fn stored(js: &jetstream::Context, key: &str) -> Result<Option<MapRecord>> {
    let filter = subject::kv(TRAIL_MAP_BUCKET, key);
    let found = latest_in(js, TRAIL_MAP_BUCKET, &filter).await.with_context(|| format!("reading {key}"))?;
    Ok(found.into_iter().find_map(|(_, value)| MapRecord::read(key, &value)))
}

/// The reason `why` given, trimmed, refused past [`MAX_CREDIT_WHY`] characters.
fn reason(why: Option<&str>) -> Result<Option<String>> {
    let Some(why) = why.map(str::trim).filter(|why| !why.is_empty()) else { return Ok(None) };
    if why.chars().count() > MAX_CREDIT_WHY {
        bail!("--why has {} characters; a reason has at most {MAX_CREDIT_WHY}", why.chars().count());
    }
    Ok(Some(one_line(why, MAX_CREDIT_WHY)))
}

/// The edge `name` names: by its id, one of the map's; or by its places, of the colony's saved trails.
async fn edge(js: &jetstream::Context, name: &EdgeName, now: DateTime<Utc>) -> Result<MapEdge> {
    let Some(to) = &name.to else {
        if !listing::is_edge_id(&name.edge) {
            bail!("{:?} is no edge's id: name an edge by the id `ants trail map` lists, or as FROM TO", name.edge);
        }
        let map = read(js, now).await?;
        return listing::by_id(&map, &name.edge).ok_or_else(|| {
            anyhow!("no edge of the trail map has id {}: `ants trail map` lists the edges with their ids", name.edge)
        });
    };
    let from: Leaving = name.edge.parse().map_err(|e: String| anyhow!(e))?;
    let colony = super::saved::colony(js).await?;
    if let Some(from) = from.place() {
        check(from, name.outcome.as_deref(), &colony, true)?;
    }
    check(to, None, &colony, true)?;
    Ok(MapEdge { from: from.place().cloned(), outcome: name.outcome.clone(), to: to.clone() })
}

/// Mark the edge `name` names `mark` for the human `by` at `now`, because of `why`; or with no `mark`, lift its mark,
/// refused when it has none.
pub(crate) async fn mark(
    js: &jetstream::Context,
    name: &EdgeName,
    mark: Option<EdgeMark>,
    why: Option<&str>,
    by: &UserId,
    now: DateTime<Utc>,
) -> Result<Marked> {
    let why = reason(why)?;
    let edge = edge(js, name, now).await?;
    let key = trail_map_mark_key(&edge);
    let earlier = match stored(js, &key).await? {
        Some(MapRecord::Mark(earlier)) => Some(earlier),
        _ => None,
    };
    let kv = js.get_key_value(TRAIL_MAP_BUCKET).await.context("opening ants_trail_map (`ants init` creates it)")?;
    let Some(mark) = mark else {
        if earlier.is_none() {
            bail!("edge {edge} is neither pinned nor banned");
        }
        kv.delete(&key).await.with_context(|| format!("unpinning edge {edge}"))?;
        return Ok(Marked { edge, mark: None, earlier });
    };
    let mark = MapMark { edge: edge.clone(), mark, by: by.clone(), why, at: now };
    kv.put(&key, serde_json::to_vec(&mark)?.into()).await.with_context(|| format!("marking edge {edge}"))?;
    Ok(Marked { edge, mark: Some(mark), earlier })
}

/// The words of a mark: `pin`, `ban`.
fn noun(mark: EdgeMark) -> &'static str {
    match mark {
        EdgeMark::Pinned => "pin",
        EdgeMark::Banned => "ban",
    }
}

/// What `ants trail map pin|ban|unpin` prints of `marked` at `now`.
pub(crate) fn marked(marked: &Marked, now: DateTime<Utc>) -> String {
    let (edge, id) = (&marked.edge, marked.edge.id());
    let earlier = |earlier: &MapMark| format!("{} by {} {}", noun(earlier.mark), earlier.by, ago(earlier.at, now));
    match (&marked.mark, &marked.earlier) {
        (None, Some(lifted)) => {
            format!(
                "lifted the {} of edge {edge} ({id}), put by {} {}: it ranks by its credits again",
                noun(lifted.mark),
                lifted.by,
                ago(lifted.at, now)
            )
        }
        (None, None) => format!("edge {edge} ({id}) is neither pinned nor banned"),
        (Some(mark), replaced) => {
            let (done, rank) = match mark.mark {
                EdgeMark::Pinned => ("pinned", "first"),
                EdgeMark::Banned => ("banned", "last"),
            };
            let mut line = format!("{done} edge {edge} ({id}): searches and navigators rank it {rank}");
            if let Some(replaced) = replaced {
                let _ = write!(line, ", replacing a {}", earlier(replaced));
            }
            line
        }
    }
}

/// Retire `place` for the human `by` at `now`, because of `why`: refused for a place of no trail the colony saved.
/// The retirement it replaced, if any.
pub(crate) async fn retire(
    js: &jetstream::Context,
    place: &Place,
    why: Option<&str>,
    by: &UserId,
    now: DateTime<Utc>,
) -> Result<Option<PlaceRetired>> {
    let why = reason(why)?;
    check(place, None, &super::saved::colony(js).await?, true)?;
    let key = trail_map_retired_key(place);
    let earlier = match stored(js, &key).await? {
        Some(MapRecord::Retired(earlier)) => Some(earlier),
        _ => None,
    };
    let retired = PlaceRetired { place: place.clone(), by: by.clone(), why, at: now };
    let kv = js.get_key_value(TRAIL_MAP_BUCKET).await.context("opening ants_trail_map (`ants init` creates it)")?;
    kv.put(&key, serde_json::to_vec(&retired)?.into()).await.with_context(|| format!("retiring place {place}"))?;
    Ok(earlier)
}

/// Restore `place`, retired: the retirement lifted, refused when it is not retired.
pub(crate) async fn restore(js: &jetstream::Context, place: &Place) -> Result<PlaceRetired> {
    let key = trail_map_retired_key(place);
    let Some(MapRecord::Retired(retired)) = stored(js, &key).await? else { bail!("place {place} is not retired") };
    let kv = js.get_key_value(TRAIL_MAP_BUCKET).await.context("opening ants_trail_map (`ants init` creates it)")?;
    kv.delete(&key).await.with_context(|| format!("restoring place {place}"))?;
    Ok(retired)
}

/// What `ants trail place retire` prints of retiring `place`, replacing `earlier`, at `now`.
pub(crate) fn retired(place: &Place, earlier: Option<&PlaceRetired>, now: DateTime<Utc>) -> String {
    let mut line = format!("retired place {place}: searches and navigators no longer offer it");
    if let Some(earlier) = earlier {
        let _ = write!(line, ", retired already by {} {}", earlier.by, ago(earlier.at, now));
    }
    line
}

/// What `ants trail place restore` prints of lifting `retired` at `now`.
pub(crate) fn restored(retired: &PlaceRetired, now: DateTime<Utc>) -> String {
    format!(
        "restored place {}, retired by {} {}: searches and navigators offer it again",
        retired.place,
        retired.by,
        ago(retired.at, now)
    )
}

/// A human's credit as `ants trail credit` stored it, with the human's credit of the run it replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Credited {
    pub(crate) credit: MapCredit,
    pub(crate) replaced: Option<MapCredit>,
}

/// Credit `run` as `outcome` for the human `by` at `now`, because of `why`: refused for a run that took no trail the
/// colony saved, whose moves the map has none of. A compare-and-set on the human's credit of the run: when another
/// human's credit is stored meanwhile, it is read again, so the credit replaced is the one told. `js_domain` is the
/// domain `js` was made for.
pub(crate) async fn credit(
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    run: &TrailRun,
    outcome: RatingOutcome,
    why: Option<&str>,
    by: &UserId,
    now: DateTime<Utc>,
) -> Result<Credited> {
    if !run.route.iter().any(|leg| leg_place(leg).is_some()) {
        bail!("run {} took no trail the colony saved: the trail map has none of its moves to credit", run.run);
    }
    let why = why.map(str::trim).filter(|why| !why.is_empty());
    if let Some(why) = why
        && why.chars().count() > MAX_CREDIT_WHY
    {
        bail!("--why has {} characters; a credit's reason has at most {MAX_CREDIT_WHY}", why.chars().count());
    }
    let credit = MapCredit {
        conductor: run.conductor.clone(),
        run: run.run.clone(),
        outcome,
        source: CreditSource::Human,
        by: by.clone(),
        task: None,
        why: why.map(|why| one_line(why, MAX_CREDIT_WHY)),
        at: now,
    };
    let kv = DirectKv::whole(js, js_domain, TRAIL_MAP_BUCKET).await?.past_relays();
    let key = credit.key();
    let value = serde_json::to_vec(&credit)?;
    for _ in 0..CREDIT_TRIES {
        let (found, last) = kv.lookup_last(&key).await?;
        let replaced = match found {
            Lookup::Value(stored) => match MapRecord::read(&key, &stored) {
                Some(MapRecord::Credit(earlier)) => Some(earlier),
                _ => None,
            },
            Lookup::NoValue => None,
            Lookup::NoBucket => bail!("no {TRAIL_MAP_BUCKET} bucket: `ants init` creates it"),
        };
        if kv.update(&key, value.clone(), last).await.with_context(|| format!("crediting run {}", run.run))? {
            return Ok(Credited { credit, replaced });
        }
    }
    bail!("crediting run {}: other credits of the run kept coming; try again", run.run)
}

/// What `ants trail credit` prints of `credited` at `now`.
pub(crate) fn credited(credited: &Credited, now: DateTime<Utc>) -> String {
    let credit = &credited.credit;
    let mut line = format!(
        "credited run {} of {} {} on the trail map: a human's credit, outweighing the conductor's rating and its \
         task's outcome",
        credit.run, credit.conductor, credit.outcome
    );
    if let Some(earlier) = &credited.replaced {
        let _ = write!(line, ", replacing {} by {} {}", earlier.outcome, earlier.by, ago(earlier.at, now));
    }
    line
}
