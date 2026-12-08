//! Rating the runs an ant conducts and finding the colony's saved trails by those ratings ([`crate::trail::Ratings`]):
//! `rate_trail` rates each saved trail a run took, or was saved from, for the task it served; `find_trails` ranks the
//! saved trails for a task by a draw from their ratings on matching tasks, and the places of the trail map to start such
//! a task at, or, from a place, the map's edges leaving it (`map`). A thread a webhook or schedule started, or
//! one an attempt at a task of untrusted origin works or worked on, rates only the run reporting on it, the one its run's end invites a rating of, and the turn of that invitation
//! ([`ants_proto::Envelope::rating_of`]) that run alone; it finds trails as any thread does.

use std::fmt::Write as _;

use ants_proto::{
    FIND_TRAILS_LIMIT, Found, LATEST_RATINGS, MAX_FIND_TRAILS, MAX_RATING_TASK, MAX_RATING_WHY, Place, Query,
    RankedEdge, RatingOutcome, RunState, ThreadId, TrailMap, TrailName, TrailRun, fork_tip_key, is_outcome_name,
};
use chrono::{DateTime, Utc};
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::CallToolResult;
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, schemars, tool, tool_router};
use serde::Deserialize;

use super::Hub;
use super::tools::{Tools, text};
use crate::trail::{Rated, RatedTrail, SavedEntry, Trails, age, clip};
use ants_client::trails::map::START;

mod map;

/// The name of the tool rating a trail run, which a narrowed thread's tool rules allow for a run's rating invitation.
pub const RATE_TRAIL: &str = "rate_trail";
/// Why rating and finding are refused when the ant conducts no runs.
const NO_TRAILS: &str = "this ant conducts no trails: the bus keeps no trail runs";
/// Why a rating is refused on an untrusted thread.
const UNTRUSTED: &str = "this thread is untrusted: a webhook or schedule started it, or the trail run whose step it \
                         answers, or it works or worked on a task of untrusted origin; from it, only the run reporting on it is rated, and while an invitation to rate one \
                         is handled, only that one";
/// Most characters of a rating's reason `find_trails` quotes.
const MAX_REASON_SHOWN: usize = 200;

#[derive(Deserialize, schemars::JsonSchema)]
struct RateTrail {
    /// The id of a run this ant conducted, ended or stopped, as run_trail or the invitation to rate it gave it; a
    /// child run a trail() call started is rated by its own id.
    run: String,
    /// How the run served the task: `worked`, `partly` or `failed`.
    outcome: String,
    /// The task the run served, in a line, as later searches for such a task would name it: at most 300 characters.
    task: String,
    /// Why, concretely: what made it work, or what went wrong. At most 500 characters.
    why: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
struct FindTrails {
    /// The task, in a few words, such as `review rust changes`: needed without `from`.
    #[serde(default)]
    query: Option<String>,
    /// A place of the trail map, `trail@waypoint` or `trail`, or `start`: lists the map's edges leaving it rather than
    /// trails.
    #[serde(default)]
    from: Option<String>,
    /// With `from`, the outcome the place ended with: only the edges taken after it. Any outcome without it.
    #[serde(default)]
    outcome: Option<String>,
    /// How many trails, places or edges to list: default 5, at most 20.
    #[serde(default)]
    limit: Option<usize>,
}

impl Hub {
    /// Rate run `args.run` as `thread` asks.
    async fn rate_trail(&self, thread: &ThreadId, args: RateTrail) -> Result<String, String> {
        let trails = self.trails.get().ok_or(NO_TRAILS)?;
        let current = self
            .handling(thread)
            .ok_or("no message is being handled on this thread; runs are rated only while one is")?;
        let run = args.run.trim().parse().map_err(|e| format!("run {:?}: {e}", args.run))?;
        let outcome: RatingOutcome = args.outcome.trim().parse().map_err(|e| format!("{e}"))?;
        let (task, why) = (args.task.trim(), args.why.trim());
        bounded("task", task, MAX_RATING_TASK)?;
        bounded("reason", why, MAX_RATING_WHY)?;
        let header = trails.run(&run).await?.ok_or_else(|| format!("{} conducts no run {run}", self.ant))?;
        if matches!(header.state, RunState::Running | RunState::Waiting) {
            return Err(format!("run {run} has not ended: a run is rated once it ends or is stopped"));
        }
        let uninvited = current.rating_of.as_ref().is_some_and(|invited| *invited != run);
        if (header.thread != *thread || uninvited) && !self.trail_trusted(thread, &current).await? {
            return Err(UNTRUSTED.to_owned());
        }
        let Rated { trails: rated, unsaved } = trails.rate(&header, outcome, task, why).await?;
        tracing::info!(%thread, %run, %outcome, trails = rated.len(), "trail run rated from a tool call");
        let mut out = rated_text(&header, outcome, task, &rated, &unsaved);
        if outcome == RatingOutcome::Worked && header.first_trail().is_none() && !rated.iter().any(|r| r.saved_from) {
            match trails.serving(task, thread).await {
                Ok(serving) => {
                    if let Some(trail) = serving.first() {
                        let _ = write!(
                            out,
                            "\nSaved trail {name} already serves such tasks ({}): run_trail(name: \"{name}\") next \
                             time.",
                            trail.matching.counts,
                            name = trail.name
                        );
                    } else if self.trail_trusted(thread, &current).await? {
                        let _ = write!(
                            out,
                            "\nsave_trail(run: \"{run}\", name: …) saves its script for the colony: move the run's \
                             specific values into args, and have meta's description name the kind of task it serves."
                        );
                    }
                }
                Err(e) => tracing::warn!(%run, error = e, "finding the saved trails serving a rated task"),
            }
        }
        Ok(out)
    }

    /// The saved trails for the task `args.query` names, and the places to start it at, ranked for a search on
    /// `thread`; or, given `args.from`, the edges of the map leaving that place.
    async fn find_trails(&self, thread: &ThreadId, args: FindTrails) -> Result<String, String> {
        let trails = self.trails.get().ok_or(NO_TRAILS)?;
        let limit = args.limit.unwrap_or(FIND_TRAILS_LIMIT);
        if !(1..=MAX_FIND_TRAILS).contains(&limit) {
            return Err(format!("limit {limit}: from 1 to {MAX_FIND_TRAILS}"));
        }
        let outcome = args.outcome.as_deref().map(str::trim).filter(|outcome| !outcome.is_empty());
        if let Some(outcome) = outcome.filter(|outcome| !is_outcome_name(outcome)) {
            return Err(format!("outcome {outcome:?} is no outcome's name: letters, digits, '-' and '_'"));
        }
        if let Some(from) = args.from.as_deref().map(str::trim).filter(|from| !from.is_empty()) {
            let from = match from {
                START => None,
                place => Some(place.parse::<Place>()?),
            };
            return edges(trails, thread, from.as_ref(), outcome, limit).await;
        }
        if outcome.is_some() {
            return Err("`outcome` narrows the edges leaving a place: give the place with `from`".to_owned());
        }
        let query = args.query.as_deref().map_or_default(str::trim);
        if Query::new(query).is_empty() {
            return Err("the query has no words to search for: name the task in a few words".to_owned());
        }
        let found = trails.find(query, thread, limit).await?;
        let now = Utc::now();
        let mut out = found_text(query, &found, now);
        match starts(trails, query, thread, limit).await {
            Ok((starts, places)) => out.push_str(&map::starts_text(query, &starts, &places, now)),
            Err(e) => tracing::warn!(%thread, error = e, "finding no places to start at on the trail map"),
        }
        // run_trail(script) and save_trail are refused on an untrusted thread.
        let trusted = match self.handling(thread) {
            Some(current) => self.trail_trusted(thread, &current).await.unwrap_or(false),
            None => false,
        };
        if trusted {
            out.push_str(
                "\nA script of this ant's own runs with run_trail(script: …); once it works, save_trail saves it for \
                 the colony.",
            );
        }
        Ok(out)
    }
}

/// The trail map as the bucket holds it now, told the colony's trails among `saved` ([`TrailMap::saved`]), as
/// [`Trails::read_map`] reads it.
async fn read_map(trails: &Trails, saved: &[SavedEntry]) -> Result<TrailMap, String> {
    let mut read = trails.map().read(Utc::now()).await.map_err(|e| format!("{e:#}"))?;
    read.saved(saved.iter().filter(|entry| !entry.local).map(|entry| entry.name.clone()));
    Ok(read)
}

/// The places to start a run for `query` at, ranked for a search on `thread`, at most `limit`, with the places of the
/// colony's saved trails described.
async fn starts(
    trails: &Trails,
    query: &str,
    thread: &ThreadId,
    limit: usize,
) -> Result<(Vec<RankedEdge>, Vec<(Place, String)>), String> {
    let saved = trails.saved_trails().await?;
    let places = map::places(&saved);
    let read = read_map(trails, &saved).await?;
    let given = places.iter().map(|(place, description)| (place, description.as_str()));
    let mut starts = read.starts(given, &Query::new(query), thread);
    starts.truncate(limit);
    Ok((starts, places))
}

/// What waking the navigator of a run for `goal` tells of where it may start, ranked for a search on `thread`, at most
/// `limit`: the places whose descriptions match the goal, as `find_trails` lists them, and those places' start edges.
pub(crate) async fn goal_starts(
    trails: &Trails,
    goal: &str,
    thread: &ThreadId,
    limit: usize,
) -> Result<(String, Vec<RankedEdge>), String> {
    let (starts, places) = starts(trails, goal, thread, limit).await?;
    let text = map::starts_text(goal, &starts, &places, Utc::now());
    if text.is_empty() {
        let text = "No place of the colony's saved trails matches the goal by its description: find_trails(query: …) \
                    searches with other words, and save_trail saves a place for it.";
        return Ok((text.to_owned(), starts));
    }
    Ok((text.trim_start().to_owned(), starts))
}

/// What `find_trails(from)` tells: the edges of the map leaving `from`, the start for none, after `outcome`, any
/// without, ranked for a search on `thread`, at most `limit`, with the tips left at the fork; also what waking a run's
/// navigator at `from` tells ([`crate::trail`]).
pub(crate) async fn edges(
    trails: &Trails,
    thread: &ThreadId,
    from: Option<&Place>,
    outcome: Option<&str>,
    limit: usize,
) -> Result<String, String> {
    let saved = trails.saved_trails().await?;
    if let Some(from) = from {
        map::checked(from, outcome, &saved)?;
    }
    let places = map::places(&saved);
    let mut ranked = read_map(trails, &saved).await?.ranked(from, outcome, thread);
    ranked.truncate(limit);
    let now = Utc::now();
    let tip_key = from.map_or_default(fork_tip_key);
    let colony = from.and_then(|from| saved.iter().find(|entry| entry.name == from.trail && !entry.local));
    let board = match (from, colony) {
        (Some(from), Some(_)) => match trails.tips().board(&from.trail).await {
            Ok(board) => Some(board),
            Err(e) => {
                tracing::warn!(%from, error = format!("{e:#}"), "reading no tips left at a fork");
                None
            }
        },
        _ => None,
    };
    let script = colony.map(|entry| entry.script.as_str());
    let tips = board.as_ref().map_or_default(|board| {
        let mut tips = board.under(&tip_key, now, script);
        tips.truncate(map::FORK_TIPS_SHOWN);
        tips
    });
    Ok(map::edges_text(from, outcome, &ranked, &places, &tips, &tip_key, now))
}

fn bounded(what: &str, text: &str, max: usize) -> Result<(), String> {
    let chars = text.chars().count();
    if chars == 0 {
        return Err(format!("the {what} is empty"));
    }
    if chars > max {
        return Err(format!("the {what} has {chars} characters; a rating's {what} has at most {max}"));
    }
    Ok(())
}

/// What `rate_trail` tells of rating `run` as `outcome` for `task`, `rated` the trails it rated and `unsaved` those
/// the run took that are no longer saved.
fn rated_text(
    run: &TrailRun,
    outcome: RatingOutcome,
    task: &str,
    rated: &[RatedTrail],
    unsaved: &[TrailName],
) -> String {
    let unsaved_names = unsaved.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
    let no_longer = if unsaved.len() > 1 { "are no longer saved" } else { "is no longer saved" };
    let mut out = if rated.is_empty() && !unsaved.is_empty() {
        format!("Run {} put no rating: trail {unsaved_names}, which it took, {no_longer}.", run.run)
    } else if rated.is_empty() {
        format!("Run {} ran an inline script: an inline script has no saved trail to rate.", run.run)
    } else {
        let names: Vec<String> = rated
            .iter()
            .map(|r| if r.saved_from { format!("{} (saved from its script)", r.trail) } else { r.trail.to_string() })
            .collect();
        let plural = if rated.len() > 1 { "trails" } else { "trail" };
        let mut out = format!("Rated run {} {outcome} for {plural} {} (task: {task:?}).", run.run, names.join(", "));
        if !unsaved.is_empty() {
            let _ = write!(out, " Trail {unsaved_names}, which it took too, {no_longer}: not rated.");
        }
        out
    };
    let replaced: Vec<(&RatedTrail, RatingOutcome)> =
        rated.iter().filter_map(|r| r.replaced.map(|before| (r, before))).collect();
    if let [(_, before), rest @ ..] = replaced.as_slice()
        && replaced.len() == rated.len()
        && rest.iter().all(|(_, other)| other == before)
    {
        let _ = write!(out, " It replaces the earlier rating ({before}).");
    } else if !replaced.is_empty() {
        let earlier: Vec<String> = replaced.iter().map(|(r, before)| format!("{} {before}", r.trail)).collect();
        let _ = write!(out, " It replaces the earlier ratings of {}.", earlier.join(", "));
    }
    if outcome != RatingOutcome::Worked {
        let _ = write!(out, "\nOther saved trails for this task: find_trails(query: {task:?}).");
    }
    out
}

/// What `find_trails` tells of the trails `found` for `query`: a description and a reason quoted as a task is, so their
/// line breaks and control characters show escaped on one line.
fn found_text(query: &str, found: &[Found<SavedEntry>], now: DateTime<Utc>) -> String {
    let mut out = if found.is_empty() {
        format!("No saved trail matches {query:?}.")
    } else {
        format!("Saved trails for {query:?}, ranked by a draw from each one's ratings on matching tasks:")
    };
    for (n, trail) in found.iter().enumerate() {
        let local = if trail.item.local { " (local to this machine)" } else { "" };
        let description = clip(trail.item.description.trim(), 300);
        let _ = write!(out, "\n{}. {}{local}: {description:?}", n + 1, trail.name);
        let saver = trail.item.saver.as_ref().map_or_default(|saver| format!("saved by {saver}; "));
        let counts = &trail.matching.counts;
        match counts.rate() {
            None => {
                let _ = write!(out, "\n   {saver}worth exploring: no rating on a matching task yet");
            }
            Some(rate) => {
                let total = counts.total();
                let ratings = if total == 1 { "rating" } else { "ratings" };
                let untrusted = match trail.matching.untrusted {
                    0 => String::new(),
                    n => format!(", {n} of untrusted runs"),
                };
                let _ = write!(
                    out,
                    "\n   {saver}success {:.0}% over {total} {ratings} on matching tasks ({counts}{untrusted})",
                    rate * 100.0
                );
            }
        }
        for rating in trail.matching.latest.iter().take(LATEST_RATINGS) {
            let untrusted = if rating.untrusted { ", an untrusted run's" } else { "" };
            let _ = write!(
                out,
                "\n   - {}{untrusted}, {} ago, {:?}: {:?}",
                rating.outcome,
                age(rating.at, now),
                rating.task,
                clip(&rating.why, MAX_REASON_SHOWN)
            );
        }
    }
    out
}

#[tool_router(router = ratings_router, vis = "pub(super)")]
impl Tools {
    #[tool(
        description = "Rate a trail run this ant conducted, once it ended or was stopped: `outcome` worked, partly or \
                       failed for `task`, the task it served in a line, because of `why`, a concrete reason. It rates \
                       each saved trail the run took that is still saved and each this ant saved from its script, one rating per run and trail: \
                       rating the run again replaces it. A child run a trail() call started is rated by its own id. \
                       The rating also credits the run's moves on the trail map, unless the end of the task attempt \
                       the run is linked to credited them. Ants choosing a trail with find_trails draw on these \
                       ratings, so rate every run. On a thread a \
                       webhook or schedule started, only the run reporting on that thread is rated."
    )]
    async fn rate_trail(
        &self,
        Parameters(args): Parameters<RateTrail>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.rate_trail(&thread, args).await))
    }

    #[tool(
        description = "Find the colony's saved trails for a task before writing a trail-shaped script: `query` names \
                       the task in a few words. Lists at most `limit` (default 5, at most 20) of the trails whose name, \
                       description or rated tasks match, ranked by a draw from each one's ratings on matching tasks: \
                       better-rated trails come first more often, and those not yet rated still get tried. Each comes \
                       with who saved it, its success on matching tasks and its latest ratings, those of runs a \
                       webhook or schedule started marked untrusted. Then the places of the trail map whose \
                       descriptions match, ranked by the credits of the runs that started there. Run one with \
                       run_trail(name: …), then rate the run with rate_trail. Given `from`, a place \
                       (`trail@waypoint` or `trail`, or `start`) and optionally the `outcome` it ended with, lists \
                       instead the map's edges leaving it: where runs went next, pinned by a human first, then by a \
                       draw from each edge's credits, banned last, each with its runs, weighted credits and latest \
                       reasons, and the tips left at that fork."
    )]
    async fn find_trails(
        &self,
        Parameters(args): Parameters<FindTrails>,
        cx: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let thread = self.thread(&cx)?;
        Ok(text(self.hub.find_trails(&thread, args).await))
    }
}

#[cfg(test)]
mod tests;
