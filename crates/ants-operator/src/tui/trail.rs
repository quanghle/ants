//! Native chat trail adapter.
use super::exec::{Ctx, Done};
use crate::messages::send;
use crate::trails::map::{self as cli_map, MapArgs, MapCommand, PlaceCommand};
use crate::trails::runs::{self, Pick};
use crate::trails::start::StartIo;
use crate::trails::{self as cli, LimitArgs, Shown, TipsArgs, control, saved, start, tips as cli_tips};
use ants_proto::{EdgeMark, RatingOutcome, ThreadId, TipBoard, TrailLimits, TrailName, TrailSource, UserId};
pub use ants_tui::trail::Job;
pub use ants_tui::trail::Planned;
pub use ants_tui::trail::Source;
use anyhow::Result;
use chrono::{DateTime, Utc};
use serde_json::Value;
const TIPPED_TRAILS: usize = 8;
const TOP_TIPS: usize = 3;
const TIP_EXCERPT: usize = 80;
const GOAL_EXCERPT: usize = 60;

pub(super) trait Run {
    fn run(self, ctx: &Ctx) -> impl Future<Output = Result<Done>>;
}
impl Run for Job {
    async fn run(self, ctx: &Ctx) -> Result<Done> {
        match self {
            Self::List => trails(ctx).await,
            Self::Show(what) => shown(ctx, what).await,
            Self::Tips(args) => tips(ctx, &args).await,
            Self::Runs => listed(ctx).await,
            Self::Plan { source, conductor, args, limits, thread } => {
                planned(ctx, &source, conductor, args, limits, thread).await
            }
            Self::Start(start) => started(ctx, &start).await,
            Self::Stop(run) => stopped(ctx, &run).await,
            Self::Resume { run, limits } => resumed(ctx, &run, limits).await,
            Self::Map(args) => mapped(ctx, &args).await,
            Self::Mark(command) => marked(ctx, &command).await,
            Self::Place(command) => placed(ctx, command).await,
            Self::Credit { run, outcome, why } => credited(ctx, &run, outcome, why.as_deref()).await,
        }
    }
}

/// The saved trails, as `ants trail list` lists them, for the pager.
async fn trails(ctx: &Ctx) -> Result<Done> {
    let listed = cli::saved_trails(&ctx.js).await?;
    let line = match listed.len() {
        0 => return Ok(Done { line: "no saved trails".to_owned(), ..Done::default() }),
        1 => "1 saved trail: the pager lists it".to_owned(),
        n => format!("{n} saved trails: the pager lists them"),
    };
    Ok(Done { line, page: Some(saved::table(&listed, Utc::now())), ..Done::default() })
}

/// The saved trail `what` names, else the run, as `ants trail show` shows it, for the pager.
async fn shown(ctx: &Ctx, what: Shown) -> Result<Done> {
    let now = Utc::now();
    let (page, shows) = match cli::find(&ctx.js, what, ctx.me.role.is_human()).await? {
        cli::Found::Trail(found) => (saved::render(&found, now), "its meta and script"),
        cli::Found::Run(run) => (cli::run_shown(&ctx.js, &run, now).await?, "its record and journal"),
    };
    let line = format!("{}: the pager shows {shows}", page.lines().next().unwrap_or_default());
    Ok(Done { line, page: Some(page), ..Done::default() })
}

/// The tips of a trail, as `ants trail tips` lists them, for the pager; or the tip retired, as `ants trail tips
/// --retire` retires it.
async fn tips(ctx: &Ctx, args: &TipsArgs) -> Result<Done> {
    let now = Utc::now();
    if let Some(id) = &args.retire {
        ctx.me.must_be_human("retiring a tip")?;
        let retired = cli_tips::retire(&ctx.js, &args.name, id, args.writer.as_ref(), &ctx.me.id, now).await?;
        return Ok(Done { line: cli_tips::retired(&retired, now), ..Done::default() });
    }
    let (board, script) = cli_tips::listing(&ctx.js, &args.name).await?;
    let line = cli_tips::summary(&board, args, script.as_deref(), now);
    if cli_tips::listed(&board, args, script.as_deref(), now).is_empty() {
        return Ok(Done { line, ..Done::default() });
    }
    Ok(Done { line, page: Some(cli_tips::render(&board, args, script.as_deref(), now)), ..Done::default() })
}

/// The runs of trails conductors recorded, as `ants trail runs` lists them, then the top tips of their trails, for the
/// pager.
async fn listed(ctx: &Ctx) -> Result<Done> {
    let listed = runs::list(&ctx.js, None).await?;
    if listed.is_empty() {
        return Ok(Done { line: "no runs of trails".to_owned(), ..Done::default() });
    }
    let now = Utc::now();
    let going = listed.iter().filter(|run| !run.finished()).count();
    let recorded = if listed.len() == 1 { "1 run".to_owned() } else { format!("{} runs", listed.len()) };
    let line = format!("{recorded} recorded, {going} not over: the pager lists them");
    let rated = crate::trails::ratings::of_runs(&crate::trails::ratings::read_or_none(&ctx.js, None).await);
    let mut page = runs::table(&listed, &rated, now);
    let mut trails: Vec<&TrailName> = Vec::new();
    for trail in listed.iter().rev().filter_map(|run| run.trail()) {
        if !trails.contains(&trail) && trails.len() < TIPPED_TRAILS {
            trails.push(trail);
        }
    }
    for trail in trails {
        match cli_tips::read(&ctx.js, trail).await {
            Ok((board, script)) => page.push_str(&top_tips(&board, script.as_deref(), now)),
            Err(e) => {
                tracing::warn!(%trail, "not showing the tips of a trail: {e:#}");
                break;
            }
        }
    }
    Ok(Done { line, page: Some(page), ..Done::default() })
}

/// The live tips of `board` in brief, the top [`TOP_TIPS`] in rank order for the current script `script`, after a
/// blank line: nothing when it has none.
fn top_tips(board: &TipBoard, script: Option<&str>, now: DateTime<Utc>) -> String {
    let live: Vec<_> = board.ranked(now, script).into_iter().filter(|r| r.status.is_live()).collect();
    if live.is_empty() {
        return String::new();
    }
    let trail = board.trail();
    let count = if live.len() == 1 { "1 live tip".to_owned() } else { format!("{} live tips", live.len()) };
    let rows: Vec<[String; 4]> = live
        .iter()
        .take(TOP_TIPS)
        .map(|ranked| {
            let mut votes = cli_tips::votes(ranked);
            if ranked.older_script {
                votes.push_str(", older script");
            }
            let text = crate::text::one_line(&ranked.tip.text, TIP_EXCERPT);
            [ranked.tip.id.to_string(), cli_tips::key(ranked.tip), votes, text]
        })
        .collect();
    let mut out = format!("\n\ntrail {trail}: {count}, which /trail tips {trail} lists");
    for row in crate::text::columns(&rows).lines() {
        out.push_str("\n  ");
        out.push_str(row);
    }
    out
}

/// Plan a run of the saved trail, or for the goal, `source` names with `args` on `conductor`, else whom a message
/// naming no one goes to, under `limits`, reporting on `thread`, else a new one: summed up as `ants trail run` sums it
/// up, for `y` to start.
async fn planned(
    ctx: &Ctx,
    source: &Source,
    conductor: Option<UserId>,
    args: Option<Value>,
    limits: TrailLimits,
    thread: Option<ThreadId>,
) -> Result<Done> {
    let args = start::sized(args, "ARGS")?;
    let plan = match source {
        Source::Saved(name) => start::saved_plan(&ctx.js, name).await?,
        Source::Goal(goal) => start::goal_plan(goal)?,
    };
    let conductor = match conductor {
        Some(conductor) => conductor,
        None => send::unaddressed(&ctx.js, &ctx.me, ctx.account.as_deref()).await.to,
    };
    let summary = start::summary(&plan, &conductor, thread.as_ref(), &limits);
    let on = thread.as_ref().map_or_default(|thread| format!(", reporting on thread {thread}"));
    let what = match &plan.source {
        TrailSource::Goal(goal) => format!("a run for the goal \"{}\"", crate::text::one_line(goal, GOAL_EXCERPT)),
        _ => format!("trail {}", plan.name),
    };
    let line = format!("{what} on {conductor}{on}, at most {}: y starts it", start::limits_line(&limits));
    let thread = thread.unwrap_or_else(ThreadId::generate);
    let start = start::Start { source: plan.source.clone(), args, conductor, thread, limits };
    Ok(Done { line, planned: Some(Box::new(Planned { summary, start })), ..Done::default() })
}

/// Ask the conductor to start the run `start`, showing its thread then.
async fn started(ctx: &Ctx, start: &ants_tui::trails::start::Start) -> Result<Done> {
    let run = start.ask(&ctx.client, &ctx.js, ctx.domain.as_ref(), &ctx.me.id).await?;
    Ok(Done { line: start.started(&run), open: Some(start.thread.clone()), ..Done::default() })
}

/// Stop the run `pick` names, as `ants trail stop` does: its first line, or, when steps are left waiting in other
/// ants, a count of them, the pager showing what `ants trail stop` prints, with how to end each.
async fn stopped(ctx: &Ctx, pick: &Pick) -> Result<Done> {
    let run = runs::pick(&ctx.js, pick).await?;
    let stop = control::stop(&ctx.client, &ctx.me.id, &run).await?;
    let said = stop.said(&run);
    if let control::Stop::Stopped { waiting } = &stop
        && !waiting.is_empty()
    {
        let steps = match waiting.len() {
            1 => "1 step".to_owned(),
            n => format!("{n} steps"),
        };
        let line = format!(
            "stopped run {} on {}, {steps} still waiting at other ants: the pager lists them",
            run.run, run.conductor
        );
        return Ok(Done { line, page: Some(said), ..Done::default() });
    }
    Ok(Done { line: said.lines().next().unwrap_or_default().to_owned(), ..Done::default() })
}

/// Resume the run `pick` names under its own limits with those `limits` gives instead, as `ants trail resume` does.
async fn resumed(ctx: &Ctx, pick: &Pick, limits: LimitArgs) -> Result<Done> {
    let run = runs::pick(&ctx.js, pick).await?;
    let limits = if limits.given() { Some(limits.over(run.limits)?) } else { None };
    Ok(Done { line: control::resume(&ctx.client, &ctx.me.id, &run, limits).await?, ..Done::default() })
}

/// The edges of the trail map `args` names, as `ants trail map` lists them, for the pager.
async fn mapped(ctx: &Ctx, args: &MapArgs) -> Result<Done> {
    let now = Utc::now();
    let shown = cli_map::show(&ctx.js, args, now).await?;
    let line = shown.summary();
    let selected = args.place.as_ref().and_then(ants_client::trails::map::Leaving::place);
    if shown.edges.is_empty()
        && shown.retired.is_empty()
        && shown.proposals.is_empty()
        && shown.tips.is_empty()
        && !selected.is_some_and(|place| shown.places.iter().any(|(known, _)| known == place))
    {
        return Ok(Done { line, ..Done::default() });
    }
    let line = format!("{line}: the pager lists them");
    Ok(Done { line, page: Some(cli_map::render(&shown, now)), ..Done::default() })
}

/// Pin, ban or unpin an edge of the trail map, as `ants trail map pin|ban|unpin` does.
async fn marked(ctx: &Ctx, command: &MapCommand) -> Result<Done> {
    ctx.me.must_be_human("marking an edge of the trail map")?;
    let now = Utc::now();
    let (edge, mark, why) = match command {
        MapCommand::Pin { edge, why } => (edge, Some(EdgeMark::Pinned), why.as_deref()),
        MapCommand::Ban { edge, why } => (edge, Some(EdgeMark::Banned), why.as_deref()),
        MapCommand::Unpin { edge } => (edge, None, None),
    };
    let marked = cli_map::mark(&ctx.js, edge, mark, why, &ctx.me.id, now).await?;
    Ok(Done { line: cli_map::marked(&marked, now), ..Done::default() })
}

/// Retire or restore a place of the trail map, as `ants trail place retire|restore` does.
async fn placed(ctx: &Ctx, command: PlaceCommand) -> Result<Done> {
    ctx.me.must_be_human("retiring or restoring a place")?;
    let now = Utc::now();
    let line = match command {
        PlaceCommand::Retire { place, why } => {
            let earlier = cli_map::retire(&ctx.js, &place, why.as_deref(), &ctx.me.id, now).await?;
            cli_map::retired(&place, earlier.as_ref(), now)
        }
        PlaceCommand::Restore { place } => cli_map::restored(&cli_map::restore(&ctx.js, &place).await?, now),
    };
    Ok(Done { line, ..Done::default() })
}

/// Credit the run `pick` names on the trail map as `outcome`, because of `why`, as `ants trail credit` does.
async fn credited(ctx: &Ctx, pick: &Pick, outcome: RatingOutcome, why: Option<&str>) -> Result<Done> {
    ctx.me.must_be_human("crediting a run")?;
    let run = runs::pick(&ctx.js, pick).await?;
    let now = Utc::now();
    let credited = cli_map::credit(&ctx.js, ctx.domain.as_ref(), &run, outcome, why, &ctx.me.id, now).await?;
    Ok(Done { line: cli_map::credited(&credited, now), ..Done::default() })
}

#[cfg(test)]
mod tests;
