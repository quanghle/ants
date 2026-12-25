//! `ants trail`: save, list, show and remove saved trails, list and retire the tips ants left on their steps, start,
//! list, show, follow, stop and resume the runs of trails, credit them on the trail map, list the map, pin, ban and
//! unpin its edges and retire and restore its places ([`crate::trails`]).

use std::path::PathBuf;

use ants_proto::{EdgeMark, RatingOutcome, RunId, TrailName, UserId};
use anyhow::{Result, bail};
use async_nats::jetstream;
use chrono::Utc;
use clap::Subcommand;
use clap_complete::engine::ArgValueCandidates;

use crate::completions;
use crate::connection::Nats;
use crate::trails::{
    Found, LimitArgs, ResumeLimitArgs, RunArgs, Shown, TipsArgs, control, find, follow, map, ratings, run_shown, runs,
    saved, saved_trails, start, tips,
};

#[derive(Subcommand, Debug)]
pub(crate) enum TrailCommand {
    /// Save the trail of FILE for the whole colony, under the name its meta gives or --name, replacing a saved trail of
    /// that name. The file is a Python script whose first statement is a literal `meta = {"name": ..., "description":
    /// ..., "phases": [...]}`; it is checked, not run. Needs a human's credentials.
    Save {
        /// The trail's script, a .py file.
        file: PathBuf,
        /// Save it under this name rather than its meta's: 1-64 of a-z, 0-9 and '-'.
        #[arg(long)]
        name: Option<TrailName>,
    },
    /// List the saved trails with their description, phases and source: the colony's, with who saved each and when,
    /// then those of ~/.ants/trails/*.py on this machine. Where both have a name, the colony's runs.
    List {
        /// One JSON object per trail.
        #[arg(long)]
        json: bool,
    },
    /// Show a saved trail's meta and script, the colony's before a local one of the same name; or, given a run's id
    /// (a UUID, as `ants trail runs` lists, or a unique start of one no trail is named), the run: its record, limits,
    /// pending calls and journal.
    Show {
        /// A trail's name, or a run's id.
        what: Shown,
        /// One JSON object.
        #[arg(long)]
        json: bool,
        /// Follow the run instead, as `ants trail run --follow` does, from its first step on.
        #[arg(long)]
        follow: bool,
    },
    /// List the tips ants left on a trail's steps, the live ones in the order steps carry them: id, tip key, writer,
    /// votes (+helpful ~stale !wrong), status, whether it was left on an older script than the one the colony saved,
    /// age and text. Works whether the trail is still saved or not.
    Tips {
        #[command(flatten)]
        tips: TipsArgs,
        /// One JSON object per tip: its record, votes, tally, status, score and older-script mark; with --retire, the
        /// retired tip's record.
        #[arg(long)]
        json: bool,
    },
    /// Remove a trail the colony saved, the tips ants left on its steps and the ratings its runs got. A local trail in
    /// ~/.ants/trails stays: delete its file. Needs a human's credentials.
    Rm {
        /// The trail's name.
        name: TrailName,
    },
    /// Start a run of a trail: a saved one, the colony's before a local one of the same name, or the script of a .py
    /// file, checked here and sent as is. Prints what the run may spend and asks to confirm, unless --yes. The run's
    /// conductor, the ant whose daemon runs it, defaults to where `ants ask` without @ant goes: the human's assistant,
    /// else the messenger. Needs a human's credentials.
    Run(RunArgs),
    /// Stop a run: it sends no further step and ignores the replies of the steps it waited on. Prints the steps still
    /// waiting on other ants, with the command withdrawing a queued step or cancelling a running one. Takes a run's id or a unique
    /// start of one. Needs a human's credentials.
    Stop {
        /// The run's id, or a unique start of one.
        run: runs::Pick,
    },
    /// Resume a stopped run, or one failed on a limit, from its stored record: the steps it waited on go out anew, on
    /// new threads. Limits given replace the run's own. Needs a human's credentials.
    Resume {
        /// The run's id, or a unique start of one.
        run: runs::Pick,
        #[command(flatten)]
        limits: ResumeLimitArgs,
        /// Follow the run then, as `ants trail run --follow` does.
        #[arg(long)]
        follow: bool,
    },
    /// Credit a run on the trail map: how it served what it was for, worked, partly or failed. A human's credit
    /// outweighs the conductor's own rating of the run (`rate_trail`) and the outcome of the task attempt it is linked
    /// to, on every move the run took between the colony's saved trails; crediting the run again replaces it. Takes a
    /// run's id or a unique start of one. Needs a human's credentials.
    Credit {
        /// The run's id, or a unique start of one.
        run: runs::Pick,
        /// worked, partly or failed.
        outcome: RatingOutcome,
        /// Why, in a line: at most 500 characters.
        #[arg(long, value_name = "TEXT")]
        why: Option<String>,
    },
    /// List the edges of the trail map, the moves runs made between the colony's saved trails, grouped by the place
    /// they leave (the start of runs first) and the outcome it ended with: each edge with its id, the runs that took
    /// it within 90 days, how many were credited, their weighted credits (worked/partly/failed), the share that worked,
    /// its last use and its marks (pinned, banned, retired place); then the places retired, and the paving and pruning
    /// proposals of the ants' dreams touching the places shown, each with the ant, its finding and where it stands
    /// (open, deferred, or proposed to humans by the colony's navigator). Given a place, only the edges leaving it,
    /// with their latest reasons, the places they enter and the tips left at that fork. pin, ban and unpin mark an
    /// edge.
    #[command(args_conflicts_with_subcommands = true)]
    Map {
        #[command(subcommand)]
        mark: Option<map::MapCommand>,
        #[command(flatten)]
        args: map::MapArgs,
        /// One JSON object per edge: its places, outcome, runs, credits, latest reasons and marks, with its id and the
        /// share that worked; then one {"proposal": …} per proposal of the ants' dreams shown.
        #[arg(long)]
        json: bool,
    },
    /// Retire or restore a place of the trail map.
    #[command(subcommand)]
    Place(map::PlaceCommand),
    /// List the runs of trails conductors recorded, oldest first: run id, trail, conductor, owner, state, phase, steps
    /// and turns spent of their limits, and when each started and ended. Needs a human's credentials.
    Runs {
        /// Only the runs this ant conducts.
        #[arg(long, value_name = "CONDUCTOR", add = ArgValueCandidates::new(completions::ants))]
        ant: Option<UserId>,
        /// One JSON object per run: its record, without the script.
        #[arg(long)]
        json: bool,
    },
}

pub(crate) async fn run(nats: &Nats<'_>, command: TrailCommand) -> Result<()> {
    match command {
        TrailCommand::Save { file, name } => {
            nats.me.must_be_human("saving a trail")?;
            let trail = saved::read(&file, name, &nats.me.id, Utc::now())?;
            let (_, js) = nats.connect("ants-cli").await?;
            match saved::put(&js, &trail).await? {
                Some(before) => println!(
                    "replaced trail {}, saved by {} {} ago",
                    trail.name,
                    before.saved_by,
                    crate::text::short(crate::text::since(before.saved_at, trail.saved_at))
                ),
                None => println!("saved trail {}", trail.name),
            }
        }
        TrailCommand::List { json } => {
            let (_, js) = nats.connect("ants-cli").await?;
            let listed = saved_trails(&js).await?;
            if json {
                for entry in &listed {
                    println!("{}", serde_json::to_string(entry)?);
                }
            } else if listed.is_empty() {
                println!("no saved trails");
            } else {
                println!("{}", saved::table(&listed, Utc::now()));
            }
        }
        TrailCommand::Show { what, json, follow } => {
            if matches!(what, Shown::Run(_) | Shown::Pick(_)) {
                nats.me.must_be_human("reading a trail's runs")?;
            }
            let (_, js) = nats.connect("ants-cli").await?;
            match find(&js, what, nats.me.role.is_human()).await? {
                Found::Trail(found) if follow => bail!("--follow follows a run; {} is a trail", found.trail.name),
                Found::Trail(found) if json => println!("{}", serde_json::to_string(&saved::Shown::from(&*found))?),
                Found::Trail(found) => print!("{}", saved::render(&found, Utc::now())),
                Found::Run(run) => show_run(nats, &js, run, json, follow).await?,
            }
        }
        TrailCommand::Run(args) => start::run(nats, args, crate::tty::confirm_on_stderr).await?,
        TrailCommand::Stop { run } => {
            nats.me.must_be_human("stopping a run")?;
            let (client, js) = nats.connect("ants-cli").await?;
            let header = runs::pick(&js, &run).await?;
            print!("{}", control::stop(&client, &nats.me.id, &header).await?.said(&header));
        }
        TrailCommand::Resume { run, limits, follow } => {
            nats.me.must_be_human("resuming a run")?;
            let (client, js) = nats.connect("ants-cli").await?;
            let header = runs::pick(&js, &run).await?;
            control::resumable(&header)?;
            let limits = LimitArgs::from(limits);
            let limits = if limits.given() { Some(limits.over(header.limits)?) } else { None };
            println!("{}", control::resume(&client, &nats.me.id, &header, limits).await?);
            if follow {
                follow::follow(&js, header, false).await?;
            }
        }
        TrailCommand::Tips { tips: args, json } => show_tips(nats, &args, json).await?,
        TrailCommand::Credit { run, outcome, why } => credit_run(nats, &run, outcome, why.as_deref()).await?,
        TrailCommand::Map { mark: Some(command), .. } => mark_edge(nats, &command).await?,
        TrailCommand::Map { mark: None, args, json } => show_map(nats, &args, json).await?,
        TrailCommand::Place(command) => place(nats, command).await?,
        TrailCommand::Rm { name } => {
            nats.me.must_be_human("removing a trail")?;
            let (_, js) = nats.connect("ants-cli").await?;
            let purged = saved::remove(&js, &saved::local_dir()?, &name).await?;
            let rated = ratings::purged(purged.ratings, purged.tips > 0);
            let removed = if purged.trail { "removed trail" } else { "removed what was left of trail" };
            let edges = map::removed_edges(map::trail_edges(&js, &name, Utc::now()).await);
            println!("{removed} {name}{rated}{}{edges}", tips::purged(purged.tips));
        }
        TrailCommand::Runs { ant, json } => {
            nats.me.must_be_human("reading the runs of trails")?;
            let (_, js) = nats.connect("ants-cli").await?;
            let listed = runs::list(&js, ant.as_ref()).await?;
            let rated = ratings::of_runs(&ratings::read_or_none(&js, ant.as_ref()).await);
            if json {
                for run in &listed {
                    println!("{}", runs::header_json(run, &rated)?);
                }
            } else if listed.is_empty() {
                match ant {
                    Some(ant) => println!("no runs of trails conducted by {ant}"),
                    None => println!("no runs of trails"),
                }
            } else {
                println!("{}", runs::table(&listed, &rated, Utc::now()));
            }
        }
    }
    Ok(())
}

/// Credit `run` on the trail map as `outcome`, for `why`.
async fn credit_run(nats: &Nats<'_>, run: &runs::Pick, outcome: RatingOutcome, why: Option<&str>) -> Result<()> {
    nats.me.must_be_human("crediting a run")?;
    let (_, js) = nats.connect("ants-cli").await?;
    let header = runs::pick(&js, run).await?;
    let now = Utc::now();
    let credited = map::credit(&js, nats.domain, &header, outcome, why, &nats.me.id, now).await?;
    println!("{}", map::credited(&credited, now));
    Ok(())
}

/// List the edges of the trail map `args` asks for, as a table or, with `json`, one object per edge.
async fn show_map(nats: &Nats<'_>, args: &map::MapArgs, json: bool) -> Result<()> {
    let (_, js) = nats.connect("ants-cli").await?;
    let now = Utc::now();
    let shown = map::show(&js, args, now).await?;
    if json {
        for edge in &shown.edges {
            println!("{}", serde_json::to_string(edge)?);
        }
        for proposed in &shown.proposals {
            println!("{}", serde_json::json!({ "proposal": proposed }));
        }
    } else {
        print!("{}", map::render(&shown, now));
    }
    Ok(())
}

/// Retire or restore a place of the trail map, as `command` asks.
async fn place(nats: &Nats<'_>, command: map::PlaceCommand) -> Result<()> {
    nats.me.must_be_human("retiring or restoring a place")?;
    let (_, js) = nats.connect("ants-cli").await?;
    let now = Utc::now();
    match command {
        map::PlaceCommand::Retire { place, why } => {
            let earlier = map::retire(&js, &place, why.as_deref(), &nats.me.id, now).await?;
            println!("{}", map::retired(&place, earlier.as_ref(), now));
        }
        map::PlaceCommand::Restore { place } => {
            println!("{}", map::restored(&map::restore(&js, &place).await?, now));
        }
    }
    Ok(())
}

/// Pin, ban or unpin an edge of the trail map, as `command` asks.
async fn mark_edge(nats: &Nats<'_>, command: &map::MapCommand) -> Result<()> {
    nats.me.must_be_human("marking an edge of the trail map")?;
    let (_, js) = nats.connect("ants-cli").await?;
    let now = Utc::now();
    let (edge, mark, why) = match command {
        map::MapCommand::Pin { edge, why } => (edge, Some(EdgeMark::Pinned), why.as_deref()),
        map::MapCommand::Ban { edge, why } => (edge, Some(EdgeMark::Banned), why.as_deref()),
        map::MapCommand::Unpin { edge } => (edge, None, None),
    };
    println!("{}", map::marked(&map::mark(&js, edge, mark, why, &nats.me.id, now).await?, now));
    Ok(())
}

/// List the tips of the trail `args` names, or retire the one `--retire` names.
async fn show_tips(nats: &Nats<'_>, args: &TipsArgs, json: bool) -> Result<()> {
    if args.retire.is_some() {
        nats.me.must_be_human("retiring a tip")?;
    }
    let (_, js) = nats.connect("ants-cli").await?;
    if let Some(id) = &args.retire {
        let retired = tips::retire(&js, &args.name, id, args.writer.as_ref(), &nats.me.id, Utc::now()).await?;
        if json {
            println!("{}", serde_json::to_string(&retired)?);
        } else {
            println!("{}", tips::retired(&retired, Utc::now()));
        }
        return Ok(());
    }
    let (board, script) = tips::listing(&js, &args.name).await?;
    let now = Utc::now();
    if json {
        for tip in &tips::listed(&board, args, script.as_deref(), now) {
            println!("{}", serde_json::to_string(&tips::Json::from(tip))?);
        }
    } else {
        print!("{}", tips::render(&board, args, script.as_deref(), now));
    }
    Ok(())
}

/// Show the run `run`, or with `follow` follow it.
async fn show_run(nats: &Nats<'_>, js: &jetstream::Context, run: RunId, json: bool, follow: bool) -> Result<()> {
    nats.me.must_be_human("reading a trail's runs")?;
    if follow {
        return follow::follow(js, runs::find(js, &run).await?, json).await;
    }
    if json {
        println!("{}", serde_json::to_string(&runs::detail(js, &run).await?)?);
    } else {
        print!("{}", run_shown(js, &run, Utc::now()).await?);
    }
    Ok(())
}
