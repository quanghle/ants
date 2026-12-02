//! `ants board`: create, change, pause, resume, list and show the boards, a board's entry in `ants_boards` written by
//! a human by compare-and-set; `show` prints who on the board's team is on what
//! ([`crate::tasks::board::BoardView`]).

use ants_daemon::records::direct_kv::Lookup;
use ants_daemon::tasks::Stores;
use ants_proto::{Assignee, Board, BoardPause, BoardPrefix, ReviewRule, TaskRefusal, TeamDirectory, UserId};
use anyhow::{Context as _, Result, bail};
use chrono::Utc;
use clap::Subcommand;
use clap_complete::engine::ArgValueCandidates;

use crate::completions;
use crate::connection::Nats;
use crate::people::humans;
use crate::tasks::{self, board::BoardView};
use crate::teams::parse_name;

/// How often a board is written again while another writer changes it meanwhile.
const TRIES: usize = 10;

/// How often `ants board show --follow` reads the board again: humans' credentials get no consumer on the task
/// buckets, so it reads rather than watches.
const FOLLOW_EVERY: std::time::Duration = std::time::Duration::from_secs(5);
/// How often it draws the board again on a terminal while nothing changed, for the times it shows.
const REDRAW_EVERY: chrono::TimeDelta = chrono::TimeDelta::minutes(1);

// TODO(ants-rb3tm.16): a page docs/tasks.md the help of these commands names.
#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum BoardCommand {
    /// Create a board: the tasks of one project, under PREFIX, belonging to a team whose lead triages it, with a human
    /// owner. Fails when a board holds the prefix.
    Create {
        /// The prefix of the board and of its tasks' ids: 1-16 of a-z and 0-9, starting with a letter.
        prefix: BoardPrefix,
        /// One line of up to 200 characters.
        #[arg(long, value_name = "TEXT")]
        title: String,
        /// The team it belongs to: its lead, and the leads above it, manage its tasks.
        #[arg(long, value_name = "TEAM", value_parser = parse_name, add = ArgValueCandidates::new(completions::teams))]
        team: UserId,
        /// The human it answers to; the CLI's human when not given.
        #[arg(long, value_name = "HUMAN", value_parser = parse_name)]
        owner: Option<UserId>,
        /// What the board is for, up to 4000 characters.
        #[arg(long, value_name = "TEXT")]
        description: Option<String>,
        /// A rule of its review policy, once per aspect: `ASPECT=ant:NAME`, `ASPECT=human:NAME`, or `ASPECT=team:NAME`
        /// for the ant under the team with the fewest open reviews, other than the author. A task waiting on review
        /// gets a review task of each rule.
        #[arg(long = "review", value_name = "ASPECT=WHO", value_parser = tasks::parse_review)]
        reviews: Vec<ReviewRule>,
    },
    /// Change the title, the team, the owner, the description or the review policy of a board; what is not given
    /// stays.
    Set {
        /// The board's prefix.
        prefix: BoardPrefix,
        /// One line of up to 200 characters.
        #[arg(long, value_name = "TEXT")]
        title: Option<String>,
        /// The team it belongs to.
        #[arg(long, value_name = "TEAM", value_parser = parse_name, add = ArgValueCandidates::new(completions::teams))]
        team: Option<UserId>,
        /// The human it answers to.
        #[arg(long, value_name = "HUMAN", value_parser = parse_name)]
        owner: Option<UserId>,
        /// What the board is for, up to 4000 characters.
        #[arg(long, value_name = "TEXT", conflicts_with = "no_description")]
        description: Option<String>,
        /// Leave the board without a description.
        #[arg(long)]
        no_description: bool,
        /// Its review policy, replacing the one it has: a rule per aspect, as `create --review` takes.
        #[arg(long = "review", value_name = "ASPECT=WHO", value_parser = tasks::parse_review, conflicts_with = "no_reviews")]
        reviews: Vec<ReviewRule>,
        /// Leave the board without a review policy: a wait on review is then refused.
        #[arg(long)]
        no_reviews: bool,
    },
    /// Pause a board: no new attempt starts on its tasks, the keeper refusing each from the first asked after the pause
    /// and the queue offering them to no daemon within a minute; attempts already live go on to their end, their fired
    /// waits taken up.
    Pause {
        /// The board's prefix.
        prefix: BoardPrefix,
    },
    /// Resume a paused board: its ready tasks are due again within a minute.
    Resume {
        /// The board's prefix.
        prefix: BoardPrefix,
    },
    /// List the boards: prefix, title, team, owner, how many of their tasks are open and ready, and who paused one
    /// paused.
    List {
        /// One JSON object per board.
        #[arg(long)]
        json: bool,
    },
    /// Show a board: each member of its team with the tasks in its hand, their state, what each waits on and for how
    /// long; then the ready tasks nobody holds, the stalled tasks and the idle members.
    Show {
        /// The board's prefix.
        prefix: BoardPrefix,
        /// One JSON object: the board, its team's `lead`, `members` with the tasks `in_hand`, `triage`,
        /// `unassigned`, `stalled` and `idle`.
        #[arg(long)]
        json: bool,
        /// Follow the board until Ctrl-C, read again every 5 s: on a terminal, drawn again in place as it changes and
        /// every minute; otherwise, and with --json, printed again each time it changes.
        #[arg(long, short)]
        follow: bool,
    },
}

pub(crate) async fn run(nats: &Nats<'_>, command: BoardCommand) -> Result<()> {
    if let BoardCommand::Show { prefix, json, follow: true } = command {
        return follow(nats, &prefix, json).await;
    }
    for line in exec(nats, command).await? {
        println!("{line}");
    }
    Ok(())
}

/// The boards, as `ants board list` prints them: a row each, or with `json` a record each.
async fn list(stores: &Stores, json: bool, now: chrono::DateTime<Utc>) -> Result<Vec<String>> {
    let (boards, read) = tasks::read_all(stores).await?;
    if json {
        return boards.iter().map(|b| Ok(serde_json::to_string(b)?)).collect();
    }
    if boards.is_empty() {
        return Ok(vec!["no boards".to_owned()]);
    }
    let ready = read.set.ready(now);
    let mut rows = vec![["BOARD", "TITLE", "TEAM", "OWNER", "OPEN", "READY", "PAUSED"].map(str::to_owned).to_vec()];
    for board in &boards {
        let on = |t: &ants_proto::Task| t.id.board() == board.prefix;
        let open = read.set.tasks().filter(|t| on(t) && !t.state.is_closed()).count();
        rows.push(vec![
            board.prefix.to_string(),
            crate::text::excerpt(&board.title, 40),
            board.team.to_string(),
            board.owner.to_string(),
            open.to_string(),
            ready.iter().filter(|t| on(t)).count().to_string(),
            board.paused.as_ref().map_or_else(
                || "-".to_owned(),
                |p| format!("by {} for {}", p.by, crate::text::short(crate::text::since(p.at, now))),
            ),
        ]);
    }
    Ok(vec![crate::text::columns(&rows)])
}

/// What `command` prints, a line each.
pub(crate) async fn exec(nats: &Nats<'_>, command: BoardCommand) -> Result<Vec<String>> {
    let (_client, js) = nats.connect("ants-cli").await?;
    let stores = Stores::open(&js, nats.domain).await?;
    let now = Utc::now();
    match command {
        BoardCommand::List { json } => list(&stores, json, now).await,
        BoardCommand::Show { prefix, json, follow: _ } => {
            let view = view(&stores, &prefix, now).await?;
            if json {
                return Ok(vec![serde_json::to_string(&view)?]);
            }
            Ok(vec![view.text(now)])
        }
        BoardCommand::Create { prefix, title, team, owner, description, reviews } => {
            must_be_human(nats)?;
            let owner = match owner {
                Some(owner) => owner,
                None => nats.me.id.clone(),
            };
            let board = Board {
                prefix,
                title,
                description,
                team,
                owner,
                created_by: nats.me.id.clone(),
                created_at: now,
                paused: None,
                reviews,
            };
            check(nats, &js, &stores, &board).await?;
            let value = serde_json::to_vec(&board)?;
            if !stores.boards.create(board.prefix.as_str(), value).await.context("writing the board")? {
                bail!(
                    "a board {0} exists already: `ants board show {0}` shows it, `ants board set {0}` changes it",
                    board.prefix
                );
            }
            Ok(vec![format!("created {}", describe(&board))])
        }
        BoardCommand::Set { prefix, title, team, owner, description, no_description, reviews, no_reviews } => {
            must_be_human(nats)?;
            let unchanged = title.is_none() && team.is_none() && owner.is_none() && description.is_none();
            if unchanged && !no_description && reviews.is_empty() && !no_reviews {
                bail!(
                    "nothing to change: give --title, --team, --owner, --description, --no-description, --review or \
                     --no-reviews"
                );
            }
            for _ in 0..TRIES {
                let (mut board, last) = read_last(&stores, &prefix).await?;
                board.title = title.clone().unwrap_or(board.title);
                board.team = team.clone().unwrap_or(board.team);
                board.owner = owner.clone().unwrap_or(board.owner);
                if description.is_some() || no_description {
                    board.description.clone_from(&description);
                }
                if !reviews.is_empty() || no_reviews {
                    board.reviews.clone_from(&reviews);
                }
                check(nats, &js, &stores, &board).await?;
                let value = serde_json::to_vec(&board)?;
                if stores.boards.update(prefix.as_str(), value, last).await.context("writing the board")? {
                    return Ok(vec![describe(&board)]);
                }
            }
            bail!("board {prefix} kept changing meanwhile; try again")
        }
        BoardCommand::Pause { prefix } => pause_or_resume(nats, &stores, prefix, true, now).await,
        BoardCommand::Resume { prefix } => pause_or_resume(nats, &stores, prefix, false, now).await,
    }
}

/// Board `prefix` as `ants board show` prints it at `now`.
async fn view(stores: &Stores, prefix: &BoardPrefix, now: chrono::DateTime<Utc>) -> Result<BoardView> {
    let Some(board) = stores.board(prefix).await? else {
        bail!(tasks::refusal(&TaskRefusal::NoSuchBoard { board: prefix.clone() }))
    };
    let (_, read) = tasks::read_all(stores).await?;
    Ok(BoardView::of(&board, &read.set, &directory(stores).await?, now))
}

/// Follow board `prefix` until interrupted, read every [`FOLLOW_EVERY`]: on a terminal, drawn again in place as it
/// changes and every [`REDRAW_EVERY`]; otherwise, or as JSON (`json`), printed again as it changes, a read that fails
/// said on stderr and tried again.
async fn follow(nats: &Nats<'_>, prefix: &BoardPrefix, json: bool) -> Result<()> {
    use std::io::{IsTerminal as _, Write as _};

    let (_client, js) = nats.connect("ants-cli").await?;
    let stores = Stores::open(&js, nats.domain).await?;
    let terminal = !json && std::io::stdout().is_terminal();
    let mut last: Option<(BoardView, chrono::DateTime<Utc>)> = None;
    let mut every = tokio::time::interval(FOLLOW_EVERY);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        let now = Utc::now();
        let view = match view(&stores, prefix, now).await {
            Ok(view) => view,
            Err(e) if last.is_none() => return Err(e),
            Err(e) => {
                eprintln!("reading board {prefix} again: {e:#}");
                continue;
            }
        };
        let changed = last.as_ref().is_none_or(|(shown, _)| *shown != view);
        let stale = last.as_ref().is_some_and(|(_, at)| now - *at >= REDRAW_EVERY);
        if !changed && !(terminal && stale) {
            continue;
        }
        let mut out = std::io::stdout().lock();
        if json {
            writeln!(out, "{}", serde_json::to_string(&view)?)?;
        } else if terminal {
            // Home, then clear the screen: the board drawn again in place.
            writeln!(out, "\u{1b}[H\u{1b}[2J{}", view.text(now))?;
        } else {
            let at = now.with_timezone(&chrono::Local).format("%H:%M:%S");
            let rule = if last.is_some() { "\n" } else { "" };
            writeln!(out, "{rule}-- board {prefix} at {at}\n{}", view.text(now))?;
        }
        out.flush()?;
        last = Some((view, now));
    }
}

/// Pause board `prefix` (`pause`) or resume it, by the CLI's human, saying what that does.
async fn pause_or_resume(
    nats: &Nats<'_>,
    stores: &Stores,
    prefix: BoardPrefix,
    pause: bool,
    now: chrono::DateTime<Utc>,
) -> Result<Vec<String>> {
    must_be_human(nats)?;
    if !pause {
        write_pause(stores, &prefix, |board| match board.paused.take() {
            Some(_) => Ok(()),
            None => bail!("board {prefix} is not paused"),
        })
        .await?;
        return Ok(vec![format!("resumed board {prefix}: its ready tasks are due again within a minute")]);
    }
    let me = nats.me.id.clone();
    write_pause(stores, &prefix, |board| {
        if let Some(pause) = &board.paused {
            bail!("board {prefix} is paused already, by {} since {}", pause.by, pause.at.to_rfc3339());
        }
        board.paused = Some(BoardPause { by: me.clone(), at: now });
        Ok(())
    })
    .await?;
    Ok(vec![format!(
        "paused board {prefix}: no new attempt starts on it (the keeper refuses each from now, the queue offers none \
         within a minute); live attempts go on"
    )])
}

/// Board `prefix` as written, with the sequence of its last write.
async fn read_last(stores: &Stores, prefix: &BoardPrefix) -> Result<(Board, u64)> {
    let (found, last) = stores.boards.lookup_last(prefix.as_str()).await.context("reading the board")?;
    let Lookup::Value(value) = found else {
        bail!(tasks::refusal(&TaskRefusal::NoSuchBoard { board: prefix.clone() }))
    };
    let board = serde_json::from_slice(&value).with_context(|| {
        format!("board {prefix} is no board this ants reads; `ants board create` cannot replace it")
    })?;
    Ok((board, last))
}

/// Pause or resume board `prefix` by `edit`, writing it by compare-and-set, read and edited again while another
/// writer changes it meanwhile.
async fn write_pause(
    stores: &Stores,
    prefix: &BoardPrefix,
    mut edit: impl FnMut(&mut Board) -> Result<()>,
) -> Result<()> {
    for _ in 0..TRIES {
        let (mut board, last) = read_last(stores, prefix).await?;
        edit(&mut board)?;
        let value = serde_json::to_vec(&board)?;
        if stores.boards.update(prefix.as_str(), value, last).await.context("writing the board")? {
            return Ok(());
        }
    }
    bail!("board {prefix} kept changing meanwhile; try again")
}

/// Refuse the credentials of an ant: only humans write the boards.
fn must_be_human(nats: &Nats<'_>) -> Result<()> {
    nats.me.must_be_human("writing a board")
}

/// Check `board` before it is written: in bounds, its team a team of the bus and its owner a human of the bus.
async fn check(nats: &Nats<'_>, js: &async_nats::jetstream::Context, stores: &Stores, board: &Board) -> Result<()> {
    board.check(board.prefix.as_str())?;
    if !directory(stores).await?.is_team(&board.team) {
        bail!("no team {0}: `ants team list` lists the teams, `ants team create {0}` makes it", board.team);
    }
    let humans = humans::load(js, &nats.me).await;
    if !humans.contains(&board.owner) {
        bail!("no human {} on the bus: a board's owner is a human, who signed in once (`ants login`)", board.owner);
    }
    let directory = directory(stores).await?;
    for rule in &board.reviews {
        let known = match &rule.by {
            Assignee::Ant { ant } => stores.is_ant(ant).await?,
            Assignee::Team { team } => directory.is_team(team),
            Assignee::Human { human } => humans.contains(human),
        };
        if !known {
            bail!("the review of {} names {}, which the bus does not know", rule.aspect, rule.by);
        }
    }
    Ok(())
}

/// The team directory of `stores`, empty when the bus keeps none.
async fn directory(stores: &Stores) -> Result<TeamDirectory> {
    Ok(crate::teams::read(&stores.teams).await?.unwrap_or_default())
}

/// A board in a line, as a change prints it.
fn describe(board: &Board) -> String {
    let reviews = match board.reviews.as_slice() {
        [] => String::new(),
        rules => format!("; reviews {}", tasks::reviews_text(rules)),
    };
    format!("board {}: {}; team {}, owner {}{reviews}", board.prefix, board.title, board.team, board.owner)
}
