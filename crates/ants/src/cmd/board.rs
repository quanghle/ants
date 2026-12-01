//! `ants board`: create, change, pause, resume, list and show the boards, a board's entry in `ants_boards` written by
//! a human by compare-and-set; `show` prints who on the board's team is on what
//! ([`crate::tasks::board::BoardView`]).

use ants_daemon::records::direct_kv::Lookup;
use ants_daemon::tasks::Stores;
use ants_proto::{Board, BoardPause, BoardPrefix, TaskRefusal, TeamDirectory, UserId};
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

// TODO(ants-rb3tm.13): the board live in `ants board show --watch` and in ants chat. TODO(ants-rb3tm.16): a page
// docs/tasks.md the help of these commands names.
#[derive(Subcommand, Debug)]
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
    },
    /// Change the title, the team, the owner or the description of a board; what is not given stays.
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
        /// One JSON object: the board, its team's `lead`, `members` with the tasks `in_hand`, `unassigned`, `stalled`
        /// and `idle`.
        #[arg(long)]
        json: bool,
    },
}

pub(crate) async fn run(nats: &Nats<'_>, command: BoardCommand) -> Result<()> {
    for line in exec(nats, command).await? {
        println!("{line}");
    }
    Ok(())
}

/// What `command` prints, a line each.
pub(crate) async fn exec(nats: &Nats<'_>, command: BoardCommand) -> Result<Vec<String>> {
    let (_client, js) = nats.connect("ants-cli").await?;
    let stores = Stores::open(&js, nats.domain).await?;
    let now = Utc::now();
    match command {
        BoardCommand::List { json } => {
            let (boards, read) = tasks::read_all(&stores).await?;
            if json {
                return boards.iter().map(|b| Ok(serde_json::to_string(b)?)).collect();
            }
            if boards.is_empty() {
                return Ok(vec!["no boards".to_owned()]);
            }
            let ready = read.set.ready(now);
            let mut rows =
                vec![["BOARD", "TITLE", "TEAM", "OWNER", "OPEN", "READY", "PAUSED"].map(str::to_owned).to_vec()];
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
        BoardCommand::Show { prefix, json } => {
            let Some(board) = stores.board(&prefix).await? else {
                bail!(tasks::refusal(&TaskRefusal::NoSuchBoard { board: prefix }))
            };
            let (_, read) = tasks::read_all(&stores).await?;
            let view = BoardView::of(&board, &read.set, &directory(&stores).await?, now);
            if json {
                return Ok(vec![serde_json::to_string(&view)?]);
            }
            Ok(vec![view.text(now)])
        }
        BoardCommand::Create { prefix, title, team, owner, description } => {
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
        BoardCommand::Set { prefix, title, team, owner, description, no_description } => {
            must_be_human(nats)?;
            if title.is_none() && team.is_none() && owner.is_none() && description.is_none() && !no_description {
                bail!("nothing to change: give --title, --team, --owner, --description or --no-description");
            }
            for _ in 0..TRIES {
                let (mut board, last) = read_last(&stores, &prefix).await?;
                board.title = title.clone().unwrap_or(board.title);
                board.team = team.clone().unwrap_or(board.team);
                board.owner = owner.clone().unwrap_or(board.owner);
                if description.is_some() || no_description {
                    board.description.clone_from(&description);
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
    if !humans::load(js, &nats.me).await.contains(&board.owner) {
        bail!("no human {} on the bus: a board's owner is a human, who signed in once (`ants login`)", board.owner);
    }
    Ok(())
}

/// The team directory of `stores`, empty when the bus keeps none.
async fn directory(stores: &Stores) -> Result<TeamDirectory> {
    Ok(crate::teams::read(&stores.teams).await?.unwrap_or_default())
}

/// A board in a line, as a change prints it.
fn describe(board: &Board) -> String {
    format!("board {}: {}; team {}, owner {}", board.prefix, board.title, board.team, board.owner)
}
