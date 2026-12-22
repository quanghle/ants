//! `ants board`: create, change, pause, resume, list and show the boards, a board's entry in `ants_boards` written by
//! a human by compare-and-set; `show` prints who on the board's team is on what
//! ([`crate::tasks::board::BoardView`]) and `blockers` the blocked work of the boards ([`ants_client::blockers`]). Naming a board's channel adds the ants under its team to the channel.

use ants_daemon::records::direct_kv::Lookup;
use ants_daemon::tasks::Stores;
use ants_proto::{Assignee, Board, BoardPause, BoardPrefix, ChannelId, ReviewRule, TaskRefusal, TeamDirectory, UserId};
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
        /// One review rule per aspect. Use ASPECT=ant:NAME, ASPECT=human:NAME or ASPECT=team:NAME.
        /// Append a named alternate for an author conflict with a comma, as in architecture=ant:impa,ant:zelda.
        /// Team rules choose an eligible team member with the fewest open reviews.
        #[arg(long = "review", value_name = "ASPECT=WHO", value_parser = tasks::parse_review)]
        reviews: Vec<ReviewRule>,
        /// The channel where the threads of its tasks start, which has to exist; the ants under the team are added to
        /// it.
        #[arg(long, value_name = "CHANNEL", add = ArgValueCandidates::new(completions::channels))]
        channel: Option<ChannelId>,
    },
    /// Change the title, the team, the owner, the description, the review policy or the channel of a board; what is
    /// not given stays. A thread a task started keeps its channel.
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
        /// The channel where the threads of its tasks start from now, which has to exist; the ants under the team are
        /// added to it.
        #[arg(
            long,
            value_name = "CHANNEL",
            conflicts_with = "no_channel",
            add = ArgValueCandidates::new(completions::channels)
        )]
        channel: Option<ChannelId>,
        /// Leave the board without a channel: the threads of its tasks start from now as an ant's own.
        #[arg(long)]
        no_channel: bool,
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
    /// List the boards: prefix, title, team, owner, channel, how many of their tasks are open and ready, and who paused
    /// one paused.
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
        /// `unassigned`, `stalled`, `idle`, the `blockers` naming its tasks and the `unknown_detectors`.
        #[arg(long)]
        json: bool,
        /// Follow the board until Ctrl-C, read again every 5 s: on a terminal, drawn again in place as it changes and
        /// every minute; otherwise, and with --json, printed again each time it changes.
        #[arg(long, short)]
        follow: bool,
    },
    /// List the blocked work of every board, or of board PREFIX, boards with no lead among them: wait cycles across
    /// boards, workers that cannot take up the tasks they hold or are due, and focus-held tasks related to focused
    /// work, each with its task, owner, cause, elapsed time and next safe action; then the detectors that could not
    /// judge, a read having failed. A runnable correction names `ants milestone scope-add`.
    Blockers {
        /// Only the blockers naming a task of this board.
        prefix: Option<BoardPrefix>,
        /// One JSON object: `blockers`, `unknown_detectors` and the `clock` elapsed times are measured by.
        #[arg(long)]
        json: bool,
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
    let header = ["BOARD", "TITLE", "TEAM", "OWNER", "CHANNEL", "OPEN", "READY", "PAUSED"];
    let mut rows = vec![header.map(str::to_owned).to_vec()];
    for board in &boards {
        let on = |t: &ants_proto::Task| t.id.board() == board.prefix;
        let open = read.set.tasks().filter(|t| on(t) && !t.state.is_closed()).count();
        rows.push(vec![
            board.prefix.to_string(),
            crate::text::excerpt(&board.title, 40),
            board.team.to_string(),
            board.owner.to_string(),
            board.channel.as_ref().map_or_else(|| "-".to_owned(), |c| format!("#{c}")),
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
    let (client, js) = nats.connect("ants-cli").await?;
    let stores = Stores::open(&js, nats.domain).await?;
    let now = Utc::now();
    match command {
        BoardCommand::List { json } => list(&stores, json, now).await,
        BoardCommand::Blockers { prefix, json } => blockers(nats, &client, &js, &stores, prefix.as_ref(), json).await,
        BoardCommand::Show { prefix, json, follow: _ } => {
            let view = view(nats, &client, &js, &stores, &prefix, now).await?;
            if json {
                return Ok(vec![serde_json::to_string(&view)?]);
            }
            Ok(vec![view.text(now)])
        }
        BoardCommand::Create { prefix, title, team, owner, description, reviews, channel } => {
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
                channel,
            };
            check(nats, &js, &stores, &board).await?;
            if let Some(channel) = &board.channel {
                check_channel(&js, channel).await?;
            }
            let value = serde_json::to_vec(&board)?;
            if !stores.boards.create(board.prefix.as_str(), value).await.context("writing the board")? {
                bail!(
                    "a board {0} exists already: `ants board show {0}` shows it, `ants board set {0}` changes it",
                    board.prefix
                );
            }
            let mut lines = vec![format!("created {}", describe(&board))];
            lines.extend(join_team(nats, &js, &stores, &board).await);
            Ok(lines)
        }
        BoardCommand::Set {
            prefix,
            title,
            team,
            owner,
            description,
            no_description,
            reviews,
            no_reviews,
            channel,
            no_channel,
        } => {
            must_be_human(nats)?;
            let unchanged = title.is_none() && team.is_none() && owner.is_none() && description.is_none();
            if unchanged && !no_description && reviews.is_empty() && !no_reviews && channel.is_none() && !no_channel {
                bail!(
                    "nothing to change: give --title, --team, --owner, --description, --no-description, --review, \
                     --no-reviews, --channel or --no-channel"
                );
            }
            if let Some(channel) = &channel {
                check_channel(&js, channel).await?;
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
                if channel.is_some() || no_channel {
                    board.channel.clone_from(&channel);
                }
                check(nats, &js, &stores, &board).await?;
                let value = serde_json::to_vec(&board)?;
                if stores.boards.update(prefix.as_str(), value, last).await.context("writing the board")? {
                    let mut lines = vec![describe(&board)];
                    if channel.is_some() {
                        lines.extend(join_team(nats, &js, &stores, &board).await);
                    }
                    return Ok(lines);
                }
            }
            bail!("board {prefix} kept changing meanwhile; try again")
        }
        BoardCommand::Pause { prefix } => pause_or_resume(nats, &stores, prefix, true, now).await,
        BoardCommand::Resume { prefix } => pause_or_resume(nats, &stores, prefix, false, now).await,
    }
}

/// The blocked work of every board, or of board `prefix`, as `ants board blockers` prints it: lines, or with `json` one
/// object.
async fn blockers(
    nats: &Nats<'_>,
    client: &async_nats::Client,
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    prefix: Option<&BoardPrefix>,
    json: bool,
) -> Result<Vec<String>> {
    let (boards, read) = tasks::read_all(stores).await?;
    let reviews = tasks::review_blockers(nats, client, prefix, None).await;
    let mut found = tasks::blockers(js, nats.domain, stores, &boards, &read, reviews).await;
    if let Some(prefix) = prefix {
        if !boards.iter().any(|b| b.prefix == *prefix) {
            bail!(tasks::refusal(&TaskRefusal::NoSuchBoard { board: prefix.clone() }));
        }
        found = found.of_board(prefix);
    }
    if json {
        return Ok(vec![serde_json::to_string(&found)?]);
    }
    let shown: Vec<_> = found.blockers.iter().collect();
    Ok(tasks::blocker_lines(&shown, &found.unknown_detectors))
}

/// Board `prefix` as `ants board show` prints it at `now`.
async fn view(
    nats: &Nats<'_>,
    client: &async_nats::Client,
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    prefix: &BoardPrefix,
    now: chrono::DateTime<Utc>,
) -> Result<BoardView> {
    let Some(board) = stores.board(prefix).await? else {
        bail!(tasks::refusal(&TaskRefusal::NoSuchBoard { board: prefix.clone() }))
    };
    let (boards, read) = tasks::read_all_with_queue(stores).await?;
    let view = BoardView::of(&board, &read.set, &directory(stores).await?, now);
    let asked = crate::messages::questions::open_for_humans(nats, js).await?.unwrap_or_default();
    let colony = crate::ants::colony::read(js).await.unwrap_or_default();
    let reviews = tasks::review_blockers(nats, client, Some(prefix), None).await;
    let found = tasks::blockers(js, nats.domain, stores, &boards, &read, reviews).await;
    Ok(view
        .with_questions(&read.set, &asked)
        .with_queue(&read.queue)
        .with_caps(&colony, now)
        .with_resumes(&read.set, &colony, now)
        .with_blockers(&found))
}

/// Follow board `prefix` until interrupted, read every [`FOLLOW_EVERY`]: on a terminal, drawn again in place as it
/// changes and every [`REDRAW_EVERY`]; otherwise, or as JSON (`json`), printed again as it changes, a read that fails
/// said on stderr and tried again.
async fn follow(nats: &Nats<'_>, prefix: &BoardPrefix, json: bool) -> Result<()> {
    use std::io::{IsTerminal as _, Write as _};

    let (client, js) = nats.connect("ants-cli").await?;
    let stores = Stores::open(&js, nats.domain).await?;
    let terminal = !json && std::io::stdout().is_terminal();
    let mut last: Option<(BoardView, chrono::DateTime<Utc>)> = None;
    let mut every = tokio::time::interval(FOLLOW_EVERY);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        every.tick().await;
        let now = Utc::now();
        let view = match view(nats, &client, &js, &stores, prefix, now).await {
            Ok(view) => view,
            Err(e) if last.is_none() => return Err(e),
            Err(e) => {
                eprintln!("reading board {prefix} again: {e:#}");
                continue;
            }
        };
        let changed = last.as_ref().is_none_or(|(shown, _)| !shown.same(&view));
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
        for reviewer in std::iter::once(&rule.by).chain(&rule.alternate) {
            let known = match reviewer {
                Assignee::Ant { ant } => stores.is_ant(ant).await?,
                Assignee::Team { team } => directory.is_team(team),
                Assignee::Human { human } => humans.contains(human),
            };
            if !known {
                bail!("the review of {} names {reviewer}, which the bus does not know", rule.aspect);
            }
        }
    }
    Ok(())
}

/// Refuse a board's channel that does not exist.
async fn check_channel(js: &async_nats::jetstream::Context, channel: &ChannelId) -> Result<()> {
    if crate::channel::get(&crate::channel::open(js).await?, channel).await?.is_none() {
        bail!(
            "no channel #{channel}: `ants channel list` lists the channels, `ants channel create {channel}` makes it"
        );
    }
    Ok(())
}

/// Add the ants under the team of `board` to the channel it names, those not members yet: a line saying whom, if any.
/// The board is written by then, so a failure is only warned of: the channel manager adds an ant still missing when
/// the ant starts a task of the board.
async fn join_team(
    nats: &Nats<'_>,
    js: &async_nats::jetstream::Context,
    stores: &Stores,
    board: &Board,
) -> Option<String> {
    let channel = board.channel.as_ref()?;
    let joined = async {
        let kv = crate::channel::open(js).await?;
        let Some(entry) = crate::channel::get(&kv, channel).await? else { return Ok(Vec::new()) };
        let ants = directory(stores).await?.ants_under(&board.team);
        let add: Vec<UserId> = ants.into_iter().filter(|ant| !entry.is_member(ant)).collect();
        if add.is_empty() {
            return Ok(Vec::new());
        }
        let humans = humans::load(js, &nats.me).await;
        let teams = crate::channel::teams(js, nats.domain).await;
        let change = crate::channel::Change { add, ..Default::default() };
        let changed = change.write(js, &kv, channel, &humans, teams.as_ref()).await?;
        for warning in &changed.warnings {
            tracing::warn!("{warning}");
        }
        anyhow::Ok(changed.added)
    };
    match joined.await {
        Ok(added) if added.is_empty() => None,
        Ok(added) => {
            let names = added.iter().map(UserId::as_str).collect::<Vec<_>>().join(", ");
            Some(format!("added to #{channel}, the board's channel: {names}"))
        }
        Err(e) => {
            tracing::warn!(
                "adding the ants of team {} to #{channel}: {e:#}; `ants channel add {channel} ANT…` adds them, or the \
                 channel manager adds each as it starts a task of board {}",
                board.team,
                board.prefix
            );
            None
        }
    }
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
    let channel = board.channel.as_ref().map_or_else(String::new, |c| format!(", channel #{c}"));
    format!("board {}: {}; team {}, owner {}{channel}{reviews}", board.prefix, board.title, board.team, board.owner)
}
