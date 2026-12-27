//! Shared clap values for board.
use ants_proto::*;
use clap::Subcommand;

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum BoardCommand {
    /// Create a board: the tasks of one project, under PREFIX, belonging to a team whose lead triages it, with a human
    /// owner. Fails when a board holds the prefix.
    Create {
        /// The prefix of the board and of its tasks' ids: 1-16 of a-z and 0-9, starting with a letter.
        prefix: BoardPrefix,
        /// One line of up to 200 characters.
        #[arg(long, value_name = "TEXT")]
        title: String,
        /// The team it belongs to: its lead, and the leads above it, manage its tasks.
        #[arg(long, value_name = "TEAM", value_parser = crate::cmd::parse_ant)]
        team: UserId,
        /// The human it answers to; the CLI's human when not given.
        #[arg(long, value_name = "HUMAN", value_parser = crate::cmd::parse_ant)]
        owner: Option<UserId>,
        /// What the board is for, up to 4000 characters.
        #[arg(long, value_name = "TEXT")]
        description: Option<String>,
        /// One review rule per aspect. Use ASPECT=ant:NAME, ASPECT=human:NAME or ASPECT=team:NAME.
        /// Append a named alternate for an author conflict with a comma, as in architecture=ant:impa,ant:zelda.
        /// Team rules choose an eligible team member with the fewest open reviews.
        #[arg(long = "review", value_name = "ASPECT=WHO", value_parser = crate::tasks::parse_review)]
        reviews: Vec<ReviewRule>,
        /// The channel where the threads of its tasks start, which has to exist; the ants under the team are added to
        /// it.
        #[arg(long, value_name = "CHANNEL")]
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
        #[arg(long, value_name = "TEAM", value_parser = crate::cmd::parse_ant)]
        team: Option<UserId>,
        /// The human it answers to.
        #[arg(long, value_name = "HUMAN", value_parser = crate::cmd::parse_ant)]
        owner: Option<UserId>,
        /// What the board is for, up to 4000 characters.
        #[arg(long, value_name = "TEXT", conflicts_with = "no_description")]
        description: Option<String>,
        /// Leave the board without a description.
        #[arg(long)]
        no_description: bool,
        /// Its review policy, replacing the one it has: a rule per aspect, as `create --review` takes.
        #[arg(long = "review", value_name = "ASPECT=WHO", value_parser = crate::tasks::parse_review, conflicts_with = "no_reviews")]
        reviews: Vec<ReviewRule>,
        /// Leave the board without a review policy: a wait on review is then refused.
        #[arg(long)]
        no_reviews: bool,
        /// The channel where the threads of its tasks start from now, which has to exist; the ants under the team are
        /// added to it.
        #[arg(long, value_name = "CHANNEL", conflicts_with = "no_channel")]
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
