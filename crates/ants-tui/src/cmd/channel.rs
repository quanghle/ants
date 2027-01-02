//! Shared clap values for channel.
use ants_proto::*;
use anyhow::Result;
use clap::Subcommand;

#[derive(Subcommand, Debug)]
pub enum ChannelCommand {
    /// Create a channel; fails when the channel exists.
    Create {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
        /// Member, an ant or a human (repeatable, or comma-separated).
        #[arg(long = "member", value_name = "USER", value_delimiter = ',', value_parser = crate::channel::parse_ant)]
        members: Vec<UserId>,
        /// Ant that triages the posts of humans that @mention nobody (default: `messenger`).
        #[arg(long, value_parser = crate::channel::parse_ant)]
        messenger: Option<UserId>,
        /// Ant that owns the channel: it changes the members and the messenger through `ants-server channel serve`.
        #[arg(long, value_name = "ANT", value_parser = crate::channel::parse_ant)]
        owner: Option<UserId>,
        /// What the channel is for, up to 1000 characters: each member ant's session on a thread of the channel
        /// starts with it.
        #[arg(long, value_name = "TEXT")]
        description: Option<String>,
    },
    /// Replace the members, the messenger, the owner or the description of a channel; what is not given stays.
    Set {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
        /// Member, an ant or a human (repeatable, or comma-separated): together, the new members.
        #[arg(long = "member", value_name = "USER", value_delimiter = ',', value_parser = crate::channel::parse_ant)]
        members: Option<Vec<UserId>>,
        /// Ant that triages the posts of humans that @mention nobody.
        #[arg(long, value_parser = crate::channel::parse_ant, conflicts_with = "default_messenger")]
        messenger: Option<UserId>,
        /// Hand triage back to `system-messenger` (triage stays on).
        #[arg(long)]
        default_messenger: bool,
        /// Ant that owns the channel: it changes the members and the messenger through `ants-server channel serve`.
        #[arg(long, value_name = "ANT", value_parser = crate::channel::parse_ant, conflicts_with = "no_owner")]
        owner: Option<UserId>,
        /// Leave the channel without an owner.
        #[arg(long)]
        no_owner: bool,
        /// What the channel is for, up to 1000 characters: sessions started from then on take it in, while running
        /// ones keep the one they started with.
        #[arg(long, value_name = "TEXT", conflicts_with = "no_description")]
        description: Option<String>,
        /// Leave the channel without a description.
        #[arg(long)]
        no_description: bool,
    },
    /// Add members, ants or humans, to a channel. An @mention of a human member puts a notice in the human's inbox.
    Add {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
        /// Ants or humans: `dev-a` or `@dev-a`.
        #[arg(required = true, num_args = 1.., value_name = "USER", value_parser = crate::channel::parse_ant)]
        users: Vec<UserId>,
    },
    /// Remove members from a channel.
    Remove {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
        /// Ants or humans: `dev-a` or `@dev-a`.
        #[arg(required = true, num_args = 1.., value_name = "USER", value_parser = crate::channel::parse_ant)]
        users: Vec<UserId>,
    },
    /// List the channels with the members, the messenger and the owner of each; for a human member of any, also the
    /// unread posts its notify level of each channel it is a member of counts (by default, those by humans or
    /// @mentioning it), with how many @mention it, and the other unread posts, those on archived threads left out.
    List {
        /// One JSON object per channel: the `ChannelEntry`, with `unread` (`posts`, `mentions`, `other`) where
        /// counted.
        #[arg(long)]
        json: bool,
    },
    /// Show or set which unread posts of a channel count for the CLI's human, on all its devices: `all`, `humans`
    /// (posts by humans and @mentions, the default) or `mentions` (@mentions only). The others show apart and dim.
    Notify {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
        /// The level: `all`, `humans` or `mentions`; without one, show the channel's.
        level: Option<ChannelNotify>,
        /// Show the level as one JSON object: `channel`, `human` and `level`.
        #[arg(long, conflicts_with = "level")]
        json: bool,
    },
    /// Print the posts of a channel kept in the stream, by thread: the post that started each thread, then the
    /// replies on the thread, indented. A human's printed posts are marked read on all its devices. The threads the
    /// human archived (`ants thread archive`) are left out, but for those with a post since; with `auto_archive` set
    /// in the config file's `[cli]`, so are those with no post for that long.
    Read {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
        /// Only this thread: its id, a unique start of one, or `last`.
        #[arg(long, value_name = "THREAD")]
        thread: Option<crate::thread::ThreadPick>,
        /// Only the last this many threads.
        #[arg(long, conflicts_with = "thread")]
        limit: Option<usize>,
        /// Only the threads left out as archived.
        #[arg(long, conflicts_with = "thread")]
        archived: bool,
        /// Print without marking read.
        #[arg(long)]
        peek: bool,
        /// One JSON object per post, in the order printed: the `ChannelPost`, with `by` naming its author as the
        /// text does.
        #[arg(long)]
        json: bool,
    },
    /// Delete a channel. The posts to the channel stay in the stream.
    Delete {
        /// The channel: `ops` or `'#ops'`.
        #[arg(value_parser = crate::cmd::parse_channel)]
        channel: ChannelId,
    },
    /// Run the channel manager, where no ant runs (on the hub, say), with the credentials of
    /// `ants-server auth channel-manager` as --creds: it applies the changes owners ask for, refuses the others, and posts
    /// each change in its channel.
    Serve {
        #[command(flatten)]
        upgrade: crate::cmd::channel::UpgradeArgs,
    },
}

impl ChannelCommand {
    /// The channel `create`, `set`, `add`, `remove` or `delete` names and what it does to it, or why it does nothing;
    /// none for the other subcommands. ants chat's `/channel` reads its words into these too.
    pub fn managed(&self) -> Option<Result<(ChannelId, crate::channel::Manage)>> {
        use crate::channel::{Change, Manage};
        let managed = match self {
            Self::Create { channel, members, messenger, owner, description } => {
                let change = Change {
                    add: members.clone(),
                    messenger: Some(messenger.clone()),
                    owner: Some(owner.clone()),
                    description: Some(description.clone()),
                    ..Change::default()
                };
                (channel, Manage::Create(change))
            }
            Self::Set {
                channel,
                members,
                messenger,
                default_messenger,
                owner,
                no_owner,
                description,
                no_description,
            } => {
                let change = Change {
                    members: members.clone(),
                    messenger: (messenger.is_some() || *default_messenger).then(|| messenger.clone()),
                    owner: (owner.is_some() || *no_owner).then(|| owner.clone()),
                    description: (description.is_some() || *no_description).then(|| description.clone()),
                    ..Change::default()
                };
                if change.is_empty() {
                    return Some(Err(anyhow::anyhow!(
                        "nothing to change: give --member, --messenger, --default-messenger, --owner, --no-owner, \
                         --description or --no-description"
                    )));
                }
                (channel, Manage::Change(change))
            }
            Self::Add { channel, users } => {
                (channel, Manage::Change(Change { add: users.clone(), ..Change::default() }))
            }
            Self::Remove { channel, users } => {
                (channel, Manage::Change(Change { remove: users.clone(), ..Change::default() }))
            }
            Self::Delete { channel } => (channel, Manage::Delete),
            Self::List { .. } | Self::Notify { .. } | Self::Read { .. } | Self::Serve { .. } => return None,
        };
        Some(Ok((managed.0.clone(), managed.1)))
    }
}

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct UpgradeArgs {
    /// Check this often whether the ants executable was replaced (as by `cargo install`) and, once the new one is in
    /// place, exit with status 75 for the service manager to start it (a duration such as 30s or 5m; 0 never checks).
    #[arg(long, value_name = "DURATION", env = "ANTS_UPGRADE_CHECK", default_value = "30s",
          value_parser = ants_proto::duration::parse)]
    pub upgrade_check: std::time::Duration,
}
