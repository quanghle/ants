//! Shared clap values for colony.
use ants_proto::*;
use clap::Subcommand;
use std::path::PathBuf;

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum ColonyCommand {
    /// List the colonies of the config file's `[colonies]` this person belongs to: the active one marked `*`, its
    /// name, server, the human and role of its credentials and the bus account that signed them.
    List {
        /// One JSON object per colony.
        #[arg(long)]
        json: bool,
    },
    /// Make a colony the default one: set `[cli]` `colony` in the config file, leaving its comments. `--colony` and
    /// `ANTS_COLONY` still override it for one command.
    Use {
        /// A colony `ants colony list` shows.
        #[arg(value_parser = crate::cmd::colony_name)]
        name: String,
    },
    /// Define a colony in the config file's `[colonies]`, leaving its comments: the server and the credentials of this
    /// person in it, which must be a human's own, not web credentials.
    Add {
        /// The local name of the colony: lowercase letters, digits, - and _.
        #[arg(value_parser = crate::cmd::colony_name)]
        name: String,
        /// The colony's NATS server: nats://, tls://, ws:// or wss://.
        #[arg(long, value_name = "URL")]
        nats: String,
        /// The credentials of this person in the colony (`ants login --colony` writes them).
        #[arg(long, value_name = "FILE")]
        creds: PathBuf,
        /// The JetStream domain of the colony's hub, if it runs one.
        #[arg(long)]
        js_domain: Option<JsDomain>,
        /// Where `ants-server auth`, `ants-server signer` and `ants doctor` look for the colony's keys without `--dir`.
        #[arg(long, value_name = "DIR")]
        auth_dir: Option<PathBuf>,
        /// The daemon config of the colony on this machine, which `ants doctor` reads without `--config`.
        #[arg(long, value_name = "FILE")]
        config: Option<PathBuf>,
        /// Also make it the default colony.
        #[arg(long = "use")]
        use_it: bool,
    },
    /// Remove a colony from the config file's `[colonies]`, and `[cli]` `colony` when it names it. The credentials
    /// files stay.
    Remove {
        #[arg(value_parser = crate::cmd::colony_name)]
        name: String,
    },
    /// Change the colony's settings, which hold for every ant, and print them as stored. Needs a human's credentials.
    Set {
        /// Whether the task attempts of every ant need a trail: `optional` exempts them all, whatever each ant's own
        /// `trails` key says; `required`, the default, leaves the rule to each ant's key and each task's flag.
        #[arg(long, value_name = "RULE", value_parser = crate::cmd::trail_rule())]
        trails: Option<TrailRule>,
        /// The ant that navigates every trail run, choosing where a run goes at its forks, working its freehand places
        /// and deciding the route changes its trail puts to a navigator, in place of each run's conductor; `none`, the
        /// default, leaves each run to its conductor.
        #[arg(long, value_name = "ANT", value_parser = crate::cmd::navigator_setting)]
        navigator: Option<NavigatorSetting>,
        /// Print the settings as one JSON object, `{"settings": {…}}`, as `ants colony --json` does first.
        #[arg(long)]
        json: bool,
    },
}

impl ColonyCommand {
    /// Whether the command works on the config file alone, with no connection (`profiles`).
    pub fn is_local(&self) -> bool {
        !matches!(self, Self::Set { .. })
    }
}

/// What `--navigator` sets: an ant, or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NavigatorSetting(pub Option<UserId>);
