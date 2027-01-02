//! Shared clap values for assistant.
use ants_proto::*;
use clap::Subcommand;
use std::{path::PathBuf, time::Duration};

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum AssistantCommand {
    /// Create the human's dedicated assistant ant and designate it, in one step: its credentials naming the human
    /// (`ants-server auth user ANT --assistant-of HUMAN`), an [[ant]] working in its own home with an assistant's whoami and
    /// no fetch or execute rules, and the grant; then reload the daemon. Needs the bus's account key; run again,
    /// it keeps what is in place and completes the rest.
    #[expect(rustdoc::broken_intra_doc_links, reason = "clap help text: brackets name config tables")]
    Enable(Box<EnableArgs>),
    /// Withdraw the human's assistant, ending any enrollment as a device, and offer to retire the dedicated one
    /// `enable` created: unlist it, revoke its credentials and remove their file, keeping its home.
    Disable(DisableArgs),
    /// Designate ANT as the human's assistant, in place of any other. Refused for an ant added from a template; a
    /// warning for one with a workdir other than its home or tools allowed without asking. ANT acts for the human only while its
    /// credentials also name the human (`ants-server auth user ANT --assistant-of HUMAN`).
    Set {
        #[arg(value_name = "ANT")]
        ant: UserId,
    },
    /// Withdraw the human's assistant, at once for every reader.
    Clear,
    /// Show the assistant of HUMAN, by default the CLI's human, if its grant verifies, and whether it is enrolled as a
    /// device of the human.
    Show {
        #[arg(value_name = "HUMAN")]
        human: Option<UserId>,
        /// One JSON object: `human`, `assistant` (null for none), `verified`, and of a grant that verifies
        /// `issued_at`, `device` and `sealing`, else `refused` saying why when it is refused.
        #[arg(long)]
        json: bool,
    },
    /// Enroll the human's assistant as one of its devices (`on`), so messages sealed for the human are sealed for it
    /// too and it seals those it sends for the human, or end that (`off`). Off unless enrolled; `clear` ends it too.
    #[command(subcommand)]
    Seal(SealCommand),
    /// Print the encryption key ANT, an ant of this machine's config file, is enrolled with, making it if it has none:
    /// for `ants assistant seal on --key` on the human's machine. Its seed waits beside its credentials, as `ANT.xk`.
    Key {
        #[arg(value_name = "ANT")]
        ant: UserId,
    },
    /// List the decisions the human's assistant made for the human on pending tool requests, held until the human
    /// confirms them; or answer the one on ACT (`ANT/ID`, as `ants tools` writes a request): confirm it, so it takes
    /// effect as the human's, or drop it with `--deny`. Signed by the human's device.
    Confirm {
        #[arg(value_name = "ACT")]
        act: Option<String>,
        /// Drop the decision instead.
        #[arg(long, requires = "act")]
        deny: bool,
        /// Without ACT, one JSON object per act waiting: `act` (as ACT takes it), `kind` (`order` or `decision`),
        /// `assistant`, `expires_at`, and the order's `ant` and `op` or the decision's `verdict`, `tool_kind` and
        /// `title`.
        #[arg(long, conflicts_with = "act")]
        json: bool,
    },
    /// Show the human's pre-allow rules, or add RULES: a decision of the assistant on a tool request a rule covers takes
    /// effect unconfirmed, unless it allows always. A rule is `ANT/RULE` or `*/RULE` for every ant, RULE an allow rule
    /// (`execute:cargo test*`, `read:/work/*`; paths absolute). Signed by the human's device, for the assistant now
    /// designated.
    Allow {
        #[arg(value_name = "RULE")]
        rules: Vec<String>,
        /// Remove RULES instead.
        #[arg(long, requires = "rules")]
        remove: bool,
        /// Remove every rule.
        #[arg(long, conflicts_with_all = ["rules", "remove"])]
        clear: bool,
        /// Without RULES, one JSON object: `human`, the `assistant` the rules are for (null for none), whether they
        /// `stand`, and the `rules`.
        #[arg(long, conflicts_with_all = ["rules", "clear"])]
        json: bool,
    },
}

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub enum SealCommand {
    /// Enroll the assistant, with the key of the assistant on this machine, made if it has none, unless `--key`.
    On {
        /// The encryption key `ants assistant key ANT` printed on the machine running the assistant.
        #[arg(long, value_name = "KEY")]
        key: Option<ants_proto::DeviceKey>,
    },
    /// End the enrollment: nothing is sealed for the assistant any more, and it opens nothing.
    Off,
}

#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct EnableArgs {
    /// The assistant ant (default: <human>-assistant).
    #[arg(long, value_name = "NAME")]
    pub name: Option<UserId>,
    /// Create the assistant on MACHINE by admin order instead of here: its daemon has `ants-server signer` sign the
    /// assistant's credentials and lists it with the settings given, paths being MACHINE's. Needs a human device's
    /// admin credentials, and `ants-server signer` running.
    #[arg(long = "on", value_name = "MACHINE", conflicts_with_all = ["config", "dir", "out", "store_key"])]
    pub on: Option<Machine>,
    /// With --on: how long to wait for the daemon's outcome (a duration such as 90s, 10m or 1h).
    #[arg(long, value_name = "DURATION", default_value = "3m", value_parser = ants_proto::duration::parse)]
    pub wait: Duration,
    /// Config file to list the ant in (default: active colony config, else ~/.ants/config.toml).
    #[arg(long, env = "ANTS_CONFIG")]
    pub config: Option<PathBuf>,
    /// Auth directory holding the account key, which signs the ant's credentials (default: ~/.config/ants/auth).
    #[arg(long, env = "ANTS_AUTH_DIR")]
    pub dir: Option<PathBuf>,
    /// Where to write the ant's credentials (default: the `creds` of its entry, else <dir>/<name>.creds).
    #[arg(long)]
    pub out: Option<PathBuf>,
    /// Keep the ant's NKey seed in the OS credential store, never in a file: the credentials name the stored key.
    #[arg(long)]
    pub store_key: bool,
    /// The ant's own files, also its workdir (default: ~/.ants/agents/<name>).
    #[arg(long)]
    pub home: Option<PathBuf>,
    /// Role instructions in place of the assistant's default ones (shown in the colony, prepended to every prompt).
    #[arg(long)]
    pub whoami: Option<String>,
    /// Agent harness: built in (`copilot`, `claude`, `codex`, `antigravity`) or a name the config file defines under
    /// `[harnesses.NAME]` (default: the config file's top-level `harness`; with none, required).
    #[arg(long)]
    pub harness: Option<String>,
    /// Model ID advertised by the harness. Omitted: keep the harness default.
    #[arg(long)]
    pub model: Option<String>,
    /// Reasoning effort value advertised by the selected model.
    #[arg(long)]
    pub reasoning_effort: Option<String>,
    /// Provider-native context: Copilot default/long_context, Claude default/1m.
    #[arg(long)]
    pub context: Option<String>,
    /// Let the ant run tool requests matching RULE without asking, besides `read`, `search` and `think` within its
    /// home (repeatable). `fetch`, `execute` and `*` rules widen what can steer an ant holding the human's
    /// privileges.
    #[arg(long = "allow", value_name = "RULE")]
    pub allow: Vec<String>,
}
#[derive(clap::Args, Debug, Clone, PartialEq, Eq)]
pub struct DisableArgs {
    /// Also retire the dedicated assistant `ants assistant enable` created: unlist it from the config file, revoke
    /// its credentials and remove their file and any encryption key seed beside it, keeping its home. Asked on a
    /// terminal otherwise.
    #[arg(long)]
    pub retire: bool,
    /// The dedicated assistant to retire (default: the one the grant names, else <human>-assistant).
    #[arg(long, value_name = "NAME")]
    pub name: Option<UserId>,
    /// Config file listing the ant (default: active colony config, else ~/.ants/config.toml).
    #[arg(long, env = "ANTS_CONFIG")]
    pub config: Option<PathBuf>,
    /// Auth directory holding the account key, where the ant's credentials are revoked (default:
    /// ~/.config/ants/auth). Without the account key there, the revocation to run where it is gets printed.
    #[arg(long, env = "ANTS_AUTH_DIR")]
    pub dir: Option<PathBuf>,
    /// With --retire: only record the revocation and write server.conf; push later with `ants-server auth push`.
    #[arg(long)]
    pub no_push: bool,
}

impl EnableArgs {
    pub fn sets_any(&self) -> bool {
        self.home.is_some()
            || self.whoami.is_some()
            || self.harness.is_some()
            || self.model.is_some()
            || self.reasoning_effort.is_some()
            || self.context.is_some()
            || !self.allow.is_empty()
    }
}
