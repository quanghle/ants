//! `ants colony`: list the colony and its settings ([`crate::ants::colony::show`]); `ants colony set` changes the
//! settings, one record in `ants_colony_settings` that humans write by compare-and-set and every ant's daemon reads
//! ([`crate::ants::colony::settings`]), as ants chat's `/colony` shows and changes them ([`settings_lines`]).
//!
//! `ants colony list`, `use`, `add` and `remove` work on the colonies a person belongs to, the `[colonies.<name>]`
//! tables of the config file ([`profiles`]): they read and edit the file and never connect.

use std::path::{Path, PathBuf};

use ants_daemon::bus;
use ants_daemon::config::colonies::{self, Activate, Profiles};
use ants_proto::{JsDomain, TrailRule, UserId};
use anyhow::{Context as _, Result, bail};
use chrono::Utc;
use clap::Subcommand;
use clap::builder::{PossibleValuesParser, TypedValueParser};
use clap_complete::engine::ArgValueCandidates;

use crate::ants::colony::settings;
use crate::connection::Nats;
use crate::people::humans::Me;

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColonyCommand {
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
        #[arg(value_parser = crate::defaults::colony_name, add = ArgValueCandidates::new(crate::completions::colonies))]
        name: String,
    },
    /// Define a colony in the config file's `[colonies]`, leaving its comments: the server and the credentials of this
    /// person in it, which must be a human's own, not web credentials.
    Add {
        /// The local name of the colony: lowercase letters, digits, - and _.
        #[arg(value_parser = crate::defaults::colony_name)]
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
        /// Where `ants auth`, `ants signer` and `ants doctor` look for the colony's keys without `--dir`.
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
        #[arg(value_parser = crate::defaults::colony_name, add = ArgValueCandidates::new(crate::completions::colonies))]
        name: String,
    },
    /// Change the colony's settings, which hold for every ant, and print them as stored. Needs a human's credentials.
    Set {
        /// Whether the task attempts of every ant need a trail: `optional` exempts them all, whatever each ant's own
        /// `trails` key says; `required`, the default, leaves the rule to each ant's key and each task's flag.
        #[arg(long, value_name = "RULE", value_parser = trail_rule())]
        trails: Option<TrailRule>,
        /// The ant that navigates every trail run, choosing where a run goes at its forks, working its freehand places
        /// and deciding the route changes its trail puts to a navigator, in place of each run's conductor; `none`, the
        /// default, leaves each run to its conductor.
        #[arg(long, value_name = "ANT", value_parser = navigator_setting)]
        navigator: Option<NavigatorSetting>,
        /// Print the settings as one JSON object, `{"settings": {…}}`, as `ants colony --json` does first.
        #[arg(long)]
        json: bool,
    },
}

impl ColonyCommand {
    /// Whether the command works on the config file alone, with no connection ([`profiles`]).
    pub(crate) fn is_local(&self) -> bool {
        !matches!(self, Self::Set { .. })
    }
}

/// What `--navigator` sets: an ant, or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NavigatorSetting(pub(crate) Option<UserId>);

fn navigator_setting(value: &str) -> Result<NavigatorSetting, String> {
    match value.trim() {
        "none" => Ok(NavigatorSetting(None)),
        ant => ant.parse().map(|ant| NavigatorSetting(Some(ant))).map_err(|e| format!("{e}: name an ant, or none")),
    }
}

fn trail_rule() -> impl TypedValueParser<Value = TrailRule> {
    PossibleValuesParser::new(["required", "optional"]).map(|rule| rule.parse().expect("a possible value"))
}

/// `ants colony`, with `json` and `team` as [`crate::ants::colony::show`] takes them, or one of its subcommands.
pub(crate) async fn run(
    nats: &Nats<'_>,
    command: Option<ColonyCommand>,
    json: bool,
    team: Option<UserId>,
) -> Result<()> {
    let Some(command) = command else {
        return crate::ants::colony::show(nats, json, team).await;
    };
    nats.me.must_be_human("changing the colony's settings")?;
    let (_, js) = nats.connect("ants-colony").await?;
    for line in settings_lines(&js, nats.domain, &nats.me, Some(command)).await? {
        println!("{line}");
    }
    Ok(())
}

/// `ants colony list`, `use`, `add` or `remove`, on the config file at `path`; `explicit` is the colony `--colony` or
/// `ANTS_COLONY` names, which `list` marks active before the file's default.
pub(crate) fn profiles(command: ColonyCommand, path: &Path, explicit: Option<&str>) -> Result<()> {
    match command {
        ColonyCommand::List { json } => {
            for line in list_lines(&Profiles::load(path)?, explicit, json)? {
                println!("{line}");
            }
        }
        ColonyCommand::Use { name } => {
            colonies::use_colony(path, &name)?;
            println!("colony {name} is the default: set colony of [cli] in {}", path.display());
        }
        ColonyCommand::Add { name, nats, creds, js_domain, auth_dir, config, use_it } => {
            bus::check_url(&nats)?;
            check_creds(&creds).with_context(|| format!("--creds {}", creds.display()))?;
            let absolute = |path: PathBuf| std::path::absolute(&path).with_context(|| path.display().to_string());
            let (creds, auth_dir, config) =
                (absolute(creds)?, auth_dir.map(absolute).transpose()?, config.map(absolute).transpose()?);
            let colony = colonies::New {
                name: &name,
                nats: &nats,
                creds: &creds,
                js_domain: js_domain.as_ref(),
                auth_dir: auth_dir.as_deref(),
                config: config.as_deref(),
            };
            let activate = if use_it { Activate::Yes } else { Activate::No };
            let added = colonies::add(path, &colony, false, activate)?;
            let default = if added.active { " (the default colony now)" } else { "" };
            println!("added colony {name} to {}{default}", path.display());
        }
        ColonyCommand::Remove { name } => {
            let was_default = colonies::remove(path, &name)?;
            let default = if was_default { "; it was the default: [cli] colony is cleared" } else { "" };
            println!("removed colony {name} from {}{default}; its credentials files stay", path.display());
        }
        ColonyCommand::Set { .. } => unreachable!("`ants colony set` connects"),
    }
    Ok(())
}

/// Refuse credentials that are unreadable, no user's, or web credentials, which no command works with.
pub(crate) fn check_creds(path: &Path) -> Result<()> {
    let me = crate::people::humans::Me::from_creds(Some(path), None)?;
    if crate::people::humans::Rights::from_creds(Some(path))?.web() {
        bail!(crate::connection::web_refused(path, &me.id));
    }
    Ok(())
}

/// What `ants colony list` prints of `profiles`, a line each (a header first): the colony `explicit` names, else the
/// file's default, marked with `*`.
pub(crate) fn list_lines(profiles: &Profiles, explicit: Option<&str>, json: bool) -> Result<Vec<String>> {
    let active = explicit.or(profiles.default.as_deref());
    let mut rows = Vec::new();
    let name_width = profiles.colonies.keys().map(String::len).max().unwrap_or(0);
    let nats_width = profiles
        .colonies
        .values()
        .map(|colony| colony.server.as_deref().unwrap_or(&colony.nats).len())
        .max()
        .unwrap_or(0);
    for colony in profiles.colonies.values() {
        let me = crate::people::humans::Me::from_creds(Some(&colony.creds), None).ok();
        let account = crate::people::devices::account_of(Some(&colony.creds)).ok().flatten();
        let is_active = active == Some(colony.name.as_str());
        if json {
            rows.push(serde_json::to_string(&serde_json::json!({
                "name": colony.name,
                "active": is_active,
                "nats": if colony.nats.is_empty() { None } else { Some(&colony.nats) },
                "server": colony.server,
                "creds": colony.creds,
                "js_domain": colony.js_domain.as_ref().map(JsDomain::as_str),
                "human": me.as_ref().map(|me| me.id.as_str()),
                "role": me.as_ref().map(|me| if me.role.is_human() { "human" } else { "ant" }),
                "account": account,
                "auth_dir": colony.auth_dir,
                "config": colony.config,
            }))?);
        } else {
            let who = me.map_or_else(
                || "unreadable credentials".to_owned(),
                |me| format!("{} ({})", me.id, if me.role.is_human() { "human" } else { "ant" }),
            );
            let account = account.map_or_else(String::new, |a| format!("  {}", a.chars().take(8).collect::<String>()));
            let (name, nats) = (colony.name.as_str(), colony.server.as_deref().unwrap_or(&colony.nats));
            let mark = if is_active { '*' } else { ' ' };
            rows.push(format!("{mark} {name:<name_width$}  {nats:<nats_width$}  {who}{account}"));
        }
    }
    if rows.is_empty() && !json {
        rows.push("no colonies defined: `ants colony add` or `ants login --colony` adds one".to_owned());
    }
    Ok(rows)
}

/// What `command` prints of the colony's settings, a line each, as `me`: with none, the settings as they stand, as
/// ants chat's `/colony` shows them; with `ants colony set`, the settings as stored after the change.
pub(crate) async fn settings_lines(
    js: &async_nats::jetstream::Context,
    domain: Option<&JsDomain>,
    me: &Me,
    command: Option<ColonyCommand>,
) -> Result<Vec<String>> {
    let (shown, json) = match command {
        None => (settings::read(js, domain).await?, false),
        Some(ColonyCommand::Set { trails, navigator, json }) => {
            me.must_be_human("changing the colony's settings")?;
            if trails.is_none() && navigator.is_none() {
                bail!("nothing to change: give --trails or --navigator");
            }
            (settings::set(js, domain, &me.id, trails, navigator.map(|setting| setting.0)).await?, json)
        }
        Some(_) => bail!("`ants colony list|use|add|remove` work on the config file, not the colony"),
    };
    Ok(vec![if json { settings::json(&shown)? } else { settings::line(&shown, Utc::now()) }])
}

#[cfg(test)]
mod tests {
    use ants_proto::Role;

    use super::*;

    /// `ants colony list` names each colony's human and bus account from its credentials, and `ants colony add` takes no
    /// web credentials.
    #[test]
    fn the_list_shows_the_credentials_of_each_colony_and_add_refuses_web_ones() {
        use crate::auth::{Issue, Registered};
        use crate::credentials::issued::Kind;
        use ants_proto::Permissions;

        let dir = ants_test_support::scratch_dir("colony-list");
        let keys = dir.join("auth");
        crate::auth::init(&keys).unwrap();
        let alice: UserId = "alice".parse().unwrap();
        let (human, web) = (dir.join("alice.creds"), dir.join("web.creds"));
        Issue::new(&keys, &alice, Kind::Human, Permissions::for_user(&alice, ants_proto::Role::Human))
            .into_file(&human)
            .unwrap();
        let page = Registered { web: true, ..Registered::default() };
        Issue::new(&keys, &alice, Kind::Human, Permissions::for_web(&alice)).with(&page).into_file(&web).unwrap();
        let account = crate::auth::account_key(&keys).unwrap();

        let config = dir.join("config.toml");
        let new = |name, creds| colonies::New {
            name,
            nats: "wss://hub.example/nats",
            creds,
            js_domain: None,
            auth_dir: None,
            config: None,
        };
        colonies::add(&config, &new("work", &human), false, Activate::Yes).unwrap();
        colonies::add(&config, &new("lost", &dir.join("gone.creds")), false, Activate::No).unwrap();
        let profiles = Profiles::load(&config).unwrap();
        let lines = list_lines(&profiles, None, false).unwrap();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert!(lines[0].starts_with("  lost  ") && lines[0].contains("unreadable credentials"), "{lines:?}");
        let expected = format!("* work  wss://hub.example/nats  alice (human)  {}", &account[..8]);
        assert_eq!(lines[1], expected);
        let by_flag = list_lines(&profiles, Some("lost"), false).unwrap();
        assert!(
            by_flag[0].starts_with("* lost") && by_flag[1].starts_with("  work"),
            "--colony marks its own: {by_flag:?}"
        );
        let json: Vec<serde_json::Value> =
            list_lines(&profiles, None, true).unwrap().iter().map(|l| serde_json::from_str(l).unwrap()).collect();
        assert_eq!(
            (json[1]["name"].as_str(), json[1]["active"].as_bool(), json[1]["human"].as_str()),
            (Some("work"), Some(true), Some("alice"))
        );
        assert_eq!(json[1]["account"].as_str(), Some(account.as_str()));
        assert!(json[0]["human"].is_null());
        assert!(list_lines(&Profiles::default(), None, false).unwrap()[0].starts_with("no colonies defined"));
        assert!(list_lines(&Profiles::default(), None, true).unwrap().is_empty());

        check_creds(&human).unwrap();
        let err = check_creds(&web).unwrap_err().to_string();
        assert!(err.contains("holds web credentials"), "{err}");
        assert!(check_creds(&dir.join("gone.creds")).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A human shows and sets the colony's settings as `/colony` does; an ant's credentials show them, set none.
    #[tokio::test]
    async fn the_settings_show_and_a_human_sets_them() {
        let Some(server) = crate::test_support::Server::start() else { return };
        let human = Me { id: ants_test_support::human(), role: Role::Human, assistant_of: None };
        let (_, h_js) = server.connect(&human.id).await;
        h_js.create_stream(ants_daemon::hub::colony_settings_config()).await.unwrap();
        let shown = settings_lines(&h_js, None, &human, None).await.unwrap();
        assert!(
            shown[0].starts_with("colony settings: trails required") && shown[0].ends_with("(default)"),
            "{shown:?}"
        );

        let set = ColonyCommand::Set { trails: Some(TrailRule::Optional), navigator: None, json: true };
        let stored = settings_lines(&h_js, None, &human, Some(set)).await.unwrap();
        let json: serde_json::Value = serde_json::from_str(&stored[0]).unwrap();
        assert_eq!(json["settings"]["trails"], "optional", "{json}");
        let nothing = ColonyCommand::Set { trails: None, navigator: None, json: false };
        let refused = settings_lines(&h_js, None, &human, Some(nothing)).await.unwrap_err();
        assert!(refused.to_string().contains("give --trails or --navigator"), "{refused}");
        let lead = NavigatorSetting(Some("lead".parse().unwrap()));
        let set = ColonyCommand::Set { trails: None, navigator: Some(lead), json: false };
        let stored = settings_lines(&h_js, None, &human, Some(set)).await.unwrap();
        assert!(stored[0].contains("trail rule; runs navigated by lead (set by human"), "{stored:?}");
        assert_eq!(navigator_setting("none"), Ok(NavigatorSetting(None)));
        assert!(navigator_setting("not an ant").is_err());

        let ant = Me { id: "dev-a".parse().unwrap(), role: Role::Ant, assistant_of: None };
        let (_, a_js) = server.connect(&ant.id).await;
        let shown = settings_lines(&a_js, None, &ant, None).await.unwrap();
        assert!(shown[0].starts_with("colony settings: trails optional"), "{shown:?}");
        let set = ColonyCommand::Set { trails: Some(TrailRule::Required), navigator: None, json: false };
        let refused = settings_lines(&a_js, None, &ant, Some(set)).await.unwrap_err();
        assert!(refused.to_string().contains("needs a human's credentials"), "{refused}");
    }
}
