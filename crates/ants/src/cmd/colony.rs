//! `ants colony`: list the colony and its settings ([`crate::ants::colony::show`]); `ants colony set` changes the
//! settings, one record in `ants_colony_settings` that humans write by compare-and-set and every ant's daemon reads
//! ([`crate::ants::colony::settings`]), as ants chat's `/colony` shows and changes them ([`settings_lines`]).

use ants_proto::{JsDomain, TrailRule, UserId};
use anyhow::{Result, bail};
use chrono::Utc;
use clap::Subcommand;
use clap::builder::{PossibleValuesParser, TypedValueParser};

use crate::ants::colony::settings;
use crate::connection::Nats;
use crate::people::humans::Me;

#[derive(Subcommand, Debug, Clone, PartialEq, Eq)]
pub(crate) enum ColonyCommand {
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
    };
    Ok(vec![if json { settings::json(&shown)? } else { settings::line(&shown, Utc::now()) }])
}

#[cfg(test)]
mod tests {
    use ants_proto::Role;

    use super::*;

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
