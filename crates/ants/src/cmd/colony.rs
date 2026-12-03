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
        /// Print the settings as one JSON object, `{"settings": {…}}`, as `ants colony --json` does first.
        #[arg(long)]
        json: bool,
    },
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
        Some(ColonyCommand::Set { trails, json }) => {
            me.must_be_human("changing the colony's settings")?;
            if trails.is_none() {
                bail!("nothing to change: give --trails");
            }
            (settings::set(js, domain, &me.id, trails).await?, json)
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

        let set = ColonyCommand::Set { trails: Some(TrailRule::Optional), json: true };
        let stored = settings_lines(&h_js, None, &human, Some(set)).await.unwrap();
        let json: serde_json::Value = serde_json::from_str(&stored[0]).unwrap();
        assert_eq!(json["settings"]["trails"], "optional", "{json}");
        let nothing = ColonyCommand::Set { trails: None, json: false };
        let refused = settings_lines(&h_js, None, &human, Some(nothing)).await.unwrap_err();
        assert!(refused.to_string().contains("give --trails"), "{refused}");

        let ant = Me { id: "dev-a".parse().unwrap(), role: Role::Ant, assistant_of: None };
        let (_, a_js) = server.connect(&ant.id).await;
        let shown = settings_lines(&a_js, None, &ant, None).await.unwrap();
        assert!(shown[0].starts_with("colony settings: trails optional"), "{shown:?}");
        let set = ColonyCommand::Set { trails: Some(TrailRule::Required), json: false };
        let refused = settings_lines(&a_js, None, &ant, Some(set)).await.unwrap_err();
        assert!(refused.to_string().contains("needs a human's credentials"), "{refused}");
    }
}
