//! `ants colony`: list the colony and its settings ([`crate::ants::colony::show`]); `ants colony set` changes the
//! settings, one record in `ants_colony_settings` that humans write by compare-and-set and every ant's daemon reads
//! ([`crate::ants::colony::settings`]).

use ants_proto::{TrailRule, UserId};
use anyhow::{Result, bail};
use chrono::Utc;
use clap::Subcommand;
use clap::builder::{PossibleValuesParser, TypedValueParser};

use crate::ants::colony::settings;
use crate::connection::Nats;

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
    let Some(ColonyCommand::Set { trails, json }) = command else {
        return crate::ants::colony::show(nats, json, team).await;
    };
    nats.me.must_be_human("changing the colony's settings")?;
    if trails.is_none() {
        bail!("nothing to change: give --trails");
    }
    let (_, js) = nats.connect("ants-colony").await?;
    let stored = settings::set(&js, nats.domain, &nats.me.id, trails).await?;
    if json {
        println!("{}", settings::json(&stored)?);
    } else {
        println!("{}", settings::line(&stored, Utc::now()));
    }
    Ok(())
}
