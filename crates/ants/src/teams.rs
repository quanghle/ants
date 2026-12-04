//! Teams as humans run them: the team directory read and written with a human's credentials (`ants team`), the
//! names teams share with ants and humans, a message to a team sent on to its lead (`ants ask @TEAM`), and what
//! retiring or revoking an ant does to its team. What a client derives of the teams, and the changes a human makes of
//! them, are ants-client's ([`ants_client::teams`]); here they are read, written and printed over async-nats.
//!
//! A retired or revoked ant leaves its team ([`drop_ant`]); a lead leaving leaves its team without a lead of its own,
//! so that it takes the lead of the nearest team above it with one. A team with no lead, nor any above it, refuses
//! messages, and `ants doctor` warns of it, until a human names a lead.

use std::collections::BTreeSet;
use std::time::Duration;

use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_daemon::{bus, teams};
use ants_proto::{ENROLL_INBOX, Humans, IDENTITIES_BUCKET, JsDomain, Team, TeamDirectory, UserId};
use anyhow::{Context as _, Result, bail};
use async_nats::jetstream;

pub use ants_client::teams::{Branch, Member, Shown, forest, lead_label, team_line, tree};
pub use ants_daemon::teams::open;

pub mod change;

/// How long a lookup that only adds a check ([`check_no_team`]) waits for the hub.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);

/// The team directory of `kv`: None when the bus keeps no `ants_teams`. Fails when the hub is out of reach, or the
/// directory breaks the rules ([`ants_proto::TeamRefusal::Unreadable`]).
pub async fn read(kv: &DirectKv) -> Result<Option<TeamDirectory>> {
    match teams::read(kv).await? {
        Some(read) => Ok(Some(read.directory?)),
        None => Ok(None),
    }
}

/// The team directory of `js`, read as [`read`] does.
pub async fn read_of(js: &jetstream::Context, js_domain: Option<&JsDomain>) -> Result<Option<TeamDirectory>> {
    read(&open(js, js_domain).await?).await
}

/// A team id or a member as given on the command line: `backend` or `@backend`.
pub fn parse_name(s: &str) -> Result<UserId, ants_proto::Error> {
    s.trim_prefix('@').parse()
}

/// Which of `names` are ants of the bus: those with an identity record in [`IDENTITIES_BUCKET`].
pub async fn known_ants(
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    names: &[&UserId],
) -> Result<BTreeSet<UserId>> {
    let identities = DirectKv::whole(js, js_domain, IDENTITIES_BUCKET).await?;
    let mut known = BTreeSet::new();
    for name in names {
        if matches!(identities.lookup(name.as_str()).await?, Lookup::Value(_)) {
            known.insert((*name).clone());
        }
    }
    Ok(known)
}

/// Refuse `team` as the name of a new team when an ant (one with an identity record) or a human (of `humans`) holds
/// it, or it is reserved: teams share the names of ants and humans.
pub async fn check_team_name(
    js: &jetstream::Context,
    js_domain: Option<&JsDomain>,
    humans: &Humans,
    team: &UserId,
) -> Result<()> {
    crate::auth::check_not_reserved(team)?;
    let known = known_ants(js, js_domain, &[team]).await?;
    Ok(ants_client::teams::change::check_name(team, humans, &known)?)
}

/// Refuse `name` for an ant or a human about to be issued credentials when a team of the bus holds it; not checked, with
/// the reason logged, when the directory cannot be read within a few seconds.
pub async fn check_no_team(js: &jetstream::Context, js_domain: Option<&JsDomain>, name: &UserId) -> Result<()> {
    match check_no_team_read(js, js_domain, name).await {
        Err(e) if bus::passing(&e) => {
            tracing::debug!("not checking the team names: {e:#}");
            Ok(())
        }
        checked => checked,
    }
}

/// [`check_no_team`], failing with an error that may pass ([`bus::passing`]) when the hub does not answer in time.
pub async fn check_no_team_read(js: &jetstream::Context, js_domain: Option<&JsDomain>, name: &UserId) -> Result<()> {
    let read = tokio::time::timeout(LOOKUP_TIMEOUT, read_of(js, js_domain)).await;
    match read.unwrap_or_else(|_| Err(bus::OutOfReach.into())) {
        Ok(Some(directory)) if directory.is_team(name) => {
            bail!("the name {name} is taken by a team (`ants team show {name}`); choose another name")
        }
        Err(e) if bus::passing(&e) => Err(e.context("reading the team names")),
        Err(e) => {
            tracing::debug!("not checking the team names: {e:#}");
            Ok(())
        }
        Ok(_) => Ok(()),
    }
}

/// A JetStream context of short-lived credentials signed with the account key in `dir`, which read and write the team
/// directory ([`crate::auth::team_keeper_creds`]), connected to the server at `url` within `wait`.
pub async fn keeper(
    url: &str,
    js_domain: Option<&JsDomain>,
    dir: &std::path::Path,
    wait: Duration,
) -> Result<jetstream::Context> {
    ants_daemon::bus::check_url(url)?;
    let creds = crate::auth::team_keeper_creds(dir, js_domain)?;
    let connect = async_nats::ConnectOptions::with_credentials(&creds)?
        .name("ants-teams")
        .custom_inbox_prefix(ENROLL_INBOX)
        .connection_timeout(wait)
        .connect(url);
    let client = tokio::time::timeout(wait, connect).await.context("no answer from the server")??;
    let mut js = ants_daemon::bus::jetstream(client, js_domain);
    js.set_timeout(wait);
    Ok(js)
}

/// Take `ant`, retired or revoked, off its team in the directory of `kv`: a line saying so, None when it is on no team
/// or the bus keeps no `ants_teams`. A lead leaves its team without a lead of its own: it takes the lead of the
/// nearest team above it with one, should there be one.
pub async fn drop_ant(kv: &DirectKv, ant: &UserId) -> Result<Option<String>> {
    if teams::read(kv).await?.is_none() {
        return Ok(None);
    }
    teams::modify(kv, |directory| {
        let led = directory.led_by(ant).first().map(|t| t.team.clone());
        let Some(team) = directory.drop_ant(ant) else { return Ok(None) };
        if led.as_ref() != Some(&team) {
            return Ok(Some(format!("took {ant} off team {team}")));
        }
        Ok(Some(match directory.lead_source(&team) {
            Some(above) => format!(
                "took {ant} off team {team}, which has no lead of its own now: it takes {}, the lead of team {}",
                above.lead.as_ref().map_or_default(UserId::to_string),
                above.team
            ),
            None => format!(
                "took {ant} off team {team}, which has no lead now, nor has any team above it: messages to it are \
                 refused until a human names one (`ants team set {team} --lead ANT`)"
            ),
        }))
    })
    .await
}

/// [`drop_ant`] on the directory of `js`, a failure said in the line returned, with the command finishing it.
pub async fn drop_ant_or_say(js: &jetstream::Context, js_domain: Option<&JsDomain>, ant: &UserId) -> Option<String> {
    let dropped = async { drop_ant(&open(js, js_domain).await?, ant).await };
    match tokio::time::timeout(LOOKUP_TIMEOUT * 3, dropped).await {
        Ok(Ok(line)) => line,
        Ok(Err(e)) => Some(format!(
            "taking {ant} off its team failed ({e:#}): `ants team remove TEAM {ant}` does it (`ants team list` shows \
             the teams)"
        )),
        Err(_) => Some(format!(
            "taking {ant} off its team got no answer in time: `ants team remove TEAM {ant}` does it (`ants team list` \
             shows the teams)"
        )),
    }
}

/// A team as `ants team` prints it after a change: one line, then its description should it have one.
pub fn describe(directory: &TeamDirectory, team: &Team) -> String {
    let members: Vec<String> =
        team.members.iter().map(|m| if directory.is_team(m) { format!("team {m}") } else { m.to_string() }).collect();
    let owner = team.owner.as_ref().map_or_default(|o| format!("; owner {o}"));
    let within = directory.holder(&team.team).map_or_default(|t| format!(", within team {}", t.team));
    let description = team.description.as_ref().map_or_default(|d| format!("\ndescription: {d}"));
    format!(
        "team {}{within}: lead {}; members {}{owner}{description}",
        team.team,
        lead_label(directory, team),
        members.join(", ")
    )
}

/// The teams as a table, a forest: each top-level team, then the teams beneath it, indented under it. A DESCRIPTION
/// column, last, shows the start of each team's description, when any team has one.
pub fn table(directory: &TeamDirectory) -> String {
    let mut header = ["TEAM", "LEAD", "MEMBERS", "OWNER"].map(str::to_owned).to_vec();
    let described = directory.teams.iter().any(|t| t.description.is_some());
    if described {
        header.push("DESCRIPTION".to_owned());
    }
    let mut rows = vec![header];
    for Branch { depth, team, .. } in forest(directory) {
        let mut row = vec![
            format!("{}{}", "  ".repeat(depth), team.team),
            lead_label(directory, &team),
            team.members.len().to_string(),
            team.owner.as_ref().map_or_else(|| "-".to_owned(), UserId::to_string),
        ];
        if described {
            row.push(team.description.as_deref().map_or_else(|| "-".to_owned(), |d| crate::text::excerpt(d, 40)));
        }
        rows.push(row);
    }
    crate::text::columns(&rows)
}

/// The members tree as `ants team show` prints it: one line each, indented by depth, each ant with its face
/// (`face`), the lead marked, and its state.
pub fn tree_lines(members: &[Member], face: &impl Fn(&UserId) -> String) -> Vec<String> {
    fn lines(members: &[Member], depth: usize, face: &impl Fn(&UserId) -> String, out: &mut Vec<String>) {
        let indent = "  ".repeat(depth + 1);
        for member in members {
            match member {
                Member::Ant { name, lead, state } => {
                    let lead = if *lead { " ★ lead" } else { "" };
                    out.push(format!("{indent}{}{lead}: {state}", face(name)));
                }
                Member::Team { name, lead, lead_from, members } => {
                    let lead = match (lead, lead_from) {
                        (Some(l), Some(from)) => format!("lead {l}, from team {from}"),
                        (Some(l), None) => format!("lead {l}"),
                        (None, _) => "no lead, nor above it".to_owned(),
                    };
                    out.push(format!("{indent}team {name} ({lead})"));
                    lines(members, depth + 1, face, out);
                }
            }
        }
    }
    let mut out = Vec::new();
    lines(members, 0, face, &mut out);
    out
}

#[cfg(test)]
mod tests;
