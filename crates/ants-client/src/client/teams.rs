//! The teams as a human's client reads and writes them ([`crate::teams`]): the directory read with its revision by a
//! direct get naming no subject, past a message a stream relayed onto its key ([`Client::teams`]); a team created,
//! changed or deleted ([`Client::create_team`], [`Client::change_team`], [`Client::delete_team`]), each checked
//! against the humans and the ants of the bus, applied to the directory as read and stored by compare-and-set, read
//! and applied anew while other writers changed it meanwhile.

use std::collections::BTreeSet;

use ants_proto::{
    HUMANS_BUCKET, HumanEntry, Humans, IDENTITIES_BUCKET, TEAM_DIRECTORY_KEY, TEAMS_BUCKET, TeamAdminOutcome,
    TeamAdminReply, TeamAdminRequest, TeamDirectory, TeamOp, TeamRefusal, UserId, Uuid, subject,
};
use serde::{Deserialize, Serialize};

use super::Client;
use crate::api::{ApiError, Bus};
use crate::error::Error;
use crate::requests::{self, Got, Position, REQUEST_WAIT};
use crate::teams::change::{self, Change, Create};
use crate::teams::{Directory, TeamError};

/// How often a change reads the directory again when another writer changed it meanwhile.
const TRIES: usize = 10;

/// What a change of the teams did: a line each, the members it added and removed, and the directory as stored.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Edited {
    pub lines: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added: Vec<UserId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<UserId>,
    pub directory: Directory,
}

impl Client {
    /// The team directory as stored now, with its revision; an absent entry reads as an empty directory. Refused as
    /// [`TeamRefusal::NoDirectory`] on a bus keeping no [`TEAMS_BUCKET`], and as [`TeamRefusal::Unreadable`] when the
    /// directory breaks the rules.
    pub async fn teams(&self) -> Result<Directory, TeamError> {
        const WHAT: &str = "reading the team directory";
        if self.http() {
            let request = crate::api::HttpRequest::new("GET", self.route(WHAT, "teams")?, Vec::new());
            let answer = self.transport.call(request).await.map_err(|e| Error::api(WHAT, e))?;
            if answer.status == 404 {
                return Err(TeamRefusal::NoDirectory.into());
            }
            if answer.status >= 400 {
                return Err(team_http_error(WHAT, answer.into_error()));
            }
            let revision = answer
                .header_value("etag")
                .and_then(|tag| tag.strip_prefix('"')?.strip_suffix('"'))
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| Error::malformed(WHAT, "no team directory ETag revision"))?;
            let directory = serde_json::from_slice(&answer.body).map_err(|e| Error::malformed(WHAT, e))?;
            return Ok(Directory { directory, revision });
        }
        let get = requests::kv_last(self.domain(), TEAMS_BUCKET, TEAM_DIRECTORY_KEY);
        let answer = match Bus(&*self.transport).request(get, REQUEST_WAIT).await {
            Ok(answer) => answer,
            Err(ApiError::NoResponders) => return Err(TeamRefusal::NoDirectory.into()),
            Err(e) => return Err(Error::api(WHAT, e).into()),
        };
        let (value, revision) = match requests::kv_entry_or_relayed(WHAT, answer)? {
            Ok(entry) => (entry.value, entry.revision),
            // The revision stays the key's last message's, which a write expects.
            Err(revision) => (self.last_put(WHAT, TEAMS_BUCKET, TEAM_DIRECTORY_KEY).await?, revision),
        };
        let directory = match value {
            Some(bytes) => TeamDirectory::read(&bytes)?,
            None => TeamDirectory::default(),
        };
        Ok(Directory { directory, revision })
    }

    /// The value its writer last put under `key` of `bucket`, past the messages a stream relayed onto it, read by
    /// batched direct gets naming no subject; none when it has none or was deleted.
    async fn last_put(&self, what: &str, bucket: &str, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let reply = format!("{}.{}", ants_proto::inbox_prefix(&self.session.human), Uuid::now_v7().simple());
        let mut answers = self.subscribe(what, reply.clone()).await?;
        let (stream, filter) = (subject::kv_stream(bucket), subject::kv(bucket, key));
        let (mut at, mut last) = (Position::all(), None);
        loop {
            let get = requests::batch_get_of(self.domain(), &stream, &filter, &at, reply.clone());
            Bus(&*self.transport).publish(get).await.map_err(|e| Error::api(what, e))?;
            let mut got = 0;
            let more = loop {
                let answer = answers.next(Some(REQUEST_WAIT)).await.map_err(|e| Error::api(what, e))?;
                match requests::batch_answer(answer)? {
                    Got::Stored(stored) => {
                        got += 1;
                        at.after(stored.seq);
                        last = (!requests::kv_deleted(&stored)).then_some(stored.payload);
                    }
                    Got::Relayed(seq) => {
                        got += 1;
                        at.after(seq);
                    }
                    Got::End { pending } => break got > 0 && pending != Some(0),
                    Got::Nothing => break false,
                }
            };
            if !more {
                return Ok(last);
            }
        }
    }

    /// Which of `names` are humans of the bus, each read by a direct get of its entry: the client's own human always.
    async fn humans_among(&self, names: &[UserId]) -> Result<Humans, Error> {
        const WHAT: &str = "reading the humans";
        let me = &self.session.human;
        let mut humans = Humans::of([me.clone()]);
        for name in names.iter().filter(|name| *name != me).collect::<BTreeSet<_>>() {
            let answer = match Bus(&*self.transport)
                .request(requests::kv_get(self.domain(), HUMANS_BUCKET, name.as_str()), REQUEST_WAIT)
                .await
            {
                Ok(answer) => answer,
                Err(ApiError::NoResponders) => continue,
                Err(e) => return Err(Error::api(WHAT, e)),
            };
            let Some(value) = requests::kv_entry(WHAT, answer)?.value else { continue };
            if let Ok(entry) = serde_json::from_slice::<HumanEntry>(&value) {
                let _ = humans.add(name.as_str(), entry);
            }
        }
        Ok(humans)
    }

    /// Which of `names` are ants of the bus: those with an identity record in [`IDENTITIES_BUCKET`], each read by a
    /// direct get naming no subject. None is on a bus keeping no such bucket.
    pub async fn known_ants(&self, names: Vec<UserId>) -> Result<BTreeSet<UserId>, Error> {
        const WHAT: &str = "reading the ants' identities";
        let mut known = BTreeSet::new();
        for name in names.into_iter().collect::<BTreeSet<_>>() {
            let get = requests::kv_last(self.domain(), IDENTITIES_BUCKET, name.as_str());
            let answer = match Bus(&*self.transport).request(get, REQUEST_WAIT).await {
                Ok(answer) => answer,
                Err(ApiError::NoResponders) => return Ok(known),
                Err(e) => return Err(Error::api(WHAT, e)),
            };
            if requests::kv_entry(WHAT, answer)?.value.is_some() {
                known.insert(name);
            }
        }
        Ok(known)
    }

    /// Create the team of `create` as the client's human, refused as `ants team create` refuses it: a human as its
    /// lead or a member, an owner who is no human, a name a team, an ant or a human holds or one reserved, a member
    /// neither an ant of the bus nor a team, or one on a team already.
    pub async fn create_team(&self, create: Create) -> Result<Edited, TeamError> {
        if self.http() {
            let mut seen = BTreeSet::new();
            for member in create.members.iter().filter(|member| Some(*member) != create.lead.as_ref()) {
                if !seen.insert(member) {
                    return Err(TeamRefusal::MemberTwice { member: member.clone(), team: create.team.clone() }.into());
                }
            }
            let mut ops = vec![TeamOp::CreateTeam {
                team: create.team.clone(),
                lead: create.lead.clone(),
                description: create.description.clone(),
                owner: create.owner.clone(),
            }];
            ops.extend(
                create
                    .members
                    .iter()
                    .filter(|member| Some(*member) != create.lead.as_ref())
                    .cloned()
                    .map(|member| TeamOp::AddMember { member }),
            );
            let (lines, directory, _) = self.http_team_change(&create.team, ops).await?;
            let mut added = create.lead.iter().chain(&create.members).cloned().collect::<Vec<_>>();
            let mut seen = BTreeSet::new();
            added.retain(|member| seen.insert(member.clone()));
            return Ok(Edited { lines, added, directory, ..Edited::default() });
        }
        let humans = self.humans_among(&create.names()).await?;
        let created = create.check(&self.session.human, &humans)?;
        let known = self.known_ants(create.names()).await?;
        change::check_name(&created.team, &humans, &known)?;
        let (lines, directory) = self.modify(|directory| change::create(directory, &created, &known)).await?;
        Ok(Edited { lines, added: created.members.clone(), removed: Vec::new(), directory })
    }

    /// Write `change` to `team`, refused as `ants team set`, `add` and `remove` refuse it: nothing to change, a human
    /// to add, an owner who is no human, a member to add neither an ant of the bus nor a team, or on a team already,
    /// a lead that is no direct ant member of the team.
    pub async fn change_team(&self, team: UserId, change: Change) -> Result<Edited, TeamError> {
        if self.http() {
            if change.add.is_empty()
                && change.remove.is_empty()
                && change.lead.is_none()
                && change.owner.is_none()
                && change.description.is_none()
            {
                return Err(TeamError::Invalid(format!("nothing to change of team {team}")));
            }
            let mut ops = change.add.iter().cloned().map(|member| TeamOp::AddMember { member }).collect::<Vec<_>>();
            match &change.lead {
                Some(Some(ant)) => ops.push(TeamOp::SetLead { ant: ant.clone() }),
                Some(None) => ops.push(TeamOp::ClearLead),
                None => {}
            }
            match &change.owner {
                Some(Some(owner)) => ops.push(TeamOp::SetOwner { owner: owner.clone() }),
                Some(None) => ops.push(TeamOp::ClearOwner),
                None => {}
            }
            match &change.description {
                Some(Some(description)) => ops.push(TeamOp::SetDescription { description: description.clone() }),
                Some(None) => ops.push(TeamOp::ClearDescription),
                None => {}
            }
            ops.extend(change.remove.iter().cloned().map(|member| TeamOp::RemoveMember { member }));
            let (_, directory, before) = self.http_team_change(&team, ops).await?;
            let mut changed = change::Changed { team: directory.directory.team(&team).cloned(), ..Default::default() };
            let before = before.directory.team(&team);
            if let Some(team) = changed.team.as_ref() {
                changed.added = change
                    .add
                    .iter()
                    .filter(|member| before.is_some_and(|before| !before.is_member(member)) && team.is_member(member))
                    .cloned()
                    .collect();
                changed.removed = change
                    .remove
                    .iter()
                    .filter(|member| before.is_some_and(|before| before.is_member(member)) && !team.is_member(member))
                    .cloned()
                    .collect();
            }
            let lines = vec![change.line(&team, &changed)];
            return Ok(Edited { lines, added: changed.added, removed: changed.removed, directory });
        }
        let humans = self.humans_among(&change.names()).await?;
        change.check(&team, &humans)?;
        let known = self.known_ants(change.add.clone()).await?;
        let (changed, directory) = self.modify(|directory| change.apply(directory, &team, &known)).await?;
        let lines = vec![change.line(&team, &changed)];
        Ok(Edited { lines, added: changed.added, removed: changed.removed, directory })
    }

    /// Delete `team`: it leaves the team holding it, and its members are on no team.
    pub async fn delete_team(&self, team: UserId) -> Result<Edited, TeamError> {
        if self.http() {
            let (lines, directory, _) =
                self.http_team_change(&team, vec![TeamOp::DeleteTeam { team: team.clone() }]).await?;
            return Ok(Edited { lines, directory, ..Edited::default() });
        }
        let (lines, directory) = self.modify(|directory| directory.delete(&team)).await?;
        Ok(Edited { lines, directory, ..Edited::default() })
    }

    /// Send a typed team operation over HTTP, preserving the service's typed refusals and the revision conflict.
    pub async fn team_admin(&self, request: TeamAdminRequest) -> Result<TeamAdminOutcome, TeamError> {
        const WHAT: &str = "changing a team";
        if !self.http() {
            return Err(Error::invalid(WHAT, "HTTP is required").into());
        }
        let outcome = self.public_team(WHAT, "teams", &request).await?;
        match outcome {
            TeamAdminOutcome::Refused { refusal } => Err(refusal.into()),
            TeamAdminOutcome::Changed => Err(TeamError::Conflict),
            outcome => Ok(outcome),
        }
    }

    /// Inspect or repair the whole directory over HTTP, even when its forest breaks the rules. An apply uses the
    /// preview's revision and returns the rules it actually repaired.
    pub async fn team_repair(&self, apply: bool) -> Result<TeamAdminOutcome, TeamError> {
        const WHAT: &str = "repairing the team directory";
        if !self.http() {
            return Err(Error::invalid(WHAT, "HTTP is required").into());
        }
        for _ in 0..TRIES {
            let request = crate::api::HttpRequest::new("GET", self.route(WHAT, "teams/repair")?, Vec::new());
            let answer = self.transport.call(request).await.map_err(|e| Error::api(WHAT, e))?;
            if answer.status >= 400 {
                return Err(team_http_error(WHAT, answer.into_error()));
            }
            let outcome: TeamAdminOutcome =
                serde_json::from_slice(&answer.body).map_err(|e| Error::malformed(WHAT, e))?;
            let TeamAdminOutcome::Repair { last, broken, applied } = outcome else {
                return Err(Error::malformed(WHAT, "no team repair preview").into());
            };
            if !apply || broken.is_empty() {
                return Ok(TeamAdminOutcome::Repair { last, broken, applied });
            }
            let request = TeamAdminRequest::repair(self.session.human.clone(), true, last);
            match self.public_team(WHAT, "teams/repair", &request).await {
                Ok(TeamAdminOutcome::Changed) => continue,
                Ok(TeamAdminOutcome::Refused { refusal }) => return Err(refusal.into()),
                Ok(outcome) => return Ok(outcome),
                Err(TeamError::Conflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(TeamError::Conflict)
    }

    async fn public_team(
        &self,
        what: &str,
        tail: &str,
        request: &TeamAdminRequest,
    ) -> Result<TeamAdminOutcome, TeamError> {
        let body = serde_json::to_vec(request).map_err(|e| Error::invalid(what, e))?;
        let http = crate::api::HttpRequest::new("POST", self.route(what, tail)?, body)
            .header("Idempotency-Key", request.id.to_string());
        let answer = self.transport.call(http).await.map_err(|e| Error::api(what, e))?;
        if answer.status >= 400 {
            return Err(team_http_error(what, answer.into_error()));
        }
        let reply: TeamAdminReply = serde_json::from_slice(&answer.body).map_err(|e| Error::malformed(what, e))?;
        if reply.request_id != request.id || reply.ant != request.ant {
            return Err(Error::malformed(what, "another team's request answered").into());
        }
        Ok(reply.outcome)
    }

    async fn http_team_change(
        &self,
        team: &UserId,
        ops: Vec<TeamOp>,
    ) -> Result<(Vec<String>, Directory, Directory), TeamError> {
        for _ in 0..TRIES {
            let directory = self.teams().await?;
            let request =
                TeamAdminRequest::new(self.session.human.clone(), team.clone(), ops.clone(), directory.revision);
            match self.team_admin(request).await {
                Ok(TeamAdminOutcome::Applied { changed, .. }) => {
                    let stored = if changed.is_empty() { directory.clone() } else { self.teams().await? };
                    return Ok((changed, stored, directory));
                }
                Ok(_) => return Err(Error::malformed("changing a team", "no applied team change").into()),
                Err(TeamError::Conflict) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(TeamError::Conflict)
    }

    /// Change the directory with `change` and store it by compare-and-set, reading it again and changing it anew while
    /// another writer changed it meanwhile: what `change` returned, with the directory as stored, nothing stored when
    /// `change` changed nothing; [`TeamError::Conflict`] once it kept changing. A refusal of `change` stores nothing.
    async fn modify<T>(
        &self,
        mut change: impl FnMut(&mut TeamDirectory) -> Result<T, TeamRefusal>,
    ) -> Result<(T, Directory), TeamError> {
        const WHAT: &str = "writing the team directory";
        for _ in 0..TRIES {
            let Directory { mut directory, revision } = self.teams().await?;
            let before = directory.clone();
            let made = change(&mut directory)?;
            if directory == before {
                return Ok((made, Directory { directory, revision }));
            }

            directory.check()?;
            let value = serde_json::to_vec(&directory).map_err(|e| Error::invalid(WHAT, e))?;
            let put = requests::kv_update(self.domain(), TEAMS_BUCKET, TEAM_DIRECTORY_KEY, value, revision);
            if let Some(revision) = requests::kv_updated(WHAT, &self.request(WHAT, put).await?)? {
                return Ok((made, Directory { directory, revision }));
            }
        }
        Err(TeamError::Conflict)
    }
}

fn team_http_error(what: &str, error: ApiError) -> TeamError {
    if let ApiError::Problem(problem) = &error {
        match (problem.code, &problem.refusal) {
            (ants_proto::api::ErrorCode::Conflict, _) => return TeamError::Conflict,
            (ants_proto::api::ErrorCode::Refused, Some(ants_proto::api::Refusal::Team { reason })) => {
                return reason.clone().into();
            }
            _ => {}
        }
    }
    Error::api(what, error).into()
}
