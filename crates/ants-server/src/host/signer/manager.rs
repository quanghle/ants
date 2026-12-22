//! Requests by manager ants. Template checks and the human approval protocol are the self-hosted signer's.
use std::path::Path;
use std::time::Duration;

use ants_daemon::bus::relayed;
use ants_daemon::profile::template::Request;
use ants_proto::{AntReply, AntRequest, ApprovalDecision, ApprovalRequest, STREAM, UserId, Verdict};
use anyhow::{Context as _, Result, ensure};
use async_nats::jetstream::{self, stream::DirectGetErrorKind};
use chrono::Utc;
use rusqlite::Connection;

use super::{db, enrollment, envelope::Kek, issuing, service::Signer};
use crate::{
    auth,
    credentials::issued::{Issued, Kind},
    signing::signer::{approval_request, policy},
};

#[derive(Default)]
pub(super) struct Pending(Vec<(AntRequest, ApprovalRequest)>);

enum Answer {
    Reply(AntReply),
    Ask(String),
    Retire(Vec<String>),
}

fn proof(conn: &Connection, id: &str, account: &str, req: &AntRequest) -> Result<()> {
    auth::check_user_key(&req.public_key)?;
    auth::check_not_reserved(&req.name)?;
    let claims = auth::verified(&req.credentials)?;
    ensure!(
        claims.iss == account
            && claims.name == req.manager.as_str()
            && claims.exp.is_none_or(|exp| exp > auth::now().unwrap_or(u64::MAX)),
        "expected this colony's live manager credentials",
    );
    let (issued, jwt, _) = issuing::previous(conn, id, &claims.sub)?.context("unregistered manager key")?;
    ensure!(
        issued.kind == Kind::Ant && issued.template.is_none() && jwt == req.credentials,
        "credential may not manage ants"
    );
    ensure!(!issuing::revoked(conn, id, &claims.sub)?, "manager key was revoked");
    auth::check_signature(&claims.sub, &req.signed(), &req.signature)?;
    ensure!(req.expires_at > Utc::now() && req.name != req.manager, "request expired or misnamed");
    ensure!(req.leaf.is_none(), "manager requests require a direct connection");
    Ok(())
}

fn live(conn: &Connection, id: &str) -> Result<Vec<Issued>> {
    let now = auth::now()?;
    let mut statement = conn.prepare(
        "SELECT record FROM issued WHERE colony_id=?1 AND key NOT IN (SELECT key FROM revoked WHERE colony_id=?1)",
    )?;
    let rows = statement.query_map([id], |r| r.get::<_, String>(0))?;
    let mut issued = Vec::new();
    for row in rows {
        let record: Issued = serde_json::from_str(&row?)?;
        if record.expires_at.is_none_or(|end| end > now) {
            issued.push(record);
        }
    }
    Ok(issued)
}

fn belongs(record: &Issued, request: &AntRequest) -> bool {
    record.name == request.name.as_str()
        && record.kind == Kind::Ant
        && record.template.as_deref() == Some(&request.template)
        && record.added_by.as_ref() == Some(&request.manager)
}

fn decide(
    conn: &mut Connection,
    kek: &Kek,
    id: &str,
    request: &AntRequest,
    by_human: bool,
    templates: Option<&Path>,
) -> Result<Answer> {
    let tx = conn.transaction()?;
    let colony = db::colony(&tx, id)?;
    colony.require_active()?;
    proof(&tx, id, &colony.bus, request)?;
    let issued = live(&tx, id)?;
    let (manager, name, public_key) = (request.manager.clone(), request.name.clone(), request.public_key.clone());
    let existing = issuing::previous(&tx, id, &public_key)?;
    if request.retire {
        let original = existing.context("the key was never issued")?.0;
        ensure!(belongs(&original, request), "credential does not belong to this manager and template");
        let mut related = vec![public_key];
        while let Some(next) = issued.iter().find(|item| {
            belongs(item, request)
                && !related.contains(&item.key)
                && item.renewed_from.as_ref().is_some_and(|previous| related.contains(previous))
        }) {
            related.push(next.key.clone());
        }
        return Ok(Answer::Retire(related));
    }
    if let Some((record, jwt, _)) = existing {
        ensure!(belongs(&record, request) && !issuing::revoked(&tx, id, &public_key)?, "key already issued or revoked");
        ensure!(record.expires_at.is_none_or(|exp| exp > auth::now().unwrap_or(u64::MAX)), "issued key expired");
        return Ok(Answer::Reply(AntReply::Approved { manager, name, public_key, jwt, leaf_jwt: None }));
    }
    ensure!(!issued.iter().any(|item| item.name == name.as_str()), "the name has a live credential already");
    let settings: Request = serde_json::from_str(&request.request).context("invalid template override")?;
    let templates = match templates.map(ants_daemon::config::signer_templates).transpose() {
        Ok(templates) => templates.unwrap_or_default(),
        Err(error) if !by_human => return Ok(Answer::Ask(format!("the colony's templates could not load: {error:#}"))),
        Err(_) => Vec::new(),
    };
    if !by_human && let Err(why) = policy(&templates, &issued, request, &settings) {
        return Ok(Answer::Ask(why));
    }
    let ttl = templates.iter().find(|t| t.name == request.template).map_or(Duration::from_hours(24), |t| t.ttl);
    let mut record = Issued::new(&public_key, name.as_str(), Kind::Ant, Some(auth::now()? + ttl.as_secs()))?;
    record.template = Some(request.template.clone());
    record.added_by = Some(manager.clone());
    let jwt = enrollment::ant(&tx, kek, id, &colony, record)?;
    tx.commit()?;
    Ok(Answer::Reply(AntReply::Approved { manager, name, public_key, jwt, leaf_jwt: None }))
}

impl Pending {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) async fn request(
        &mut self,
        signer: &Signer,
        id: &str,
        client: &async_nats::Client,
        message: async_nats::Message,
    ) -> Result<()> {
        let request: AntRequest = serde_json::from_slice(&message.payload)?;
        request.check_subject(&message.subject)?;
        if self.0.iter().any(|(r, _)| r.manager == request.manager && r.public_key == request.public_key) {
            return Ok(());
        }
        self.answer(signer, id, client, request, false).await
    }

    async fn answer(
        &mut self,
        signer: &Signer,
        id: &str,
        client: &async_nats::Client,
        request: AntRequest,
        approved: bool,
    ) -> Result<()> {
        let _guard = signer.lock(id).await;
        let (colony_id, wanted) = (id.to_owned(), request.clone());
        signer
            .db
            .run(move |conn, _| {
                let colony = db::colony(conn, &colony_id)?;
                colony.require_active()?;
                proof(conn, &colony_id, &colony.bus, &wanted)
            })
            .await?;
        if !request.retire {
            crate::teams::check_no_team_read(&jetstream::new(client.clone()), None, &request.name).await?;
        }
        let (colony_id, wanted) = (id.to_owned(), request.clone());
        let file = signer.template_file(id);
        match signer.db.run(move |conn, kek| decide(conn, kek, &colony_id, &wanted, approved, file.as_deref())).await {
            Ok(Answer::Reply(reply)) => publish(client, reply).await,
            Ok(Answer::Retire(keys)) => {
                let request_revoke = enrollment::revocations(keys.clone());
                let push_error = signer.revoke(id, request_revoke).await.err().map(|e| e.to_string());
                publish(
                    client,
                    AntReply::Retired {
                        manager: request.manager,
                        name: request.name,
                        public_key: request.public_key,
                        revoked: keys,
                        push_error,
                        leaf_jwt: None,
                        leaf_error: None,
                    },
                )
                .await
            }
            Ok(Answer::Ask(why)) => {
                let remaining = (request.expires_at - Utc::now()).to_std().unwrap_or_default();
                let waiting = self.0.iter().filter(|(r, _)| r.manager == request.manager).count();
                if self.0.len() >= 64 || waiting >= 3 || remaining < Duration::from_secs(10) {
                    return publish(client, refusal(request, "no time or capacity for human approval".into())).await;
                }
                let approval = approval_request(&request, &why, remaining.min(Duration::from_mins(2)));
                jetstream::new(client.clone())
                    .publish(approval.subject(), serde_json::to_vec(&approval)?.into())
                    .await?
                    .await?;
                self.0.push((request, approval));
                Ok(())
            }
            Err(error) => publish(client, refusal(request, error.to_string())).await,
        }
    }

    pub(super) async fn look(&mut self, signer: &Signer, id: &str, client: &async_nats::Client) -> Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        let stream = jetstream::new(client.clone()).get_stream_no_info(STREAM).await?;
        for (request, approval) in std::mem::take(&mut self.0) {
            let decision = match stream.direct_get_last_for_subject(approval.decision_subject()).await {
                Ok(message)
                    if !relayed::stored_relayed(Some(&message.headers), &message.payload, relayed::Read::DirectGet) =>
                {
                    serde_json::from_slice::<ApprovalDecision>(&message.payload)
                        .ok()
                        .filter(|d| d.request_id == approval.id && d.ant == approval.ant)
                }
                Ok(_) => None,
                Err(error) if error.kind() == DirectGetErrorKind::NotFound => None,
                Err(error) => {
                    tracing::debug!(%id, %error, "reading hosted ant approval");
                    self.0.push((request, approval));
                    continue;
                }
            };
            let decision = decision.map(|decision| approval.decide(decision.verdict).verdict);
            let result = match decision {
                Some(Verdict::AllowAlways | Verdict::AllowOnce) => self.answer(signer, id, client, request, true).await,
                Some(Verdict::Reject) => publish(client, refusal(request, "a human rejected the request".into())).await,
                None if approval.is_expired(Utc::now()) => {
                    publish(client, refusal(request, "human approval expired".into())).await
                }
                None => {
                    self.0.push((request, approval));
                    Ok(())
                }
            };
            if let Err(error) = result {
                tracing::debug!(%id, %error, "answering hosted ant approval");
            }
        }
        Ok(())
    }
}

fn refusal(request: AntRequest, reason: String) -> AntReply {
    AntReply::Refused { manager: request.manager, name: request.name, public_key: request.public_key, reason }
}

async fn publish(client: &async_nats::Client, reply: AntReply) -> Result<()> {
    client.publish(reply.subject(), serde_json::to_vec(&reply)?.into()).await?;
    Ok(())
}

pub(super) fn renew_ant(
    conn: &Connection,
    kek: &Kek,
    id: &str,
    colony: &db::Colony,
    earlier: Issued,
    new_key: &str,
    templates: Option<&Path>,
) -> Result<String> {
    let template = earlier.template.as_deref().context("the ant was not added from a template")?;
    let manager: &UserId = earlier.added_by.as_ref().context("no recorded manager")?;
    let templates = templates.map(ants_daemon::config::signer_templates).transpose()?.unwrap_or_default();
    let selected = templates
        .iter()
        .find(|t| t.name == template && t.managers.contains(manager))
        .context("the template no longer authorizes the manager")?;
    let mut new = Issued::new(new_key, &earlier.name, Kind::Ant, Some(auth::now()? + selected.ttl.as_secs()))?;
    new.template = earlier.template;
    new.added_by = earlier.added_by;
    new.renewed_from = Some(earlier.key);
    enrollment::ant(conn, kek, id, colony, new)
}
