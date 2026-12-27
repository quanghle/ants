//! Account-key-owned HTTP device registration, approval and redemption.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use ants_daemon::config::registration::{GithubAccount, Grant, Registration, signer_registration};
use ants_daemon::secrets::creds::{Finding, Kind};
use ants_proto::api::{
    AdminGrant, ErrorCode, NonAdminGrant, RegistrationCall, RegistrationChallenge, RegistrationCreated,
    RegistrationDecision, RegistrationDecisionKind, RegistrationDecisionReply, RegistrationPending,
    RegistrationPendingState, RegistrationPoll, RegistrationRequest, RegistrationResponse, RegistrationState,
    WebCredentials, WebRedemption, registration_signing_bytes,
};
use ants_proto::{JsDomain, LoginAnswer, LoginReply, LoginRequest, Permissions, UserId, Uuid};
use anyhow::{Context as _, Result, bail};
use chrono::{DateTime, Utc};
use data_encoding::BASE64URL_NOPAD;
use nkeys::XKey;
use serde::{Deserialize, Serialize};

use crate::auth;
use crate::credentials::{issued, revoke};
use crate::signing::github::Github;

#[derive(Clone, Serialize, Deserialize)]
struct Entry {
    id: String,
    colony: String,
    request: RegistrationRequest,
    expires: DateTime<Utc>,
    state: RegistrationState,
    challenge: Option<RegistrationChallenge>,
    jwt: Option<String>,
    consumed: bool,
    #[serde(default)]
    waiting: bool,
    #[serde(default)]
    decided: bool,
    #[serde(default)]
    github: Option<GithubAccount>,
    #[serde(default)]
    issuance: Option<issued::Issued>,
    #[serde(default)]
    issuance_recorded: bool,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct State {
    entries: HashMap<String, Entry>,
    #[serde(default)]
    idempotency: HashMap<Uuid, (String, String, Vec<u8>, RegistrationResponse)>,
}

#[derive(Debug)]
struct Denied(String);

impl std::fmt::Display for Denied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Denied {}

#[derive(Clone)]
pub(crate) struct Registrations {
    dir: PathBuf,
    config: PathBuf,
    domain: Option<JsDomain>,
    state: Arc<Mutex<State>>,
    seal: Arc<XKey>,
    calls: Arc<Mutex<()>>,
    transaction: Arc<AtomicBool>,
    #[cfg(test)]
    fail_before_record: Arc<AtomicBool>,
    #[cfg(test)]
    fail_after_record: Arc<AtomicBool>,
}

impl Registrations {
    pub fn new(dir: &Path, config: &Path, domain: Option<&JsDomain>) -> Result<Self> {
        let path = dir.join("registrations.json");
        let state: State = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("reading HTTP registrations")?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => State::default(),
            Err(e) => return Err(e).context("reading HTTP registrations"),
        };
        let pending = state
            .entries
            .iter()
            .filter(|(_, entry)| entry.issuance.is_some() && !entry.issuance_recorded)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let this = Self {
            dir: dir.into(),
            config: config.into(),
            domain: domain.cloned(),
            state: Arc::new(Mutex::new(state)),
            seal: Arc::new(XKey::new()),
            calls: Arc::new(Mutex::new(())),
            transaction: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            fail_before_record: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            fail_after_record: Arc::new(AtomicBool::new(false)),
        };
        for id in pending {
            if let Err(error) = this.ensure(&id) {
                tracing::error!(%error, %id, "recovering registration issuance at startup");
            }
        }
        Ok(this)
    }

    pub async fn call(&self, call: &RegistrationCall) -> RegistrationResponse {
        let _calls = self.calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let path = call.path.split('?').next().unwrap_or_default();
        let parts: Vec<_> = path.split('/').collect();
        if call.method == "POST"
            && (parts.len() == 5 && parts[4] == "registrations" || parts.len() == 7 && parts[6] == "decision")
        {
            let Some(id) = call
                .headers
                .get("idempotency-key")
                .and_then(|v| Uuid::parse_str(v).ok())
                .filter(|id| call.headers.get("idempotency-key").is_some_and(|v| v == &id.to_string()))
            else {
                return problem(ErrorCode::InvalidRequest);
            };
            let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            let prior = state.idempotency.get(&id);
            let owner = if parts.len() == 5 {
                let Ok(request) = serde_json::from_slice::<RegistrationRequest>(&call.body) else {
                    return if prior.is_some() {
                        problem(ErrorCode::IdempotencyConflict)
                    } else {
                        problem(ErrorCode::InvalidRequest)
                    };
                };
                match request {
                    RegistrationRequest::Native(r) => r.request.public_key,
                    RegistrationRequest::Web(r) => r.public_key,
                }
            } else {
                let Some(jwt) = call.headers.get("authorization").and_then(|v| v.strip_prefix("Ants-Device ")) else {
                    return problem(ErrorCode::Forbidden);
                };
                let Ok((claims, _)) = ants_proto::verified_jwt(jwt) else {
                    return problem(ErrorCode::Forbidden);
                };
                claims.sub
            };
            let key = (call.colony.clone(), format!("{owner}:{path}"));
            if let Some((prior_colony, prior_owner, prior_body, response)) = prior {
                if (prior_colony, prior_owner, prior_body) == (&key.0, &key.1, &call.body) {
                    let response = response.clone();
                    if response.status == 200 && parts.len() == 7 {
                        let id = parts[5];
                        drop(state);
                        if let Err(error) = self.ensure(id) {
                            tracing::error!(%error, "recovering registration issuance");
                            return problem(ErrorCode::Unavailable);
                        }
                    }
                    return response;
                }
                return problem(ErrorCode::IdempotencyConflict);
            }
            drop(state);
            let before = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner).clone();
            self.transaction.store(true, Ordering::SeqCst);
            let response = self.route(call);
            let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if response.status < 500 {
                state.idempotency.insert(id, (key.0, key.1, call.body.clone(), response.clone()));
            }
            if let Err(error) = self.persist_disk(&state) {
                *state = before;
                self.transaction.store(false, Ordering::SeqCst);
                tracing::error!(%error, "persisting registration transaction");
                return problem(ErrorCode::Unavailable);
            }
            self.transaction.store(false, Ordering::SeqCst);
            drop(state);
            if parts.len() == 7
                && response.status == 200
                && let Err(error) = self.ensure(parts[5])
            {
                tracing::error!(%error, "recording registration issuance");
                return problem(ErrorCode::Unavailable);
            }
            if parts.len() == 5
                && response.status == 201
                && let Ok(RegistrationRequest::Native(r)) = serde_json::from_slice(&call.body)
                && !r.admin
                && let Ok(created) = serde_json::from_slice::<RegistrationCreated>(&response.body)
            {
                match signer_registration(&self.config) {
                    Ok(Some(registration)) => self.provider(created.id, r.request, registration),
                    Ok(None) => {}
                    Err(error) => tracing::error!(%error, "reading registration provider"),
                }
            }
            return response;
        }
        self.route(call)
    }

    fn route(&self, call: &RegistrationCall) -> RegistrationResponse {
        let result = (|| {
            if call.colony != auth::account_key(&self.dir)? {
                return Ok(problem(ErrorCode::NotFound));
            }
            let path = call.path.split('?').next().unwrap_or_default();
            let parts: Vec<_> = path.split('/').collect();
            if parts.len() == 5 && parts[4] == "registrations" {
                if call.method == "POST" {
                    return self.create(call);
                }
                if call.method == "GET" {
                    self.approver(call)?;
                    let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                    let items = state
                        .entries
                        .values()
                        .filter(|e| {
                            e.colony == call.colony
                                && e.expires > Utc::now()
                                && !e.consumed
                                && (matches!(e.state, RegistrationState::Pending) || e.waiting)
                        })
                        .map(|e| {
                            let mut pending =
                                RegistrationPending::new(e.id.clone(), e.colony.clone(), e.request.clone());
                            pending.github = e
                                .github
                                .as_ref()
                                .map(|g| ants_proto::api::RegistrationGithub { id: g.id, login: g.login.clone() });
                            pending
                        })
                        .collect::<Vec<_>>();
                    return Ok(RegistrationResponse::json(200, ants_proto::api::Page { items, next_cursor: None }));
                }
            }
            if parts.len() < 6 || parts[4] != "registrations" {
                return Ok(problem(ErrorCode::NotFound));
            }
            let id = parts[5];
            let found = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entries
                .get(id)
                .is_some_and(|entry| entry.colony == call.colony);
            if !found {
                return Ok(problem(ErrorCode::NotFound));
            }
            if let Err(error) = self.ensure(id) {
                tracing::error!(%error, %id, "recovering registration issuance");
                return Ok(problem(ErrorCode::Unavailable));
            }
            if parts.len() == 6 && call.method == "GET" {
                let state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(entry) = state.entries.get(id).filter(|e| e.colony == call.colony) else {
                    return Ok(problem(ErrorCode::NotFound));
                };
                let web = matches!(entry.request, RegistrationRequest::Web(_));
                if entry.expires <= Utc::now() && (web || !entry.consumed)
                    || web && entry.consumed && !matches!(entry.state, RegistrationState::Refused { .. })
                {
                    return Ok(problem(ErrorCode::Gone));
                }
                return Ok(RegistrationResponse::json(
                    200,
                    RegistrationPoll { id: id.into(), state: entry.state.clone() },
                ));
            }
            if parts.len() == 7 && parts[6] == "decision" && call.method == "POST" {
                return self.decision(call, id);
            }
            if parts.len() == 7 && parts[6] == "redeem" && call.method == "POST" {
                return self.redeem(call, id);
            }
            Ok(problem(ErrorCode::NotFound))
        })();
        result.unwrap_or_else(|error| {
            tracing::warn!(%error, "HTTP registration failed");
            if error.is::<Denied>() { problem(ErrorCode::Forbidden) } else { problem(ErrorCode::InvalidRequest) }
        })
    }

    fn create(&self, call: &RegistrationCall) -> Result<RegistrationResponse> {
        let request: RegistrationRequest = serde_json::from_slice(&call.body)?;
        let (name, key, expires) = match &request {
            RegistrationRequest::Web(r) => {
                auth::check_user_key(&r.public_key)?;
                (&r.name, &r.public_key, Utc::now() + ants_proto::LOGIN_TTL)
            }
            RegistrationRequest::Native(r) => {
                if r.request.web || r.request.xkey.is_none() {
                    bail!("native registration needs an encryption key");
                }
                auth::check_user_key(&r.request.public_key)?;
                XKey::from_public_key(&r.request.reply_xkey)?;
                if !r.request.is_live(Utc::now()) {
                    bail!("registration expired");
                }
                auth::check_signature(&r.request.public_key, &r.signed(), &r.request.signature)?;
                (&r.request.name, &r.request.public_key, r.request.expires_at)
            }
        };
        auth::check_not_reserved(name)?;
        if let RegistrationRequest::Native(r) = &request
            && let Some(label) = &r.request.label
        {
            crate::credentials::devices::check_label(label)?;
        }
        let issued = issued::issued(&self.dir)?;
        if issued.iter().any(|i| i.key == *key) || revoke::revoked(&self.dir)?.iter().any(|i| i.key == *key) {
            return Ok(problem(ErrorCode::Conflict));
        }
        if let RegistrationRequest::Native(r) = &request
            && r.admin
            && r.request.web
        {
            return Ok(problem(ErrorCode::InvalidRequest));
        }
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Utc::now();
        state.entries.retain(|_, entry| {
            (entry.issuance.is_some() && !entry.issuance_recorded)
                || entry.expires > now
                || (entry.consumed
                    && matches!(entry.state, RegistrationState::Native { .. })
                    && entry.expires + Duration::from_mins(5) > now)
        });
        if let Some(entry) = state.entries.values().find(|e| e.colony == call.colony && e.request_key() == key) {
            if entry.request != request {
                return Ok(problem(ErrorCode::Conflict));
            }
            return Ok(RegistrationResponse::json(
                200,
                RegistrationCreated { id: entry.id.clone(), state: RegistrationPendingState::Pending },
            ));
        }
        if state.entries.len() >= 1024 {
            return Ok(problem(ErrorCode::RateLimited));
        }
        let id = Uuid::new_v4().to_string();
        let entry = Entry {
            id: id.clone(),
            colony: call.colony.clone(),
            request: request.clone(),
            expires,
            state: RegistrationState::Pending,
            challenge: None,
            jwt: None,
            consumed: false,
            waiting: false,
            decided: false,
            github: None,
            issuance: None,
            issuance_recorded: false,
        };
        state.entries.insert(id.clone(), entry);
        self.persist(&state)?;
        drop(state);
        Ok(RegistrationResponse::json(201, RegistrationCreated { id, state: RegistrationPendingState::Pending }))
    }

    fn decision(&self, call: &RegistrationCall, id: &str) -> Result<RegistrationResponse> {
        let (human, key, jwt) = self.approver(call)?;
        let decision: RegistrationDecision = serde_json::from_slice(&call.body)?;
        if decision.id != id {
            return Ok(problem(ErrorCode::InvalidRequest));
        }
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = state.entries.get_mut(id).filter(|e| e.colony == call.colony) else {
            return Ok(problem(ErrorCode::NotFound));
        };
        if entry.expires <= Utc::now() || entry.consumed || entry.decided {
            return Ok(problem(ErrorCode::Gone));
        }
        let finding = Finding::from_jwt(&jwt)?;
        let requested_admin = matches!(&entry.request, RegistrationRequest::Native(r) if r.admin);
        let requested_web = matches!(&entry.request, RegistrationRequest::Web(_));
        let result = match decision.decision {
            RegistrationDecisionKind::Refuse { reason } => {
                entry.state = RegistrationState::Refused { reason };
                entry.consumed = true;
                entry.decided = true;
                RegistrationDecisionReply::Accepted { id: id.into() }
            }
            RegistrationDecisionKind::Approve { grant } => {
                if requested_admin {
                    return Ok(problem(ErrorCode::Forbidden));
                }
                if requested_web && !matches!(grant, NonAdminGrant::Web) {
                    return Ok(problem(ErrorCode::Forbidden));
                }
                if (matches!(grant, NonAdminGrant::Web) != requested_web) {
                    return Ok(problem(ErrorCode::InvalidRequest));
                }
                self.approve(entry, &human, false)?;
                RegistrationDecisionReply::Accepted { id: id.into() }
            }
            RegistrationDecisionKind::RequestAdmin { grant: AdminGrant::Admin } => {
                if !requested_admin || !finding.admin || finding.web {
                    return Ok(problem(ErrorCode::Forbidden));
                }
                let challenge = BASE64URL_NOPAD.encode(Uuid::new_v4().as_bytes());
                let expires_at = Utc::now() + Duration::from_mins(5);
                let (name, public_key, xkey) = match &entry.request {
                    RegistrationRequest::Native(r) => {
                        (r.request.name.clone(), r.request.public_key.clone(), r.request.xkey.clone())
                    }
                    RegistrationRequest::Web(_) => return Ok(problem(ErrorCode::Forbidden)),
                };
                let value = RegistrationChallenge {
                    colony: call.colony.clone(),
                    human: human.clone(),
                    device: key,
                    id: id.into(),
                    name,
                    public_key,
                    xkey,
                    grant: AdminGrant::Admin,
                    challenge,
                    expires_at,
                };
                entry.challenge = Some(value.clone());
                RegistrationDecisionReply::Challenge { challenge: value }
            }
            RegistrationDecisionKind::ConfirmAdmin { challenge, proof, grant: AdminGrant::Admin } => {
                let Some(expected) = entry.challenge.as_ref() else {
                    return Ok(problem(ErrorCode::Forbidden));
                };
                if !requested_admin
                    || !finding.admin
                    || finding.web
                    || expected.human != human
                    || expected.device != key
                    || expected.challenge != challenge
                    || expected.expires_at <= Utc::now()
                {
                    return Ok(problem(ErrorCode::Forbidden));
                }
                self.fresh(&proof, &human, &key, &challenge).map_err(|error| Denied(format!("{error:#}")))?;
                entry.challenge = None;
                self.approve(entry, &human, true)?;
                RegistrationDecisionReply::Accepted { id: id.into() }
            }
        };
        self.persist(&state)?;
        Ok(RegistrationResponse::json(200, result))
    }

    fn fresh(&self, proof: &serde_json::Value, human: &UserId, current: &str, challenge: &str) -> Result<()> {
        let jwt = proof.get("credentials").and_then(serde_json::Value::as_str).context("missing fresh credential")?;
        let signature =
            proof.get("signature").and_then(serde_json::Value::as_str).context("missing fresh signature")?;
        let account = auth::account_key(&self.dir)?;
        let verified = ants_proto::verify_user_jwt(jwt, [account.as_str()], auth::now()?)?;
        if verified.id != *human || verified.public_key == current || !verified.is_admin() {
            bail!("fresh proof is not a distinct, previously bound admin credential of the approver");
        }
        let issued = issued::issued(&self.dir)?;
        if !issued.iter().any(|i| {
            i.key == verified.public_key && i.name == human.as_str() && i.admin && i.kind == issued::Kind::Human
        }) || revoke::revoked(&self.dir)?.iter().any(|i| i.key == verified.public_key)
        {
            bail!("fresh credential is not standing");
        }
        verified
            .check_signature(&[b"ants-registration-fresh-v1\n".as_slice(), challenge.as_bytes()].concat(), signature)?;
        Ok(())
    }

    fn approver(&self, call: &RegistrationCall) -> Result<(UserId, String, String)> {
        self.approver_inner(call).map_err(|error| Denied(format!("{error:#}")).into())
    }

    fn approver_inner(&self, call: &RegistrationCall) -> Result<(UserId, String, String)> {
        let jwt =
            call.headers.get("authorization").and_then(|v| v.strip_prefix("Ants-Device ")).context("no device")?;
        let account = auth::account_key(&self.dir)?;
        let verified = ants_proto::verify_user_jwt(jwt, [account.as_str()], auth::now()?)?;
        let timestamp = call.headers.get("x-ants-timestamp").context("no timestamp")?;
        let nonce = call.headers.get("x-ants-nonce").context("no nonce")?;
        let signature = call.headers.get("x-ants-signature").context("no signature")?;
        let at = DateTime::parse_from_rfc3339(timestamp)?.with_timezone(&Utc);
        if (Utc::now() - at).num_milliseconds().abs() > 120_000 {
            bail!("stale device signature");
        }
        if Uuid::parse_str(nonce)?.get_version_num() != 4 {
            bail!("invalid nonce");
        }
        verified.check_signature(
            &ants_proto::api::signing_bytes(&call.method, &call.path, &call.body, timestamp, nonce),
            signature,
        )?;
        let finding = Finding::from_jwt(jwt)?;
        if finding.kind != Kind::Human || verified.id.is_reserved() {
            bail!("not a human member");
        }
        if revoke::revoked(&self.dir)?.iter().any(|i| i.key == verified.public_key) {
            bail!("revoked approver");
        }
        if !issued::issued(&self.dir)?
            .iter()
            .any(|i| i.key == verified.public_key && i.name == verified.id.as_str() && i.kind == issued::Kind::Human)
        {
            bail!("approver is not a standing member");
        }
        Ok((verified.id, verified.public_key, jwt.into()))
    }

    fn approve(&self, entry: &mut Entry, human: &UserId, admin: bool) -> Result<()> {
        let (name, key, xkey, web, label) = match &entry.request {
            RegistrationRequest::Native(r) => {
                (&r.request.name, &r.request.public_key, r.request.xkey.clone(), false, r.request.label.clone())
            }
            RegistrationRequest::Web(r) => (&r.name, &r.public_key, None, true, None),
        };
        let registration = signer_registration(&self.config)?;
        let lifetime = registration.as_ref().map_or_else(
            || {
                if web {
                    ants_daemon::config::registration::DEFAULT_WEB_TTL
                } else {
                    ants_daemon::config::registration::DEFAULT_REGISTRATION_TTL
                }
            },
            |r| r.lifetime(web),
        );
        let new = auth::Registered {
            label: label.as_deref(),
            github: entry.github.clone(),
            grant: Some(Grant::Approval(human.to_string())),
            expires_at: Some(auth::now()? + lifetime.as_secs()),
            web,
            admin,
            ..auth::Registered::default()
        };
        let permissions = Permissions::for_human_device(name, web).with_js_domain(self.domain.as_ref());
        let (jwt, _, record) = auth::Issue::new(&self.dir, name, issued::Kind::Human, permissions)
            .with(&new)
            .for_key_unrecorded(key, xkey.as_ref())?;
        entry.issuance = Some(record);
        if web {
            let challenge = BASE64URL_NOPAD.encode(Uuid::new_v4().as_bytes());
            let expires_at = Utc::now() + Duration::from_mins(5);
            entry.state = RegistrationState::Approved { challenge, expires_at: expires_at.timestamp() };
            entry.jwt = Some(jwt);
            entry.expires = expires_at;
        } else {
            let RegistrationRequest::Native(r) = &entry.request else { unreachable!() };
            let recipient = XKey::from_public_key(&r.request.reply_xkey)?;
            let sealed = self.seal.seal(&serde_json::to_vec(&LoginAnswer::Signed { jwt })?, &recipient)?;
            entry.state = RegistrationState::Native {
                reply: LoginReply {
                    name: name.clone(),
                    public_key: key.clone(),
                    sender: self.seal.public_key(),
                    sealed: BASE64URL_NOPAD.encode(&sealed),
                },
            };
            entry.consumed = true;
        }
        entry.decided = true;
        entry.waiting = false;
        Ok(())
    }

    fn redeem(&self, call: &RegistrationCall, id: &str) -> Result<RegistrationResponse> {
        let proof: WebRedemption = serde_json::from_slice(&call.body)?;
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = state.entries.get(id).filter(|e| e.colony == call.colony) else {
            return Ok(problem(ErrorCode::NotFound));
        };
        let RegistrationRequest::Web(request) = &entry.request else {
            return Ok(problem(ErrorCode::Forbidden));
        };
        let RegistrationState::Approved { challenge, expires_at } = &entry.state else {
            return Ok(problem(ErrorCode::Forbidden));
        };
        if entry.consumed || *expires_at <= Utc::now().timestamp() || *challenge != proof.challenge {
            return Ok(problem(ErrorCode::Forbidden));
        }
        let expires = DateTime::from_timestamp(*expires_at, 0).context("invalid expiry")?;
        let signed = registration_signing_bytes(
            &entry.colony,
            id,
            request.name.as_str(),
            &request.public_key,
            challenge,
            expires,
        )
        .context("invalid signing bytes")?;
        auth::check_signature(&request.public_key, &signed, &proof.signature)?;
        let mut entry = entry.clone();
        let jwt = entry.jwt.take().context("approved web registration has no JWT")?;
        entry.consumed = true;
        entry.state = RegistrationState::Pending;
        if let Err(error) = self.persist_entry(&mut state, id, entry) {
            tracing::error!(%error, %id, "persisting web redemption");
            return Ok(problem(ErrorCode::Unavailable));
        }
        Ok(RegistrationResponse::json(200, WebCredentials { jwt }))
    }

    fn provider(&self, id: String, request: LoginRequest, registration: Registration) {
        let this = self.clone();
        tokio::spawn(async move {
            let mut completing = false;
            let answer = async {
                let github = Github::new(Some(&registration))?;
                let code = github.device_code(&registration.client_id).await?;
                let expires = Utc::now() + Duration::from_secs(code.expires_in);
                this.update(
                    &id,
                    RegistrationState::Native {
                        reply: this.sealed(
                            &request,
                            LoginAnswer::Verify {
                                url: code.verification_uri.clone(),
                                user_code: code.user_code.clone(),
                                expires_at: expires.min(request.expires_at),
                            },
                        )?,
                    },
                    false,
                )?;
                let token = tokio::time::timeout(
                    request.expires_at.signed_duration_since(Utc::now()).to_std()?,
                    github.signed_in(&registration.client_id, &code),
                )
                .await??;
                let user = github.user(&token, &registration).await?;
                crate::signing::binding::check_in(
                    &this.dir,
                    &request.name,
                    &user.account(),
                    crate::signing::binding::Binder::Signer,
                )?;
                let standing = issued::standing_approval(&issued::issued(&this.dir)?, request.name.as_str(), user.id);
                if let Some(grant) = registration.grant(&user).or(standing) {
                    let permissions =
                        Permissions::for_human_device(&request.name, false).with_js_domain(this.domain.as_ref());
                    let new = auth::Registered {
                        label: request.label.as_deref(),
                        github: Some(user.account()),
                        grant: Some(grant),
                        expires_at: Some(auth::now()? + registration.ttl.as_secs()),
                        ..auth::Registered::default()
                    };
                    let (jwt, _, record) = auth::Issue::new(&this.dir, &request.name, issued::Kind::Human, permissions)
                        .with(&new)
                        .for_key_unrecorded(&request.public_key, request.xkey.as_ref())?;
                    let state =
                        RegistrationState::Native { reply: this.sealed(&request, LoginAnswer::Signed { jwt })? };
                    completing = true;
                    this.provider_complete(&id, state, record)?;
                } else {
                    this.update(
                        &id,
                        RegistrationState::Native {
                            reply: this.sealed(
                                &request,
                                LoginAnswer::Waiting {
                                    login: user.login.clone(),
                                    reason: "a human of the bus decides".into(),
                                },
                            )?,
                        },
                        false,
                    )?;
                    this.waiting(&id, user.account())?;
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(error) = answer {
                tracing::warn!(%error, "provider registration failed");
                if !completing
                    && let Ok(reply) = this.sealed(&request, LoginAnswer::Refused { reason: format!("{error:#}") })
                {
                    let _ = this.update(&id, RegistrationState::Native { reply }, true);
                }
            }
        });
    }

    fn sealed(&self, request: &LoginRequest, answer: LoginAnswer) -> Result<LoginReply> {
        let recipient = XKey::from_public_key(&request.reply_xkey)?;
        let sealed = self.seal.seal(&serde_json::to_vec(&answer)?, &recipient)?;
        Ok(LoginReply {
            name: request.name.clone(),
            public_key: request.public_key.clone(),
            sender: self.seal.public_key(),
            sealed: BASE64URL_NOPAD.encode(&sealed),
        })
    }

    fn provider_complete(&self, id: &str, state: RegistrationState, record: issued::Issued) -> Result<()> {
        let _calls = self.calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut current = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = current.entries.get(id).context("registration missing")?;
        if entry.consumed || entry.decided || entry.expires <= Utc::now() {
            drop(current);
            return self.ensure(id);
        }
        let mut entry = entry.clone();
        entry.waiting = false;
        entry.state = state;
        entry.decided = true;
        entry.consumed = true;
        entry.issuance = Some(record);
        self.persist_entry(&mut current, id, entry)?;
        drop(current);
        self.ensure(id)
    }

    fn update(&self, id: &str, state: RegistrationState, terminal: bool) -> Result<()> {
        let _calls = self.calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut current = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = current.entries.get_mut(id).context("registration missing")?;
        if entry.consumed || entry.decided || entry.expires <= Utc::now() {
            return Ok(());
        }
        entry.waiting = false;
        entry.state = state;
        entry.decided |= terminal;
        entry.consumed |= terminal;
        self.persist(&current)
    }

    fn waiting(&self, id: &str, github: GithubAccount) -> Result<()> {
        let _calls = self.calls.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let waiting = state.entries.values().filter(|e| e.waiting && e.expires > Utc::now()).count();
        let entry = state.entries.get_mut(id).context("registration missing")?;
        if entry.decided || entry.consumed {
            return Ok(());
        }
        if waiting >= super::MAX_WAITING_REGISTRATIONS {
            bail!("too many registrations wait for a human already");
        }
        entry.waiting = true;
        entry.github = Some(github);
        self.persist(&state)
    }

    fn persist(&self, state: &State) -> Result<()> {
        if self.transaction.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.persist_disk(state)
    }

    fn ensure(&self, id: &str) -> Result<()> {
        let mut state = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = state.entries.get_mut(id) else {
            return Ok(());
        };
        let Some(record) = entry.issuance.as_ref().filter(|_| !entry.issuance_recorded) else {
            return Ok(());
        };
        let known = issued::issued(&self.dir)?;
        if !known.iter().any(|i| i.key == record.key && i.name == record.name && i.device == record.device) {
            #[cfg(test)]
            if self.fail_before_record.swap(false, Ordering::SeqCst) {
                bail!("injected registration failure before issuance");
            }
            issued::record(&self.dir, record)?;
        }
        #[cfg(test)]
        if self.fail_after_record.swap(false, Ordering::SeqCst) {
            bail!("injected final registration write failure after issuance");
        }
        entry.issuance_recorded = true;
        if let Err(error) = self.persist_disk(&state) {
            state.entries.get_mut(id).context("registration missing")?.issuance_recorded = false;
            return Err(error);
        }
        Ok(())
    }

    fn persist_entry(&self, state: &mut State, id: &str, entry: Entry) -> Result<()> {
        let previous = std::mem::replace(state.entries.get_mut(id).context("registration missing")?, entry);
        if let Err(error) = self.persist_disk(state) {
            state.entries.insert(id.into(), previous);
            return Err(error);
        }
        Ok(())
    }

    fn persist_disk(&self, state: &State) -> Result<()> {
        let path = self.dir.join("registrations.json");
        let temp = path.with_extension("tmp");
        std::fs::write(&temp, serde_json::to_vec(state)?)?;
        std::fs::rename(temp, path)?;
        Ok(())
    }
}

impl Entry {
    fn request_key(&self) -> &str {
        match &self.request {
            RegistrationRequest::Native(r) => &r.request.public_key,
            RegistrationRequest::Web(r) => &r.public_key,
        }
    }
}

fn problem(code: ErrorCode) -> RegistrationResponse {
    RegistrationResponse::json(code.status(), ants_proto::api::Problem::new(code))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nkeys::KeyPair;

    fn call(colony: &str, method: &str, path: &str, body: impl Serialize) -> RegistrationCall {
        let mut headers = std::collections::BTreeMap::new();
        if method == "POST" && (path.ends_with("/registrations") || path.ends_with("/decision")) {
            headers.insert("idempotency-key".into(), Uuid::now_v7().to_string());
        }
        RegistrationCall {
            colony: colony.into(),
            method: method.into(),
            path: path.into(),
            headers,
            body: serde_json::to_vec(&body).unwrap(),
        }
    }

    fn setup() -> (Registrations, String, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("ants-registration-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        auth::init(&dir).unwrap();
        let config = dir.join("config.toml");
        std::fs::write(&config, "").unwrap();
        let registrations = Registrations::new(&dir, &config, None).unwrap();
        let colony = auth::account_key(&dir).unwrap();
        (registrations, colony, dir)
    }

    fn native(name: &str, admin: bool) -> (RegistrationRequest, KeyPair, XKey) {
        let key = KeyPair::new_user();
        let recipient = XKey::new();
        let xkey = XKey::new();
        let mut request = LoginRequest::new(name.parse().unwrap(), key.public_key(), recipient.public_key());
        request.xkey = Some(auth::device_key(&xkey).unwrap());
        let native = ants_proto::api::NativeRegistration { request: request.clone(), admin };
        request.signature = auth::sign(&key, &native.signed()).unwrap();
        (RegistrationRequest::Native(ants_proto::api::NativeRegistration { request, admin }), key, recipient)
    }

    fn signed(call: &mut RegistrationCall, jwt: &str, key: &KeyPair) {
        let timestamp = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let nonce = Uuid::new_v4().to_string();
        call.headers.insert("authorization".into(), format!("Ants-Device {jwt}"));
        call.headers.insert("x-ants-timestamp".into(), timestamp.clone());
        call.headers.insert("x-ants-nonce".into(), nonce.clone());
        call.headers.insert(
            "x-ants-signature".into(),
            BASE64URL_NOPAD.encode(
                &key.sign(&ants_proto::api::signing_bytes(&call.method, &call.path, &call.body, &timestamp, &nonce))
                    .unwrap(),
            ),
        );
    }

    fn member(dir: &Path, name: &str, web: bool, admin: bool) -> (String, KeyPair) {
        let key = KeyPair::new_user();
        let id = name.parse().unwrap();
        let jwt = auth::Issue::new(dir, &id, issued::Kind::Human, Permissions::for_human_device(&id, web))
            .with(&auth::Registered { web, admin, ..Default::default() })
            .for_key(&key.public_key(), None)
            .unwrap()
            .0;
        (jwt, key)
    }

    async fn registered(registrations: &Registrations, colony: &str, request: RegistrationRequest) -> String {
        let path = format!("/v1/colonies/{colony}/registrations");
        let response = registrations.call(&call(colony, "POST", &path, request)).await;
        assert_eq!(response.status, 201);
        serde_json::from_slice::<RegistrationCreated>(&response.body).unwrap().id
    }

    async fn decide(
        registrations: &Registrations,
        colony: &str,
        id: &str,
        jwt: &str,
        key: &KeyPair,
        decision: RegistrationDecisionKind,
    ) -> RegistrationResponse {
        let path = format!("/v1/colonies/{colony}/registrations/{id}/decision");
        let mut request = call(colony, "POST", &path, RegistrationDecision { id: id.into(), decision });
        signed(&mut request, jwt, key);
        registrations.call(&request).await
    }

    #[tokio::test]
    async fn decisions_are_idempotent_and_web_decision_is_separate_from_redemption() {
        let (registrations, colony, dir) = setup();
        let (alice, a) = member(&dir, "alice", false, false);
        let (bob, b) = member(&dir, "bob", false, false);
        let pending = KeyPair::new_user();
        let request = RegistrationRequest::Web(ants_proto::api::WebRegistration {
            name: "carol".parse().unwrap(),
            public_key: pending.public_key(),
            web: true,
        });
        let path = format!("/v1/colonies/{colony}/registrations");
        let mut create = call(&colony, "POST", &path, &request);
        create.headers.insert("idempotency-key".into(), Uuid::now_v7().to_string());
        let first = registrations.call(&create).await;
        assert_eq!(first.status, 201);
        assert_eq!(registrations.call(&create).await, first);
        let mut changed = create.clone();
        changed.body = serde_json::to_vec(
            &serde_json::json!({"name":"carol","public_key":pending.public_key(),"web":true,"extra":1}),
        )
        .unwrap();
        assert_eq!(registrations.call(&changed).await.status, 409);
        let id = serde_json::from_slice::<RegistrationCreated>(&first.body).unwrap().id;
        let decision_path = format!("{path}/{id}/decision");
        let mut approval = call(
            &colony,
            "POST",
            &decision_path,
            RegistrationDecision {
                id: id.clone(),
                decision: RegistrationDecisionKind::Approve { grant: NonAdminGrant::Web },
            },
        );
        approval.headers.insert("idempotency-key".into(), Uuid::now_v7().to_string());
        signed(&mut approval, &alice, &a);
        let result = registrations.call(&approval).await;
        assert_eq!(result.status, 200);
        let mut retry = approval.clone();
        signed(&mut retry, &alice, &a);
        assert_eq!(registrations.call(&retry).await, result);
        let mut conflict = approval.clone();
        conflict.body = serde_json::to_vec(&RegistrationDecision {
            id: id.clone(),
            decision: RegistrationDecisionKind::Refuse { reason: "other".into() },
        })
        .unwrap();
        signed(&mut conflict, &alice, &a);
        assert_eq!(registrations.call(&conflict).await.status, 409);
        let mut competing = conflict.clone();
        competing.headers.insert("idempotency-key".into(), Uuid::now_v7().to_string());
        signed(&mut competing, &bob, &b);
        assert_eq!(registrations.call(&competing).await.status, 410);
        let poll = registrations.call(&call(&colony, "GET", &format!("{path}/{id}"), ())).await;
        let RegistrationState::Approved { challenge, expires_at } =
            serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap().state
        else {
            panic!("not approved")
        };
        let bytes = registration_signing_bytes(
            &colony,
            &id,
            "carol",
            &pending.public_key(),
            &challenge,
            DateTime::from_timestamp(expires_at, 0).unwrap(),
        )
        .unwrap();
        let proof = WebRedemption { challenge, signature: BASE64URL_NOPAD.encode(&pending.sign(&bytes).unwrap()) };
        assert_eq!(
            registrations.call(&call(&colony, "POST", &format!("{path}/{id}/redeem"), &proof)).await.status,
            200
        );
        assert_eq!(
            registrations.call(&call(&colony, "POST", &format!("{path}/{id}/redeem"), &proof)).await.status,
            403
        );
        let issued = issued::issued(&dir).unwrap();
        assert_eq!(issued.iter().filter(|i| i.key == pending.public_key()).count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn web_approves_only_ordinary_devices_and_redeems_once() {
        let (registrations, colony, dir) = setup();
        let (jwt, key) = member(&dir, "alice", true, false);
        let (request, _, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device }
            )
            .await
            .status,
            200
        );
        let (request, _, _) = native("carol", true);
        let id = registered(&registrations, &colony, request).await;
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &key,
                RegistrationDecisionKind::RequestAdmin { grant: AdminGrant::Admin }
            )
            .await
            .status,
            403
        );
        let web_key = KeyPair::new_user();
        let request = RegistrationRequest::Web(ants_proto::api::WebRegistration {
            name: "dan".parse().unwrap(),
            public_key: web_key.public_key(),
            web: true,
        });
        let id = registered(&registrations, &colony, request).await;
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Web }
            )
            .await
            .status,
            200
        );
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        let response = registrations.call(&call(&colony, "GET", &path, ())).await;
        let RegistrationState::Approved { challenge, expires_at } =
            serde_json::from_slice::<RegistrationPoll>(&response.body).unwrap().state
        else {
            panic!("missing approval")
        };
        let bytes = registration_signing_bytes(
            &colony,
            &id,
            "dan",
            &web_key.public_key(),
            &challenge,
            DateTime::from_timestamp(expires_at, 0).unwrap(),
        )
        .unwrap();
        let proof = WebRedemption { challenge, signature: BASE64URL_NOPAD.encode(&web_key.sign(&bytes).unwrap()) };
        let redeem = format!("{path}/redeem");
        assert_eq!(registrations.call(&call(&colony, "POST", &redeem, &proof)).await.status, 200);
        assert_eq!(registrations.call(&call(&colony, "POST", &redeem, &proof)).await.status, 403);
        let after = registrations.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(after.status, 410, "consumed web approvals never appear pending again");
        let list = format!("/v1/colonies/{colony}/registrations");
        let mut list = call(&colony, "GET", &list, ());
        signed(&mut list, &jwt, &key);
        let pending = registrations.call(&list).await;
        assert!(!String::from_utf8(pending.body).unwrap().contains(&id));
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().expires = Utc::now() - Duration::from_secs(1);
        }
        assert_eq!(registrations.call(&call(&colony, "GET", &path, ())).await.status, 410);
        let (other, _, _) = native("erin", false);
        registered(&registrations, &colony, other).await;
        assert_eq!(registrations.call(&call(&colony, "GET", &path, ())).await.status, 404);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn refused_web_registration_polls_its_reason_until_expiry_and_gone_until_pruned() {
        let (registrations, colony, dir) = setup();
        let (jwt, approver) = member(&dir, "alice", false, false);
        let key = KeyPair::new_user();
        let request = RegistrationRequest::Web(ants_proto::api::WebRegistration {
            name: "bob".parse().unwrap(),
            public_key: key.public_key(),
            web: true,
        });
        let id = registered(&registrations, &colony, request.clone()).await;
        let root = format!("/v1/colonies/{colony}/registrations");
        let duplicate = registrations.call(&call(&colony, "POST", &root, &request)).await;
        assert_eq!(duplicate.status, 200);
        assert_eq!(serde_json::from_slice::<RegistrationCreated>(&duplicate.body).unwrap().id, id);
        let changed = RegistrationRequest::Web(ants_proto::api::WebRegistration {
            name: "carol".parse().unwrap(),
            public_key: key.public_key(),
            web: true,
        });
        let conflict = registrations.call(&call(&colony, "POST", &root, changed)).await;
        assert_eq!(conflict.status, 409);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&conflict.body).unwrap()["code"], "conflict");
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        let before = registrations.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(before.status, 200);
        assert_eq!(serde_json::from_slice::<RegistrationPoll>(&before.body).unwrap().state, RegistrationState::Pending);
        let reason = "not a member";
        let refused = decide(
            &registrations,
            &colony,
            &id,
            &jwt,
            &approver,
            RegistrationDecisionKind::Refuse { reason: reason.into() },
        )
        .await;
        assert_eq!(refused.status, 200);
        assert_eq!(
            serde_json::from_slice::<RegistrationDecisionReply>(&refused.body).unwrap(),
            RegistrationDecisionReply::Accepted { id: id.clone() }
        );
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        for _ in 0..2 {
            let poll = reopened.call(&call(&colony, "GET", &path, ())).await;
            assert_eq!(poll.status, 200);
            assert_eq!(
                serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap(),
                RegistrationPoll { id: id.clone(), state: RegistrationState::Refused { reason: reason.into() } }
            );
        }
        let again = decide(
            &reopened,
            &colony,
            &id,
            &jwt,
            &approver,
            RegistrationDecisionKind::Refuse { reason: "again".into() },
        )
        .await;
        assert_eq!(again.status, 410);
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&again.body).unwrap()["code"], "gone");
        {
            let mut state = reopened.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().expires = Utc::now() - Duration::from_secs(1);
            reopened.persist_disk(&state).unwrap();
        }
        let expired = reopened.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(expired.status, 410);
        assert_eq!(
            serde_json::from_slice::<ants_proto::api::Problem>(&expired.body).unwrap(),
            ants_proto::api::Problem::new(ErrorCode::Gone)
        );
        let (other, _, _) = native("carol", false);
        registered(&reopened, &colony, other).await;
        let pruned = reopened.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(pruned.status, 404);
        assert_eq!(
            serde_json::from_slice::<ants_proto::api::Problem>(&pruned.body).unwrap(),
            ants_proto::api::Problem::new(ErrorCode::NotFound)
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn native_refusal_and_terminal_answer_keep_their_polling_behavior() {
        let (registrations, colony, dir) = setup();
        let (jwt, key) = member(&dir, "alice", false, false);
        let (request, _, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, RegistrationDecisionKind::Refuse { reason: "no".into() })
                .await
                .status,
            200
        );
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().expires = Utc::now() - Duration::from_secs(1);
            registrations.persist_disk(&state).unwrap();
        }
        let poll = call(&colony, "GET", &path, ());
        let response = registrations.call(&poll).await;
        assert_eq!(response.status, 200);
        assert!(matches!(
            serde_json::from_slice::<RegistrationPoll>(&response.body).unwrap().state,
            RegistrationState::Refused { reason } if reason == "no"
        ));
        let (request, _, _) = native("carol", false);
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device }
            )
            .await
            .status,
            200
        );
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().expires = Utc::now() - Duration::from_secs(1);
            registrations.persist_disk(&state).unwrap();
        }
        let response = registrations.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(response.status, 200);
        assert!(matches!(
            serde_json::from_slice::<RegistrationPoll>(&response.body).unwrap().state,
            RegistrationState::Native { .. }
        ));
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().expires = Utc::now() - Duration::from_mins(6);
            registrations.persist_disk(&state).unwrap();
        }
        let (request, _, _) = native("dan", false);
        registered(&registrations, &colony, request).await;
        assert_eq!(registrations.call(&call(&colony, "GET", &path, ())).await.status, 404);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn web_redemption_refuses_wrong_colonies_substituted_keys_and_concurrent_replays() {
        let (registrations, colony, dir) = setup();
        let (jwt, approver) = member(&dir, "alice", false, false);
        let key = KeyPair::new_user();
        let request = RegistrationRequest::Web(ants_proto::api::WebRegistration {
            name: "bob".parse().unwrap(),
            public_key: key.public_key(),
            web: true,
        });
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        assert_eq!(registrations.call(&call("Awrong", "GET", &path, ())).await.status, 404);
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &approver,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Web }
            )
            .await
            .status,
            200
        );
        let poll = registrations.call(&call(&colony, "GET", &path, ())).await;
        let RegistrationState::Approved { challenge, expires_at } =
            serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap().state
        else {
            panic!("missing approval")
        };
        let expiry = DateTime::from_timestamp(expires_at, 0).unwrap();
        let bytes = registration_signing_bytes(&colony, &id, "bob", &key.public_key(), &challenge, expiry).unwrap();
        let substituted = KeyPair::new_user();
        let forged = WebRedemption {
            challenge: challenge.clone(),
            signature: BASE64URL_NOPAD.encode(&substituted.sign(&bytes).unwrap()),
        };
        let redeem = format!("{path}/redeem");
        assert_eq!(registrations.call(&call(&colony, "POST", &redeem, &forged)).await.status, 400);
        let wrong = WebRedemption {
            challenge: challenge.clone(),
            signature: BASE64URL_NOPAD.encode(
                &key.sign(
                    &registration_signing_bytes("Awrong", &id, "bob", &key.public_key(), &challenge, expiry).unwrap(),
                )
                .unwrap(),
            ),
        };
        assert_eq!(registrations.call(&call(&colony, "POST", &redeem, &wrong)).await.status, 400);
        let proof = WebRedemption { challenge, signature: BASE64URL_NOPAD.encode(&key.sign(&bytes).unwrap()) };
        let wrong_colony = call("Awrong", "POST", &redeem, &proof);
        assert_eq!(registrations.call(&wrong_colony).await.status, 404);
        let (first, second) = (call(&colony, "POST", &redeem, &proof), call(&colony, "POST", &redeem, &proof));
        let (a, b) = tokio::join!(registrations.call(&first), registrations.call(&second));
        let mut statuses = [a.status, b.status];
        statuses.sort();
        assert_eq!(statuses, [200, 403]);
        let accepted = if a.status == 200 { a } else { b };
        let credentials: WebCredentials = serde_json::from_slice(&accepted.body).unwrap();
        assert_eq!(
            ants_proto::verify_user_jwt(&credentials.jwt, [colony.as_str()], auth::now().unwrap()).unwrap().public_key,
            key.public_key()
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn admin_grant_needs_a_fresh_explicit_approver_proof() {
        let (registrations, colony, dir) = setup();
        let (jwt, key) = member(&dir, "alice", false, true);
        let (fresh_jwt, fresh) = member(&dir, "alice", false, true);
        let (other_jwt, other) = member(&dir, "bob", false, true);
        let (request, _, _) = native("carol", true);
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}/decision");
        let mut missing = call(&colony, "POST", &path, serde_json::json!({"id": id, "decision": "request_admin"}));
        signed(&mut missing, &jwt, &key);
        assert_eq!(registrations.call(&missing).await.status, 400);
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device }
            )
            .await
            .status,
            403
        );
        let response = decide(
            &registrations,
            &colony,
            &id,
            &jwt,
            &key,
            RegistrationDecisionKind::RequestAdmin { grant: AdminGrant::Admin },
        )
        .await;
        let RegistrationDecisionReply::Challenge { challenge } = serde_json::from_slice(&response.body).unwrap() else {
            panic!("missing challenge")
        };
        let proof = |jwt: &str, key: &KeyPair, value: &str| serde_json::json!({"credentials":jwt,"signature":BASE64URL_NOPAD.encode(&key.sign(&[b"ants-registration-fresh-v1\n".as_slice(), value.as_bytes()].concat()).unwrap())});
        let confirm = |proof| RegistrationDecisionKind::ConfirmAdmin {
            grant: AdminGrant::Admin,
            challenge: challenge.challenge.clone(),
            proof,
        };
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, confirm(proof(&other_jwt, &other, &challenge.challenge)))
                .await
                .status,
            403
        );
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, confirm(proof(&fresh_jwt, &fresh, "wrong"))).await.status,
            403
        );
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, confirm(proof(&jwt, &key, &challenge.challenge)))
                .await
                .status,
            403
        );
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().challenge.as_mut().unwrap().expires_at =
                Utc::now() - Duration::from_secs(1);
        }
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, confirm(proof(&fresh_jwt, &fresh, &challenge.challenge)))
                .await
                .status,
            403
        );
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().challenge.as_mut().unwrap().expires_at = challenge.expires_at;
        }
        assert_eq!(
            decide(&registrations, "Awrong", &id, &jwt, &key, confirm(proof(&fresh_jwt, &fresh, &challenge.challenge)))
                .await
                .status,
            404
        );
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, confirm(proof(&fresh_jwt, &fresh, &challenge.challenge)))
                .await
                .status,
            200
        );
        assert_eq!(
            decide(&registrations, &colony, &id, &jwt, &key, confirm(proof(&fresh_jwt, &fresh, &challenge.challenge)))
                .await
                .status,
            410
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn an_unissued_human_cannot_approve_a_registration() {
        let (registrations, colony, dir) = setup();
        let (jwt, key) = member(&dir, "alice", false, false);
        let path = format!("/v1/colonies/{colony}/registrations");
        let (request, _, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        std::fs::write(dir.join("issued.jsonl"), "").unwrap();
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &jwt,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
            )
            .await
            .status,
            403
        );
        let mut list = call(&colony, "GET", &path, ());
        signed(&mut list, &jwt, &key);
        assert_eq!(registrations.call(&list).await.status, 403);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn provider_free_native_approval() {
        let (registrations, colony, dir) = setup();
        let member = KeyPair::new_user();
        let (jwt, _) = auth::Issue::new(
            &dir,
            &"alice".parse().unwrap(),
            issued::Kind::Human,
            Permissions::for_human_device(&"alice".parse().unwrap(), false),
        )
        .for_key(&member.public_key(), None)
        .unwrap();
        let (request, _, recipient) = native("bob", false);
        let path = format!("/v1/colonies/{colony}/registrations");
        let created = registrations.call(&call(&colony, "POST", &path, &request)).await;
        assert_eq!(created.status, 201);
        let id = serde_json::from_slice::<RegistrationCreated>(&created.body).unwrap().id;
        let decision_path = format!("{path}/{id}/decision");
        let decision = RegistrationDecision {
            id: id.clone(),
            decision: RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
        };
        let mut call = call(&colony, "POST", &decision_path, decision);
        let timestamp = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let nonce = Uuid::new_v4().to_string();
        call.headers.insert("authorization".into(), format!("Ants-Device {jwt}"));
        call.headers.insert("x-ants-timestamp".into(), timestamp.clone());
        call.headers.insert("x-ants-nonce".into(), nonce.clone());
        call.headers.insert(
            "x-ants-signature".into(),
            BASE64URL_NOPAD.encode(
                &member
                    .sign(&ants_proto::api::signing_bytes("POST", &decision_path, &call.body, &timestamp, &nonce))
                    .unwrap(),
            ),
        );
        assert_eq!(registrations.call(&call).await.status, 200);
        let poll = registrations.call(&self::call(&colony, "GET", &format!("{path}/{id}"), ())).await;
        let poll: RegistrationPoll = serde_json::from_slice(&poll.body).unwrap();
        let RegistrationState::Native { reply } = poll.state else { panic!("missing sealed answer") };
        let sender = XKey::from_public_key(&reply.sender).unwrap();
        let opened = recipient.open(&BASE64URL_NOPAD.decode(reply.sealed.as_bytes()).unwrap(), &sender).unwrap();
        assert!(matches!(serde_json::from_slice(&opened).unwrap(), LoginAnswer::Signed { .. }));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn an_outside_policy_approval_records_the_verified_provider_and_stands_for_the_name() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let (request, pending, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        registrations.waiting(&id, GithubAccount { id: 42, login: "octocat".into() }).unwrap();
        let path = format!("/v1/colonies/{colony}/registrations");
        let mut list = call(&colony, "GET", &path, ());
        signed(&mut list, &alice, &key);
        let listed = registrations.call(&list).await;
        assert_eq!(listed.status, 200);
        let page: ants_proto::api::RegistrationPage = serde_json::from_slice(&listed.body).unwrap();
        assert_eq!(page.items[0].github, Some(ants_proto::api::RegistrationGithub { id: 42, login: "octocat".into() }));
        let answer = decide(
            &registrations,
            &colony,
            &id,
            &alice,
            &key,
            RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
        )
        .await;
        assert_eq!(answer.status, 200);
        let issued = issued::issued(&dir).unwrap();
        let device = issued.iter().find(|i| i.key == pending.public_key()).unwrap();
        assert_eq!(device.github, Some(GithubAccount { id: 42, login: "octocat".into() }));
        assert_eq!(device.grant, Some(Grant::Approval("alice".into())));
        assert_eq!(issued::standing_approval(&issued, "bob", 42), Some(Grant::Approval("alice".into())));
        assert_eq!(issued::standing_approval(&issued, "bob", 43), None);
        let (request, _, _) = native("bob", false);
        let second = registered(&registrations, &colony, request).await;
        assert_ne!(id, second);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn failed_persistence_rolls_back_creation_and_decision_without_issuance() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let path = format!("/v1/colonies/{colony}/registrations");
        let (request, target, _) = native("bob", false);
        let create = call(&colony, "POST", &path, &request);
        let (existing, _, _) = native("carol", false);
        registered(&registrations, &colony, existing).await;
        let temp = dir.join("registrations.tmp");
        std::fs::create_dir(&temp).unwrap();
        assert_eq!(registrations.call(&create).await.status, 503);
        std::fs::remove_dir(&temp).unwrap();
        let created = registrations.call(&create).await;
        assert_eq!(created.status, 201);
        assert_eq!(registrations.call(&create).await, created);
        let id = serde_json::from_slice::<RegistrationCreated>(&created.body).unwrap().id;
        let decision = format!("{path}/{id}/decision");
        let mut approve = call(
            &colony,
            "POST",
            &decision,
            RegistrationDecision {
                id: id.clone(),
                decision: RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
            },
        );
        signed(&mut approve, &alice, &key);
        std::fs::create_dir(&temp).unwrap();
        assert_eq!(registrations.call(&approve).await.status, 503);
        assert!(!issued::issued(&dir).unwrap().iter().any(|i| i.key == target.public_key()));
        std::fs::remove_dir(&temp).unwrap();
        assert_eq!(registrations.call(&approve).await.status, 200);
        assert_eq!(registrations.call(&approve).await.status, 200);
        let poll = registrations.call(&call(&colony, "GET", &format!("{path}/{id}"), ())).await;
        assert!(matches!(
            serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap().state,
            RegistrationState::Native { .. }
        ));
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn final_write_failure_after_issuance_recovers_on_reopen_and_retry() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let (request, target, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}/decision");
        let mut approval = call(
            &colony,
            "POST",
            &path,
            RegistrationDecision {
                id: id.clone(),
                decision: RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
            },
        );
        signed(&mut approval, &alice, &key);
        registrations.fail_after_record.store(true, Ordering::SeqCst);
        assert_eq!(registrations.call(&approval).await.status, 503);
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        let mut retry = approval.clone();
        signed(&mut retry, &alice, &key);
        let recovered = reopened.call(&retry).await;
        assert_eq!(recovered.status, 200);
        assert_eq!(reopened.call(&retry).await, recovered);
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn decision_issuance_before_append_recovers_on_reopen_and_poll_without_a_decision_retry() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let (request, target, recipient) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        let mut approval = call(
            &colony,
            "POST",
            &format!("{path}/decision"),
            RegistrationDecision {
                id: id.clone(),
                decision: RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device },
            },
        );
        signed(&mut approval, &alice, &key);
        registrations.fail_before_record.store(true, Ordering::SeqCst);
        assert_eq!(registrations.call(&approval).await.status, 503);
        assert!(!issued::issued(&dir).unwrap().iter().any(|i| i.key == target.public_key()));
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        let poll = reopened.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(poll.status, 200);
        let RegistrationState::Native { reply } = serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap().state
        else {
            panic!("missing native answer");
        };
        let sender = XKey::from_public_key(&reply.sender).unwrap();
        let opened = recipient.open(&BASE64URL_NOPAD.decode(reply.sealed.as_bytes()).unwrap(), &sender).unwrap();
        assert!(matches!(serde_json::from_slice(&opened).unwrap(), LoginAnswer::Signed { .. }));
        assert_eq!(reopened.call(&call(&colony, "GET", &path, ())).await, poll);
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        assert_eq!(reopened.call(&approval).await.status, 200);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn live_append_failure_gates_web_poll_and_redemption_and_recovers_without_pruning() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let target = KeyPair::new_user();
        let request = RegistrationRequest::Web(ants_proto::api::WebRegistration {
            name: "bob".parse().unwrap(),
            public_key: target.public_key(),
            web: true,
        });
        let id = registered(&registrations, &colony, request).await;
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        registrations.fail_before_record.store(true, Ordering::SeqCst);
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &alice,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Web }
            )
            .await
            .status,
            503
        );
        let (challenge, expires) = {
            let state = registrations.state.lock().unwrap();
            let entry = &state.entries[&id];
            let RegistrationState::Approved { challenge, expires_at } = &entry.state else { panic!("not approved") };
            (challenge.clone(), *expires_at)
        };
        let bytes = registration_signing_bytes(
            &colony,
            &id,
            "bob",
            &target.public_key(),
            &challenge,
            DateTime::from_timestamp(expires, 0).unwrap(),
        )
        .unwrap();
        let proof = WebRedemption { challenge, signature: BASE64URL_NOPAD.encode(&target.sign(&bytes).unwrap()) };
        let issued_path = dir.join("issued.jsonl");
        let backup = dir.join("issued.backup");
        std::fs::rename(&issued_path, &backup).unwrap();
        std::fs::create_dir(&issued_path).unwrap();
        assert_eq!(registrations.call(&call(&colony, "GET", &path, ())).await.status, 503);
        assert_eq!(registrations.call(&call(&colony, "POST", &format!("{path}/redeem"), &proof)).await.status, 503);
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        assert_eq!(reopened.call(&call(&colony, "GET", &path, ())).await.status, 503);
        std::fs::remove_dir(&issued_path).unwrap();
        std::fs::rename(&backup, &issued_path).unwrap();
        let poll = reopened.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(poll.status, 200);
        let RegistrationState::Approved { challenge, expires_at } =
            serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap().state
        else {
            panic!("not approved");
        };
        let bytes = registration_signing_bytes(
            &colony,
            &id,
            "bob",
            &target.public_key(),
            &challenge,
            DateTime::from_timestamp(expires_at, 0).unwrap(),
        )
        .unwrap();
        let proof = WebRedemption { challenge, signature: BASE64URL_NOPAD.encode(&target.sign(&bytes).unwrap()) };
        assert_eq!(reopened.call(&call(&colony, "POST", &format!("{path}/redeem"), &proof)).await.status, 200);
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn expired_issuance_is_not_pruned_until_recorded() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let (request, target, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        registrations.fail_before_record.store(true, Ordering::SeqCst);
        assert_eq!(
            decide(
                &registrations,
                &colony,
                &id,
                &alice,
                &key,
                RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device }
            )
            .await
            .status,
            503
        );
        {
            let mut state = registrations.state.lock().unwrap();
            state.entries.get_mut(&id).unwrap().expires = Utc::now() - Duration::from_mins(10);
            registrations.persist_disk(&state).unwrap();
        }
        let (other, _, _) = native("carol", false);
        registered(&registrations, &colony, other).await;
        assert!(registrations.state.lock().unwrap().entries.contains_key(&id));
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        assert!(reopened.state.lock().unwrap().entries[&id].issuance_recorded);
        let (other, _, _) = native("dan", false);
        registered(&reopened, &colony, other).await;
        assert!(!reopened.state.lock().unwrap().entries.contains_key(&id));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn provider_initial_persistence_failure_is_unpublished_and_append_failure_recovers_on_poll() {
        let (registrations, colony, dir) = setup();
        let (request, target, recipient) = native("bob", false);
        let RegistrationRequest::Native(native) = &request else { panic!("not native") };
        let state = RegistrationState::Native {
            reply: registrations.sealed(&native.request, LoginAnswer::Signed { jwt: "signed".into() }).unwrap(),
        };
        let id = registered(&registrations, &colony, request).await;
        let record = issued::Issued::new(&target.public_key(), "bob", issued::Kind::Human, None).unwrap();
        let temp = dir.join("registrations.tmp");
        std::fs::create_dir(&temp).unwrap();
        assert!(registrations.provider_complete(&id, state.clone(), record.clone()).is_err());
        let entry = registrations.state.lock().unwrap().entries[&id].clone();
        assert!(matches!(entry.state, RegistrationState::Pending));
        assert!(!entry.decided && !entry.consumed && entry.issuance.is_none());
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        assert!(matches!(reopened.state.lock().unwrap().entries[&id].state, RegistrationState::Pending));
        std::fs::remove_dir(&temp).unwrap();
        reopened.fail_before_record.store(true, Ordering::SeqCst);
        assert!(reopened.provider_complete(&id, state, record).is_err());
        assert!(!issued::issued(&dir).unwrap().iter().any(|i| i.key == target.public_key()));
        let reopened = Registrations::new(&dir, &dir.join("config.toml"), None).unwrap();
        let path = format!("/v1/colonies/{colony}/registrations/{id}");
        let poll = reopened.call(&call(&colony, "GET", &path, ())).await;
        assert_eq!(poll.status, 200);
        let RegistrationState::Native { reply } = serde_json::from_slice::<RegistrationPoll>(&poll.body).unwrap().state
        else {
            panic!("missing native answer");
        };
        let sender = XKey::from_public_key(&reply.sender).unwrap();
        let opened = recipient.open(&BASE64URL_NOPAD.decode(reply.sealed.as_bytes()).unwrap(), &sender).unwrap();
        assert!(matches!(serde_json::from_slice(&opened).unwrap(), LoginAnswer::Signed { jwt } if jwt == "signed"));
        assert_eq!(issued::issued(&dir).unwrap().iter().filter(|i| i.key == target.public_key()).count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_provider_completion_cannot_issue_after_a_terminal_decision() {
        let (registrations, colony, dir) = setup();
        let (alice, key) = member(&dir, "alice", false, false);
        let (request, target, _) = native("bob", false);
        let id = registered(&registrations, &colony, request).await;
        let response = decide(
            &registrations,
            &colony,
            &id,
            &alice,
            &key,
            RegistrationDecisionKind::Refuse { reason: "no".into() },
        )
        .await;
        assert_eq!(response.status, 200);
        let record = issued::Issued::new(&target.public_key(), "bob", issued::Kind::Human, None).unwrap();
        registrations.provider_complete(&id, RegistrationState::Pending, record).unwrap();
        assert!(!issued::issued(&dir).unwrap().iter().any(|i| i.key == target.public_key()));
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn http_service_relays_unsigned_creation_and_signed_decisions_to_the_signer() {
        use ants_daemon::bus::relayed;
        use futures::StreamExt as _;
        let Some(server) = crate::test_support::Server::start() else { return };
        let dir = server.dir().join("auth");
        let config = server.dir().join("registration.toml");
        std::fs::write(&config, "").unwrap();
        let registrations = Registrations::new(&dir, &config, None).unwrap();
        let colony = auth::account_key(&dir).unwrap();
        let signer = auth::signer_creds(&dir, None).unwrap();
        let client = async_nats::ConnectOptions::with_credentials(&signer).unwrap().connect(&server.url).await.unwrap();
        let mut requests = relayed::subscribe(&client, ants_proto::subject::REGISTRATION_API).await.unwrap();
        client.flush().await.unwrap();
        let answer = tokio::spawn(async move {
            while let Some(message) = requests.next().await {
                let call = serde_json::from_slice(&message.payload).unwrap();
                let response = registrations.call(&call).await;
                if let Some(reply) = message.reply {
                    client.publish(reply, serde_json::to_vec(&response).unwrap().into()).await.unwrap();
                    client.flush().await.unwrap();
                }
            }
        });
        let key = KeyPair::new_user();
        let jwt = auth::sign_server(&dir, None, &key.public_key()).unwrap();
        let creds = server.dir().join("server.creds");
        auth::replace_creds(&creds, &jwt, &key, None).unwrap();
        let state = server.dir().join("service-state");
        let service = ants_server::Service::new(ants_server::Config::parse(&format!(
            "[server]\nlisten = \"127.0.0.1:0\"\ncolony = \"{colony}\"\nnats = \"{}\"\ncreds = \"{}\"\nstate_dir = \"{}\"",
            server.url, creds.display(), state.display()
        )).unwrap()).unwrap();
        let listener = service.bind().await.unwrap();
        let address = listener.local_addr().unwrap();
        let running = service.clone();
        let listener = tokio::spawn(async move { running.accept(listener).await.unwrap() });
        let base = format!("http://{address}/v1/colonies/{colony}/registrations");
        let (request, _, _) = native("bob", false);
        let (status, response) = crate::http::fetch(
            hyper::Method::POST,
            &base,
            &[("idempotency-key", Uuid::now_v7().to_string())],
            Some(("application/json", serde_json::to_vec(&request).unwrap())),
            4096,
        )
        .await
        .unwrap();
        assert_eq!(status, hyper::StatusCode::CREATED);
        let id = serde_json::from_slice::<RegistrationCreated>(&response).unwrap().id;
        let (jwt, key) = member(&dir, "alice", false, false);
        let path = format!("/v1/colonies/{colony}/registrations/{id}/decision");
        let decision =
            RegistrationDecision { id, decision: RegistrationDecisionKind::Approve { grant: NonAdminGrant::Device } };
        let mut call = call(&colony, "POST", &path, &decision);
        signed(&mut call, &jwt, &key);
        let mut headers: Vec<_> = call.headers.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
        headers.push(("idempotency-key", Uuid::new_v4().to_string()));
        let (status, _) = crate::http::fetch(
            hyper::Method::POST,
            &format!("http://{address}{path}"),
            &headers,
            Some(("application/json", call.body)),
            4096,
        )
        .await
        .unwrap();
        assert_eq!(status, hyper::StatusCode::OK);
        listener.abort();
        answer.abort();
    }
}
