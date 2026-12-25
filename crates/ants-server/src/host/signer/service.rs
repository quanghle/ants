//! Per-colony connections and the NATS effects of hosted credential operations.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ants_daemon::bus::{self, relayed};
use ants_daemon::records::direct_kv::{DirectKv, Lookup};
use ants_proto::{
    DEVICES_BUCKET, DeviceId, DeviceRevocation, ENROLL_INBOX, EnrollReply, EnrollRequest, HUMANS_BUCKET, HumanEntry,
    Permissions, RenewReply, RenewRequest, UserId, device_entry_key, revoked_device_key, subject,
};
use anyhow::{Context as _, Result, ensure};
use async_nats::{ConnectOptions, jetstream};
use data_encoding::BASE64URL_NOPAD;
use futures::StreamExt as _;
use nkeys::KeyPair;
use rusqlite::{OptionalExtension as _, TransactionBehavior, params};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify};

use super::envelope::Kind;
use super::{Config, db, enrollment, issuing, lifecycle, manager, rpc};
use crate::{auth, host::operator::accounts::Revoked};

const SESSION: Duration = Duration::from_mins(5);

pub(super) struct Signer {
    pub(super) config: Config,
    pub(super) db: db::Store,
    operator: rpc::OperatorClient,
    locks: [Mutex<()>; 64],
    colonies_changed: Notify,
}

impl Signer {
    pub(super) async fn open(config: Config) -> Result<Arc<Self>> {
        let db = db::Store::open(&config.db, config.kek.clone()).await?;
        let operator = rpc::OperatorClient::new(&config)?;
        Ok(Arc::new(Self {
            config,
            db,
            operator,
            locks: std::array::from_fn(|_| Mutex::new(())),
            colonies_changed: Notify::new(),
        }))
    }

    pub(super) async fn lock(&self, id: &str) -> tokio::sync::MutexGuard<'_, ()> {
        use std::hash::{DefaultHasher, Hash as _, Hasher as _};
        let mut hash = DefaultHasher::new();
        id.hash(&mut hash);
        self.locks[hash.finish() as usize % self.locks.len()].lock().await
    }

    pub(super) fn changed(&self) {
        self.colonies_changed.notify_one();
    }

    async fn connect(&self, id: &str, permissions: Permissions) -> Result<async_nats::Client> {
        let id = id.to_owned();
        let options = self
            .db
            .run(move |conn, kek| {
                let colony = db::colony(conn, &id)?;
                colony.require_live()?;
                let user = Arc::new(KeyPair::new_user());
                let jwt = auth::user_jwt(
                    &colony.key(kek, Kind::Bus)?,
                    &user.public_key(),
                    "hosted-signer",
                    permissions,
                    json!({}),
                    Some(auth::now()? + 2 * SESSION.as_secs()),
                )?;
                Ok(ConnectOptions::with_jwt(jwt, move |nonce| {
                    let user = user.clone();
                    async move {
                        tokio::task::spawn_blocking(move || user.sign(&nonce))
                            .await
                            .map_err(async_nats::AuthError::new)?
                            .map_err(async_nats::AuthError::new)
                    }
                }))
            })
            .await?;
        options
            .name("ants-host-signer")
            .custom_inbox_prefix(ENROLL_INBOX)
            .client_capacity(128)
            .subscription_capacity(128)
            .reconnect_delay_callback(super::jitter)
            .connect(&self.config.nats)
            .await
            .context(rpc::Unavailable("connecting to the colony"))
    }

    pub(super) async fn human(&self, id: &str, request: issuing::Human) -> Result<issuing::Signed> {
        let (colony_id, device) = (id.to_owned(), request.clone());
        let signed = self
            .db
            .run(move |conn, key| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                db::colony(&tx, &colony_id)?.require_active()?;
                let signed = issuing::human(&tx, key, &colony_id, &request, None)?;
                tx.commit()?;
                Ok(signed)
            })
            .await?;
        if device.xkey.is_some() {
            self.publish_device(id, &device.name, &device.device_id, &signed.jwt).await?;
        }
        Ok(signed)
    }

    async fn publish_device(&self, id: &str, human: &UserId, device: &DeviceId, jwt: &str) -> Result<()> {
        let entry = device_entry_key(human, device);
        let (colony_id, name, device_id) = (id.to_owned(), human.to_string(), device.to_string());
        let latest: Option<String> = self
            .db
            .run(move |conn, _| {
                Ok(conn
                    .query_row(
                        "SELECT jwt FROM issued WHERE colony_id=?1 AND json_extract(record,'$.name')=?2
                    AND json_extract(record,'$.device')=?3 ORDER BY rowid DESC LIMIT 1",
                        params![colony_id, name, device_id],
                        |row| row.get(0),
                    )
                    .optional()?)
            })
            .await?;
        if latest.as_deref() != Some(jwt) {
            return Ok(());
        }
        let permissions = Permissions {
            publish: vec![subject::kv(DEVICES_BUCKET, &entry)],
            subscribe: vec![format!("{ENROLL_INBOX}.>")],
        };
        let js = jetstream::new(self.connect(id, permissions).await?);
        DirectKv::new(&js, None, DEVICES_BUCKET).await?.put(&entry, jwt.as_bytes()).await
    }

    pub(super) async fn bootstrap(&self, id: &str, request: Bootstrap) -> Result<Value> {
        ensure!(request.owner.web && !request.owner.admin, "bootstrap requires a browser device");
        let mut roles = (0, 0);
        for service in &request.services {
            match service.role {
                issuing::ServiceRole::Keeper => roles.0 += 1,
                issuing::ServiceRole::ChannelManager => roles.1 += 1,
                issuing::ServiceRole::Forge | issuing::ServiceRole::Host => {}
            }
        }
        ensure!(roles == (1, 1), "bootstrap requires one keeper and one channel manager key");
        let colony_id = id.to_owned();
        let owner = request.owner.name.clone();
        let (signed, active) = self
            .db
            .run(move |conn, kek| {
                let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let active = db::colony(&tx, &colony_id)?.is_active();
                let hash = ring::digest::digest(&ring::digest::SHA256, &serde_json::to_vec(&request)?);
                tx.execute("INSERT OR IGNORE INTO bootstrap VALUES (?1,?2)", params![colony_id, hash.as_ref()])?;
                let existing: Vec<u8> =
                    tx.query_row("SELECT hash FROM bootstrap WHERE colony_id=?1", [&colony_id], |row| row.get(0))?;
                ensure!(existing == hash.as_ref(), "the colony has a different bootstrap request");
                let owner = issuing::human(&tx, kek, &colony_id, &request.owner, None)?;
                let services = request
                    .services
                    .iter()
                    .map(|s| issuing::service(&tx, kek, &colony_id, s))
                    .collect::<Result<Vec<_>>>()?;
                tx.commit()?;
                Ok((json!({ "owner": owner, "services": services }), active))
            })
            .await?;
        if active {
            return Ok(signed);
        }
        let permissions = Permissions {
            publish: vec![
                "$JS.API.>".into(),
                subject::human_entry(&owner),
                subject::kv(ants_proto::IDENTITIES_BUCKET, ants_proto::INCARNATION_KEY),
            ],
            subscribe: vec![format!("{ENROLL_INBOX}.>")],
        };
        let js = jetstream::new(self.connect(id, permissions.clone()).await?);
        ants_daemon::hub::init_hosted(&js, |subject| permissions.publishes(subject))
            .await
            .context(rpc::Unavailable("initializing the colony hub"))?;
        let humans = DirectKv::new(&js, None, HUMANS_BUCKET).await?;
        humans.create(owner.as_str(), serde_json::to_vec(&HumanEntry::new(owner.clone()))?).await?;
        let id = id.to_owned();
        self.db.run(move |conn, _| db::activate(conn, &id)).await?;
        self.changed();
        Ok(signed)
    }

    pub(super) async fn revoke(&self, id: &str, request: lifecycle::Revoke) -> Result<Value> {
        let colony_id = id.to_owned();
        let revocations = self.db.run(move |conn, _| lifecycle::revoke(conn, &colony_id, request)).await?;
        self.publish_revocations(id, &revocations).await
    }

    pub(super) async fn revoke_person(
        &self,
        person: ants_proto::accounts::PersonId,
        request: ants_proto::Uuid,
    ) -> Result<Value> {
        let colonies = self.db.run(move |conn, _| lifecycle::revoke_person(conn, person, request)).await?;
        let mut failures = Vec::new();
        let mut results = serde_json::Map::new();
        for id in colonies.into_keys() {
            let _guard = self.lock(&id).await;
            let colony = id.clone();
            let current = self.db.run(move |conn, _| lifecycle::refresh_person(conn, &colony, person, request)).await;
            let outcome = match current {
                Ok(revocations) => self.publish_revocations(&id, &revocations).await,
                Err(error) => Err(error),
            };
            match outcome {
                Ok(value) => {
                    results.insert(id, value);
                }
                Err(error) => failures.push(format!("{id}: {error:#}")),
            }
        }
        if !failures.is_empty() {
            return Err(anyhow::anyhow!(rpc::Unavailable("person revocation propagation failed")))
                .context(failures.join("; "));
        }
        Ok(Value::Object(results))
    }

    async fn publish_revocations(&self, id: &str, revocations: &lifecycle::Revocations) -> Result<Value> {
        let bus: Vec<_> = revocations
            .revoked
            .iter()
            .map(|r| Revoked { key: r.key.clone(), revoked_at: r.revoked_at, expires_at: r.expires_at })
            .collect();
        let path = format!("/internal/v1/accounts/{}/revocations", revocations.bus);
        let payload = json!({ "bus": bus });
        let (operator, directory, server) = tokio::join!(
            self.operator.post(&path, &payload),
            Box::pin(self.record_revocations(id, revocations)),
            self.report_server(id, revocations),
        );
        let operator = operator.context(rpc::Unavailable("pushing the colony revocations"))?;
        directory.context(rpc::Unavailable("recording device revocations on the colony hub"))?;
        self.clear_human_entries(id, revocations)
            .await
            .context(rpc::Unavailable("clearing person records on the colony hub"))?;
        if !revocations.assistants.is_empty() {
            let js = jetstream::new(self.connect(id, Permissions::for_device_revoker()).await?);
            for assistant in &revocations.assistants {
                ants_daemon::profile::identity::forget(&js, None, assistant)
                    .await
                    .with_context(|| format!("retiring assistant {assistant} on the colony hub"))
                    .context(rpc::Unavailable("retiring assistant identities on the colony hub"))?;
            }
        }
        server.context(rpc::Unavailable("reporting device revocations to ants-server"))?;
        Ok(operator)
    }

    async fn report_server(&self, id: &str, revocations: &lifecycle::Revocations) -> Result<()> {
        if revocations.revoked.is_empty() {
            return Ok(());
        }
        let Some(base) = &self.config.server_url else {
            anyhow::bail!("ants-server revocation endpoint is not configured");
        };
        let (id, bus) = (id.to_owned(), revocations.bus.clone());
        let (key, jwt) = self
            .db
            .run(move |conn, kek| {
                let colony = db::colony(conn, &id)?;
                let bus = colony.bus.clone();
                let account = colony.key(kek, Kind::Bus)?;
                let seed = zeroize::Zeroizing::new(auth::seed(&account)?);
                let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, seed.as_bytes());
                let derived = ring::hmac::sign(&key, format!("ants-hosted-signer-revocation-v1\0{bus}").as_bytes());
                let bytes: [u8; 32] = derived.as_ref().try_into().context("deriving signer request key")?;
                let key = KeyPair::new_from_raw(nkeys::KeyPairType::User, bytes)?;
                let jwt = auth::user_jwt(
                    &account,
                    &key.public_key(),
                    "signer",
                    Permissions::for_enroll_approver(),
                    json!({ "tags": [ants_proto::SIGNER_TAG] }),
                    Some(auth::now()? + 300),
                )?;
                Ok((key, jwt))
            })
            .await?;
        let path = format!("/v1/colonies/{bus}/revocations");
        let url = format!("{}{path}", base.trim_end_matches('/'));
        for report in &revocations.revoked {
            let body = serde_json::to_vec(&DeviceRevocation {
                key: report.key.clone(),
                revoked_at: report.revoked_at,
                name: None,
                device: None,
                role: None,
                epoch: None,
            })?;
            let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            let nonce = ants_proto::Uuid::new_v4().to_string();
            let signature = BASE64URL_NOPAD
                .encode(&key.sign(&ants_proto::api::signing_bytes("POST", &path, &body, &timestamp, &nonce))?);
            let id = ants_proto::Uuid::new_v5(
                &ants_proto::Uuid::NAMESPACE_URL,
                format!("{bus}:{}:{}", report.key, report.revoked_at).as_bytes(),
            );
            let (status, answer) = tokio::time::timeout(
                Duration::from_secs(10),
                ants_operator::fetch_http(
                    hyper::Method::POST,
                    &url,
                    &[
                        ("authorization", format!("Ants-Device {jwt}")),
                        ("x-ants-timestamp", timestamp),
                        ("x-ants-nonce", nonce),
                        ("x-ants-signature", signature),
                        ("idempotency-key", id.to_string()),
                    ],
                    Some(("application/json", body)),
                    64 * 1024,
                ),
            )
            .await
            .context("ants-server revocation acknowledgement timed out")??;
            ensure!(status.is_success(), "ants-server revocation acknowledgement failed: {status}");
            let answer: Value = serde_json::from_slice(&answer)?;
            ensure!(
                answer["key"] == report.key && answer["epoch"].as_u64().is_some_and(|epoch| epoch > 0),
                "ants-server returned no revocation acknowledgement"
            );
        }
        Ok(())
    }

    async fn record_revocations(&self, id: &str, revocations: &lifecycle::Revocations) -> Result<()> {
        let js = jetstream::new(self.connect(id, Permissions::for_device_revoker()).await?);
        let devices = DirectKv::new(&js, None, DEVICES_BUCKET).await?;
        for entry in &revocations.revoked {
            let value = DeviceRevocation {
                key: entry.key.clone(),
                revoked_at: entry.revoked_at,
                name: None,
                device: None,
                role: None,
                epoch: None,
            };
            devices.put(revoked_device_key(&value.key), serde_json::to_vec(&value)?).await?;
        }
        self.clear_device_entries(id, &devices, revocations).await?;
        Ok(())
    }

    async fn clear_human_entries(&self, id: &str, revocations: &lifecycle::Revocations) -> Result<()> {
        if revocations.offboard.is_empty() {
            return Ok(());
        }
        let mut permissions = Permissions { publish: Vec::new(), subscribe: Vec::new() };
        for human in &revocations.offboard {
            auth::merge_permissions(&mut permissions, Permissions::for_human_offboarder(human));
        }
        let js = jetstream::new(self.connect(id, permissions).await?);
        let humans = DirectKv::new(&js, None, HUMANS_BUCKET).await?;
        for name in &revocations.offboard {
            for key in [
                ants_proto::assistant_grant_key(name),
                ants_proto::pre_allow_key(name),
                ants_proto::confirmations_key(name),
                name.to_string(),
            ] {
                humans.delete(&key).await.with_context(|| format!("deleting {key} from {HUMANS_BUCKET}"))?;
            }
        }
        Ok(())
    }

    async fn clear_device_entries(
        &self,
        id: &str,
        devices: &DirectKv,
        revocations: &lifecycle::Revocations,
    ) -> Result<()> {
        let mut stale = Vec::new();
        for (entry, keys) in &revocations.device_entries {
            let (found, revision) = devices.lookup_last(entry).await?;
            if let Lookup::Value(jwt) = found
                && let Ok(jwt) = std::str::from_utf8(&jwt)
                && let Ok(claims) = auth::verified(jwt)
                && claims.iss == revocations.bus
                && keys.contains(&claims.sub)
            {
                stale.push((entry, revision));
            }
        }
        for chunk in stale.chunks(crate::people::devices::ENTRIES_A_REMOVER) {
            let entries: Vec<_> = chunk.iter().map(|(entry, _)| (*entry).clone()).collect();
            let js = jetstream::new(self.connect(id, Permissions::for_device_entry_remover(&entries)).await?);
            let devices = DirectKv::new(&js, None, DEVICES_BUCKET).await?;
            for (entry, revision) in chunk {
                devices.delete_expecting(entry, *revision, None).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn connections(self: Arc<Self>) -> Result<()> {
        let mut running = HashMap::new();
        let mut jobs = tokio::task::JoinSet::new();
        loop {
            let active: HashSet<_> = self.db.run(|conn, _| db::active(conn)).await?.into_iter().collect();
            running.retain(|id, task: &mut tokio::task::AbortHandle| {
                if active.contains(id) && !task.is_finished() {
                    true
                } else {
                    task.abort();
                    false
                }
            });
            for id in active {
                running.entry(id.clone()).or_insert_with(|| {
                    let signer = self.clone();
                    jobs.spawn(async move { signer.colony_loop(&id).await })
                });
            }
            tokio::select! {
                () = self.colonies_changed.notified() => {},
                task = jobs.join_next(), if !jobs.is_empty() => {
                    if let Some(Err(error)) = task && error.is_panic() {
                        tracing::error!(%error, "hosted colony connection task failed");
                    }
                }
            }
        }
    }

    async fn colony_loop(&self, id: &str) {
        let mut attempt = 0usize;
        let mut pending = manager::Pending::default();
        loop {
            tokio::time::sleep(super::jitter(attempt)).await;
            let started = Instant::now();
            if let Err(error) = self.listen(id, &mut pending).await {
                tracing::warn!(%id, %error, "hosted colony signing connection ended");
                attempt = if started.elapsed() > Duration::from_mins(1) { 0 } else { attempt.saturating_add(1) };
            } else {
                attempt = 0;
            }
        }
    }

    pub(super) fn template_file(&self, id: &str) -> Option<std::path::PathBuf> {
        self.config.templates_dir.as_ref().map(|dir| dir.join(format!("{id}.toml")))
    }

    async fn connection(&self, id: &str) -> Result<async_nats::Client> {
        let mut permissions = Permissions::for_enroll_approver();
        auth::merge_permissions(&mut permissions, Permissions::for_account_holder());
        permissions.publish.extend([
            format!("$JS.API.DIRECT.GET.{}", subject::kv_stream(ants_proto::TEAMS_BUCKET)),
            format!("$JS.API.DIRECT.GET.{}", subject::kv_stream(ants_proto::IDENTITIES_BUCKET)),
        ]);
        self.connect(id, permissions).await
    }

    async fn watch(client: &async_nats::Client) -> Result<[relayed::Heard; 3]> {
        Ok([
            relayed::subscribe(client, subject::ALL_RENEW_REQUESTS).await?,
            relayed::subscribe(client, subject::ALL_ENROLL_REQUESTS).await?,
            relayed::subscribe(client, subject::ALL_ANT_REQUESTS).await?,
        ])
    }

    #[cfg(test)]
    pub(super) async fn measure_connection(&self, id: &str) -> Result<(async_nats::Client, [relayed::Heard; 3])> {
        let client = self.connection(id).await?;
        let subscriptions = Self::watch(&client).await?;
        client.flush().await?;
        Ok((client, subscriptions))
    }

    async fn listen(&self, id: &str, pending: &mut manager::Pending) -> Result<()> {
        let client = self.connection(id).await?;
        let [mut renewals, mut enrollments, mut management] = Self::watch(&client).await?;
        let record = ants_proto::AccountHolder {
            machine: "hosted-signer".parse()?,
            hostname: self.config.directory_service.clone(),
            version: ants_proto::ANTS_VERSION.into(),
            updated_at: chrono::Utc::now(),
        };
        let js = jetstream::new(client.clone());
        let holder = async {
            DirectKv::new(&js, None, ants_proto::MACHINES_BUCKET)
                .await?
                .put(ants_proto::ACCOUNT_HOLDER_KEY, serde_json::to_vec(&record)?)
                .await
        };
        if let Err(error) = holder.await {
            tracing::debug!(%id, %error, "could not record the hosted account holder");
        }
        let mut approval_tick = tokio::time::interval(Duration::from_secs(1));
        approval_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let expiry = tokio::time::sleep(SESSION + super::jitter(5));
        tokio::pin!(expiry);
        loop {
            tokio::select! {
                () = &mut expiry => return Ok(()),
                _ = approval_tick.tick(), if !pending.is_empty() => {
                    if let Err(error) = pending.look(self, id, &client).await {
                        tracing::debug!(%id, %error, "hosted approvals could not be read");
                    }
                }
                message = management.next() => {
                    let message = message.context("reconnect for manager requests")?;
                    if let Err(error) = pending.request(self, id, &client, message).await {
                        tracing::debug!(%id, %error, "hosted manager request did not complete");
                    }
                }
                message = enrollments.next() => {
                    let message = message.context("reconnect for enrollments")?;
                    if let Err(error) = self.enroll(id, &client, message).await {
                        tracing::debug!(%id, %error, "hosted enrollment did not complete");
                    }
                }
                message = renewals.next() => {
                    let message = message.context("reconnect for renewals")?;
                    if let Err(error) = self.renew(id, &client, message).await {
                        tracing::debug!(%id, %error, "hosted renewal did not complete");
                    }
                }
            }
        }
    }

    async fn enroll(&self, id: &str, client: &async_nats::Client, message: async_nats::Message) -> Result<()> {
        let request: EnrollRequest = serde_json::from_slice(&message.payload)?;
        request.check_subject(&message.subject)?;
        let _guard = self.lock(id).await;
        let (colony_id, wanted) = (id.to_owned(), request.clone());
        let proof = self.db.run(move |conn, _| enrollment::prove(conn, &colony_id, &wanted)).await?;
        let evaluated = self.evaluate_enrollment(id, request.clone(), proof, client).await;
        let reply = match evaluated {
            Ok(enrollment::Decision::Reply(reply)) => reply,
            Ok(enrollment::Decision::Retire(keys)) => {
                let push_error = if keys.is_empty() {
                    None
                } else {
                    self.revoke(id, enrollment::revocations(keys.clone())).await.err().map(|error| error.to_string())
                };
                enrollment::retired(&request, keys, push_error)
            }
            Err(error) if bus::passing(&error) || error.is::<rusqlite::Error>() => return Err(error),
            Err(error) => EnrollReply::Rejected {
                ant: request.ant,
                public_key: Some(request.public_key),
                reason: Some(error.to_string()),
            },
        };
        client.publish(reply.subject(), serde_json::to_vec(&reply)?.into()).await?;
        Ok(())
    }

    async fn evaluate_enrollment(
        &self,
        id: &str,
        request: EnrollRequest,
        proof: enrollment::Proof,
        client: &async_nats::Client,
    ) -> Result<enrollment::Decision> {
        let js = jetstream::new(client.clone());
        let identity = match request.order.as_deref().map(|order| &order.op) {
            Some(ants_proto::AdminOp::Move { check: false, .. }) => {
                ants_daemon::profile::identity::Identity::new(&js, None, &request.ant).await?.read_kept().await?
            }
            Some(ants_proto::AdminOp::Add { .. } | ants_proto::AdminOp::Clone { .. }) => {
                crate::teams::check_no_team_read(&js, None, &request.ant).await?;
                None
            }
            _ => None,
        };
        let colony_id = id.to_owned();
        self.db
            .run(move |conn, kek| enrollment::decide(conn, kek, &colony_id, &request, proof, identity.as_ref()))
            .await
    }

    async fn renew(&self, id: &str, client: &async_nats::Client, message: async_nats::Message) -> Result<()> {
        let request: RenewRequest = serde_json::from_slice(&message.payload)?;
        request.check_subject(&message.subject)?;
        let _guard = self.lock(id).await;
        let (colony_id, wanted) = (id.to_owned(), request.clone());
        let template = self.template_file(id);
        let renewal =
            self.db.run(move |conn, kek| issuing::renew(conn, kek, &colony_id, &wanted, template.as_deref())).await?;
        let reply = match renewal {
            issuing::Renewal::Refused(reason) => RenewReply::refused(&request.name, &request.public_key, reason),
            issuing::Renewal::Signed(signed) => {
                let (_, body) = auth::verified_body(&signed.jwt)?;
                let tags = body["nats"]["tags"].as_array().context("missing credential tags")?;
                let tags = || tags.iter().filter_map(|tag| tag.as_str());
                if let Some(device) = DeviceId::from_tags(tags())
                    && ants_proto::DeviceKey::from_tags(tags()).is_some()
                {
                    self.publish_device(id, &request.name.parse()?, &device, &signed.jwt).await?;
                }
                RenewReply::signed(&request.name, &request.public_key, signed.jwt)
            }
        };
        client.publish(reply.subject(), serde_json::to_vec(&reply)?.into()).await?;
        Ok(())
    }
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Bootstrap {
    owner: issuing::Human,
    services: Vec<issuing::Service>,
}
