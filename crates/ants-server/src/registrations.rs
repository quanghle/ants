//! Registration and renewal relays. The account-key signer owns the registration state.

use std::collections::BTreeMap;
use std::time::Duration;

use ants_daemon::bus::relayed;
use ants_proto::api::{ErrorCode, RegistrationCall, RegistrationCreated, RegistrationResponse};
use ants_proto::{RenewReply, RenewRequest, subject};
use anyhow::Context as _;
use futures::StreamExt as _;
use http_body_util::{BodyExt as _, Full};
use hyper::body::Bytes;
use hyper::header::HeaderValue;
use hyper::{Response, StatusCode, header};

use crate::{ApiResult, Body, Service, failure};

impl Service {
    pub(crate) async fn registration_route(
        &self,
        route: &ants_proto::api::Route,
        head: &hyper::http::request::Parts,
        path: &str,
        body: hyper::body::Incoming,
        colony: Option<&str>,
    ) -> ApiResult<Response<Body>> {
        let body = http_body_util::Limited::new(body, 64 * 1024)
            .collect()
            .await
            .map_err(|error| {
                if error.is::<http_body_util::LengthLimitError>() {
                    failure(ErrorCode::PayloadTooLarge)
                } else {
                    failure(ErrorCode::InvalidRequest)
                }
            })?
            .to_bytes();
        if route.policy.auth == ants_proto::api::Auth::Device {
            let (principal, colony) = self.authenticate(head, path, &body, route)?;
            if crate::colony_path(path) != Some(colony.key.as_str()) {
                return Err(failure(ErrorCode::NotFound));
            }
            if !route.allows(Some(principal.role)) {
                return Err(failure(ErrorCode::Forbidden));
            }
            let epoch = colony.epoch();
            let result = self.registrations(head, path, &body, &colony.key).await?;
            colony.fence(&principal, epoch)?;
            return Ok(result);
        }
        self.registrations(head, path, &body, colony.unwrap_or_default()).await
    }

    pub(crate) async fn device_keys(
        &self,
        route: &ants_proto::api::Route,
        path: &str,
        body: &[u8],
        principal: &crate::listener_auth::Principal,
        colony: &crate::state::Colony,
    ) -> ApiResult<Response<Body>> {
        let (_client, js) = self.device_bus().await?;
        if route.method == "GET" {
            match js.get_stream(ants_proto::subject::kv_stream(ants_proto::DEVICES_BUCKET)).await {
                Ok(_) => {}
                Err(missing) if matches!(missing.kind(), async_nats::jetstream::context::GetStreamErrorKind::JetStream(e) if e.error_code() == async_nats::jetstream::ErrorCode::STREAM_NOT_FOUND) =>
                {
                    return crate::json(ants_proto::api::Page::<ants_proto::api::DeviceEntry> {
                        items: Vec::new(),
                        next_cursor: None,
                    });
                }
                Err(error) => return Err(unavailable(error)),
            }
            let kv = ants_daemon::records::direct_kv::DirectKv::new(
                &js,
                self.state.bus.as_ref().and_then(|b| b.js_domain.as_ref()),
                ants_proto::DEVICES_BUCKET,
            )
            .await
            .map_err(unavailable)?;
            let human = crate::query(path, "human").first().map(|v| crate::decode(v));
            let filter = if let Some(human) = human {
                let human: ants_proto::UserId = human.parse().map_err(|_| failure(ErrorCode::InvalidRequest))?;
                format!("{human}.*")
            } else {
                "*.*".into()
            };
            let keys = kv.keys(&filter).await.map_err(unavailable)?;
            let mut items = Vec::new();
            for key in keys {
                let Some((human, device)) = ants_proto::device_entry_of(&key) else {
                    continue;
                };
                let Some(value) = kv.get(&key).await.map_err(unavailable)? else {
                    continue;
                };
                let jwt = String::from_utf8(value).map_err(unavailable)?;
                if let Ok(verified) = ants_daemon::people::devices::verify(
                    &colony.key,
                    &human,
                    &device,
                    &jwt,
                    u64::try_from(chrono::Utc::now().timestamp()).unwrap_or_default(),
                ) {
                    if kv.get(ants_proto::revoked_device_key(&verified.user_key)).await.map_err(unavailable)?.is_some()
                    {
                        continue;
                    }
                    items.push(ants_proto::api::DeviceEntry { jwt });
                }
            }
            return crate::json(ants_proto::api::Page { items, next_cursor: None });
        }
        let parts: Vec<_> = path.split('/').collect();
        let human = parts.get(5).copied().unwrap_or_default();
        let device = parts.get(6).copied().unwrap_or_default();
        if !principal.owns(human) || principal.user.id.as_str() != human {
            return Err(failure(ErrorCode::NotYours));
        }
        let human: ants_proto::UserId = human.parse().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        let device: ants_proto::DeviceId = device.parse().map_err(|_| failure(ErrorCode::InvalidRequest))?;
        if principal.device != Some(device) {
            return Err(failure(ErrorCode::NotYours));
        }
        let entry: ants_proto::api::DeviceEntry =
            serde_json::from_slice(body).map_err(|_| failure(ErrorCode::InvalidRequest))?;
        ants_daemon::people::devices::verify(
            &colony.key,
            &human,
            &device,
            &entry.jwt,
            u64::try_from(chrono::Utc::now().timestamp()).unwrap_or_default(),
        )
        .map_err(|_| failure(ErrorCode::InvalidRequest))?;
        let current = ants_proto::verified_jwt(&entry.jwt).map_err(|_| failure(ErrorCode::InvalidRequest))?.0;
        if current.sub != principal.user.public_key {
            return Err(failure(ErrorCode::NotYours));
        }
        let kv = ants_daemon::hub::ensure_bucket(&js, ants_daemon::hub::Object::Devices).await.map_err(unavailable)?;
        kv.put(ants_proto::device_entry_key(&human, &device), Bytes::copy_from_slice(entry.jwt.as_bytes()))
            .await
            .map_err(unavailable)?;
        crate::json(entry)
    }

    async fn device_bus(&self) -> ApiResult<(async_nats::Client, async_nats::jetstream::Context)> {
        let bus = self.state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))?;
        ants_daemon::bus::connect_for_account(
            &bus.url,
            &bus.creds,
            bus.js_domain.as_ref(),
            &ants_proto::UserId::server(),
            "ants-server-devices",
            &bus.colony,
        )
        .await
        .map_err(unavailable)
    }

    pub(crate) async fn registrations(
        &self,
        head: &hyper::http::request::Parts,
        path: &str,
        body: &[u8],
        colony: &str,
    ) -> ApiResult<Response<Body>> {
        let mut headers = BTreeMap::new();
        for name in ["authorization", "x-ants-timestamp", "x-ants-nonce", "x-ants-signature", "idempotency-key"] {
            if let Some(value) = head.headers.get(name) {
                headers.insert(name.into(), value.to_str().map_err(|_| failure(ErrorCode::InvalidRequest))?.into());
            }
        }
        let call = RegistrationCall {
            colony: colony.into(),
            method: head.method.to_string(),
            path: path.into(),
            headers,
            body: body.to_vec(),
        };
        let client = self.registration_bus().await?;
        let id = uuid::Uuid::new_v4();
        let reply = format!("ants.registration.api.reply.{id}");
        let mut replies = relayed::subscribe(&client, reply.clone()).await.map_err(unavailable)?;
        client
            .publish_with_reply(
                subject::REGISTRATION_API,
                reply,
                serde_json::to_vec(&call).map_err(unavailable)?.into(),
            )
            .await
            .map_err(unavailable)?;
        client.flush().await.map_err(unavailable)?;
        let answer = tokio::time::timeout(Duration::from_secs(10), replies.next())
            .await
            .map_err(unavailable)?
            .context("registration relay closed")
            .map_err(unavailable)?;
        let answer: RegistrationResponse = serde_json::from_slice(&answer.payload).map_err(unavailable)?;
        let status = StatusCode::from_u16(answer.status).map_err(unavailable)?;
        let location = if head.method == hyper::Method::POST
            && matches!(status, StatusCode::OK | StatusCode::CREATED)
            && path.split('?').next().is_some_and(|path| path.ends_with("/registrations"))
        {
            let receipt: RegistrationCreated = serde_json::from_slice(&answer.body).map_err(unavailable)?;
            let base = path.split('?').next().unwrap_or_default();
            Some(HeaderValue::from_str(&format!("{base}/{}", receipt.id)).map_err(unavailable)?)
        } else {
            None
        };
        let mut response = Response::new(Body::new(Full::new(Bytes::from(answer.body))));
        *response.status_mut() = status;
        let content_type = if status.is_client_error() || status.is_server_error() {
            "application/problem+json"
        } else {
            "application/json"
        };
        response.headers_mut().insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
        response.headers_mut().insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE) {
            response.headers_mut().insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        if let Some(location) = location {
            response.headers_mut().insert(header::LOCATION, location);
        }
        Ok(response)
    }

    async fn registration_bus(&self) -> ApiResult<async_nats::Client> {
        let bus = self.state.bus.as_ref().ok_or_else(|| failure(ErrorCode::Unavailable))?;
        let (client, _) = ants_daemon::bus::connect_for_account(
            &bus.url,
            &bus.creds,
            bus.js_domain.as_ref(),
            &ants_proto::UserId::server(),
            "ants-server-registration",
            &bus.colony,
        )
        .await
        .map_err(unavailable)?;
        Ok(client)
    }

    pub(crate) async fn renewal(&self, request: &RenewRequest) -> ApiResult<RenewReply> {
        let client = self.registration_bus().await?;
        let mut replies =
            relayed::subscribe(&client, subject::renew_reply(&request.name)).await.map_err(unavailable)?;
        client
            .publish(request.subject(), serde_json::to_vec(request).map_err(unavailable)?.into())
            .await
            .map_err(unavailable)?;
        client.flush().await.map_err(unavailable)?;
        let answer = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(message) = replies.next().await {
                if let Ok(reply) = serde_json::from_slice::<RenewReply>(&message.payload)
                    && reply.name == request.name
                    && reply.public_key == request.public_key
                {
                    return Some(reply);
                }
            }
            None
        })
        .await
        .map_err(unavailable)?
        .ok_or_else(|| failure(ErrorCode::Unavailable))?;
        Ok(answer)
    }
}

fn unavailable(error: impl std::fmt::Display) -> Box<ants_proto::api::Problem> {
    tracing::warn!(%error, "registration relay failed");
    failure(ErrorCode::Unavailable)
}
