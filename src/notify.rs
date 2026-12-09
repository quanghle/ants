//! Notifications: queued with the change they tell of, in the same transaction, and sent to the members' webhooks
//! (Standard Webhooks, as `ants webhook serve` takes them) until they are accepted.

use std::{collections::BTreeSet, time::Duration};

use anyhow::{Context, Result, bail};
use data_encoding::BASE64;
use ring::hmac;
use serde_json::json;
use sqlx::AnyConnection;

use crate::{
    api::now_ms,
    config::Notify,
    server::{App, Reply, new_id},
};

/// Attempts before a delivery is given up, over about two days.
const ATTEMPTS: i64 = 60;

/// Queue what happened for each of `people` the config has a webhook for, except `by`, who did it.
/// A queue merge also goes to the person who armed it.
pub async fn queue(
    app: &App,
    db: &mut AnyConnection,
    people: &BTreeSet<String>,
    by: &str,
    kind: &str,
    text: &str,
) -> Reply<()> {
    for target in &app.config.notify {
        if target.user != "*" && ((target.user == by && kind != "merged") || !people.contains(&target.user)) {
            continue;
        }
        let payload = json!({ "kind": kind, "by": by, "text": text }).to_string();
        sqlx::query(
            "INSERT INTO deliveries (id, target, payload, attempts, next_at, state) VALUES ($1, $2, $3, 0, 0, 'due')",
        )
        .bind(new_id())
        .bind(&target.user)
        .bind(&payload)
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}

/// Send what is queued, for as long as the server runs.
pub async fn deliver(app: App) {
    loop {
        if let Err(e) = send_due(&app).await {
            tracing::error!("sending notifications: {e:#}");
        }
        let _ = tokio::time::timeout(Duration::from_secs(10), app.queued.notified()).await;
    }
}

async fn send_due(app: &App) -> Result<()> {
    let due: Vec<(String, String, String, i64)> = sqlx::query_as(
        "SELECT id, target, payload, attempts FROM deliveries WHERE state = 'due' AND next_at <= $1 ORDER BY id LIMIT 100",
    )
    .bind(now_ms())
    .fetch_all(&app.db)
    .await?;
    for (id, target, payload, attempts) in due {
        let sent = match app.config.notify.iter().find(|n| n.user == target).cloned() {
            Some(target) => {
                let id = id.clone();
                tokio::task::spawn_blocking(move || send(&target, &id, &payload)).await?
            }
            None => Err(anyhow::anyhow!("no longer in the config")),
        };
        let state = match &sent {
            Ok(()) => "sent",
            Err(_) if attempts + 1 >= ATTEMPTS => "failed",
            Err(_) => "due",
        };
        if let Err(e) = sent {
            tracing::warn!("notifying {target}: {e:#}");
        }
        let wait = 1000 * (1 << attempts.min(12)).min(3600);
        sqlx::query("UPDATE deliveries SET state = $1, attempts = attempts + 1, next_at = $2 WHERE id = $3")
            .bind(state)
            .bind(now_ms() + wait)
            .bind(&id)
            .execute(&app.db)
            .await?;
    }
    Ok(())
}

fn send(target: &Notify, id: &str, payload: &str) -> Result<()> {
    let secret = std::fs::read_to_string(&target.secret_file).context("reading its secret")?;
    let secret = secret.trim();
    let key = BASE64.decode(secret.strip_prefix("whsec_").unwrap_or(secret).as_bytes()).context("its secret")?;
    let at = now_ms() / 1000;
    let tag = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, &key), format!("{id}.{at}.{payload}").as_bytes());
    let agent = ureq::Agent::config_builder().timeout_global(Some(Duration::from_secs(20))).http_status_as_error(false);
    let answer = agent
        .build()
        .new_agent()
        .post(&target.url)
        .header("content-type", "application/json")
        .header("webhook-id", id)
        .header("webhook-timestamp", at.to_string())
        .header("webhook-signature", format!("v1,{}", BASE64.encode(tag.as_ref())))
        .send(payload)?;
    if !answer.status().is_success() {
        bail!("answered {}", answer.status());
    }
    Ok(())
}
