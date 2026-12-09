//! CI checks, shard claims and on-disk output.

use std::{io::ErrorKind, time::Duration};

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
};
use serde::Deserialize;
use sqlx::{AnyConnection, AssertSqlSafe};
use tokio::{
    fs::{File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
};

use crate::{
    api::{CheckStatus, Job, JobBeat, JobClaim, JobControl, JobLog, JobResult, Repo, now_ms},
    auth::Member,
    ci_config::{CiConfig, Event, valid_label},
    notify, pulls,
    server::{App, Reply, new_id, refuse},
};

pub const BEAT: Duration = Duration::from_secs(10);
const LOST_MS: i64 = 120_000;
const MAX_ATTEMPTS: i64 = 3;
pub const CHUNK: usize = 64 << 10;
pub const SUMMARY: usize = 4 << 10;
const KEEP: u64 = 1 << 20;

pub struct Revision<'a> {
    pub repo: &'a Repo,
    pub pull: i64,
    pub sha: &'a str,
    pub base: &'a str,
}

pub async fn queue(
    app: &App,
    db: &mut AnyConnection,
    rev: &Revision<'_>,
    config: anyhow::Result<CiConfig>,
) -> Reply<()> {
    let config = match config {
        Ok(config) => config,
        Err(e) => {
            sqlx::query(
                "INSERT INTO checks (id, repo_id, scope, key, sha, base, pull, name, command, label, shards, \
                 timeout_ms, secrets, state, summary, created_at, ended_at) \
                 VALUES ($1, $2, 'pull', $3, $3, $4, $5, 'ci.toml', '', '', 0, 0, '', 'failure', $6, $7, $7) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(new_id())
            .bind(&rev.repo.id)
            .bind(rev.sha)
            .bind(rev.base)
            .bind(rev.pull)
            .bind(format!("{e:#}").replace('\0', ""))
            .bind(now_ms())
            .execute(db)
            .await?;
            return Ok(());
        }
    };
    for (name, check) in config.check.into_iter().filter(|(_, check)| check.when == Event::Pull) {
        let id = new_id();
        let shards = i64::from(check.shards);
        let added = sqlx::query(
            "INSERT INTO checks (id, repo_id, scope, key, sha, base, pull, name, command, label, shards, \
             timeout_ms, secrets, state, summary, created_at, ended_at) \
             VALUES ($1, $2, 'pull', $3, $3, $4, $5, $6, $7, $8, $9, $10, '', 'queued', '', $11, 0) \
             ON CONFLICT DO NOTHING",
        )
        .bind(&id)
        .bind(&rev.repo.id)
        .bind(rev.sha)
        .bind(rev.base)
        .bind(rev.pull)
        .bind(&name)
        .bind(check.run)
        .bind(&check.runner)
        .bind(shards)
        .bind(i64::try_from(check.timeout.as_millis())?)
        .bind(now_ms())
        .execute(&mut *db)
        .await?;
        if added.rows_affected() > 0 {
            add_shards(db, &id, &check.runner, shards).await?;
        } else {
            // A force-push can bring a previously cancelled head back.
            let restored: Option<String> = sqlx::query_scalar(
                "UPDATE checks SET state = 'queued', summary = '', ended_at = 0 \
                 WHERE repo_id = $1 AND pull = $2 AND key = $3 AND scope = 'pull' AND name = $4 AND state = 'cancelled' \
                 RETURNING id",
            )
            .bind(&rev.repo.id)
            .bind(rev.pull)
            .bind(rev.sha)
            .bind(&name)
            .fetch_optional(&mut *db)
            .await?;
            if let Some(id) = restored {
                restart_shards(app, db, &id).await?;
            }
        }
    }
    Ok(())
}

async fn add_shards(db: &mut AnyConnection, id: &str, label: &str, shards: i64) -> Reply<()> {
    for shard in 1..=shards {
        sqlx::query(
            "INSERT INTO jobs (id, check_id, shard, label, state, claim, beat_at, attempts, started_at, ended_at, \
             log_start, summary) VALUES ($1, $2, $3, $4, 'queued', '', 0, 0, 0, 0, 0, '')",
        )
        .bind(new_id())
        .bind(id)
        .bind(shard)
        .bind(label)
        .execute(&mut *db)
        .await?;
    }
    Ok(())
}

pub async fn cancel(app: &App, db: &mut AnyConnection, repo: &Repo, pull: i64, sha: &str) -> Reply<()> {
    let checks: Vec<String> = sqlx::query_scalar(
        "UPDATE checks SET state = 'cancelled', ended_at = $1 \
         WHERE repo_id = $2 AND pull = $3 AND key = $4 AND scope = 'pull' AND ended_at = 0 RETURNING id",
    )
    .bind(now_ms())
    .bind(&repo.id)
    .bind(pull)
    .bind(sha)
    .fetch_all(&mut *db)
    .await?;
    for check in checks {
        let ids: Vec<String> = sqlx::query_scalar(
            "UPDATE jobs SET state = 'cancelled', ended_at = $1 WHERE check_id = $2 AND ended_at = 0 RETURNING id",
        )
        .bind(now_ms())
        .bind(check)
        .fetch_all(&mut *db)
        .await?;
        for id in ids {
            trim(app, db, &id).await?;
        }
    }
    Ok(())
}

pub async fn statuses(app: &App, repo: &Repo, pull: i64, sha: &str) -> Reply<Vec<CheckStatus>> {
    let mut db = app.db.acquire().await?;
    let mut checks: Vec<CheckStatus> = sqlx::query_as(
        "SELECT name, state, summary FROM checks WHERE repo_id = $1 AND pull = $2 AND key = $3 AND scope = 'pull' \
         ORDER BY name",
    )
    .bind(&repo.id)
    .bind(pull)
    .bind(sha)
    .fetch_all(&mut *db)
    .await?;
    for check in &mut checks {
        check.jobs = sqlx::query_as(
            "SELECT jobs.id, jobs.shard, jobs.state, jobs.summary FROM jobs JOIN checks ON check_id = checks.id \
             WHERE repo_id = $1 AND pull = $2 AND key = $3 AND scope = 'pull' AND name = $4 ORDER BY shard",
        )
        .bind(&repo.id)
        .bind(pull)
        .bind(sha)
        .bind(&check.name)
        .fetch_all(&mut *db)
        .await?;
    }
    Ok(checks)
}

pub async fn has_checks(app: &App, repo: &Repo, pull: i64, sha: &str) -> Reply<bool> {
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM checks WHERE repo_id = $1 AND pull = $2 AND key = $3")
        .bind(&repo.id)
        .bind(pull)
        .bind(sha)
        .fetch_one(&app.db)
        .await?;
    Ok(count > 0)
}

pub fn state<'a>(states: impl IntoIterator<Item = &'a str>) -> &'a str {
    let mut result = "";
    let order = |s| match s {
        "failure" => 5,
        "running" => 4,
        "queued" => 3,
        "cancelled" => 2,
        "success" | "skipped" => 1,
        _ => 0,
    };
    for state in states {
        if order(state) > order(result) {
            result = state;
        }
    }
    result
}

fn check_runner(app: &App, by: &Member) -> Reply<()> {
    if app.config.runners.contains(&by.name) {
        return Ok(());
    }
    refuse(StatusCode::FORBIDDEN, format!("{} is not among the server's runners", by.name))
}

pub async fn claim(State(app): State<App>, by: Member, Json(mut request): Json<JobClaim>) -> Reply<Json<Option<Job>>> {
    check_runner(&app, &by)?;
    if request.labels.is_empty() {
        request.labels.push("default".into());
    }
    if request.labels.len() > 64 || !request.labels.iter().all(|label| valid_label(label)) {
        return refuse(StatusCode::BAD_REQUEST, "expected at most 64 valid runner labels");
    }
    let slots: Vec<_> = (1..=request.labels.len()).map(|n| format!("${n}")).collect();
    let sql = format!(
        "SELECT id, check_id FROM jobs WHERE state = 'queued' AND label IN ({}) ORDER BY id LIMIT 1",
        slots.join(", ")
    );
    loop {
        let mut query = sqlx::query_as(AssertSqlSafe(sql.as_str()));
        for label in &request.labels {
            query = query.bind(label);
        }
        let Some((id, check)): Option<(String, String)> = query.fetch_optional(&app.db).await? else {
            return Ok(Json(None));
        };
        let mut tx = app.db.begin().await?;
        lock_check(&mut tx, &check).await?;
        let claim = format!("{}/{}", by.name, new_id());
        let taken = sqlx::query(
            "UPDATE jobs SET state = 'running', claim = $1, beat_at = $2, started_at = $2, \
             attempts = attempts + 1 WHERE id = $3 AND state = 'queued'",
        )
        .bind(claim)
        .bind(now_ms())
        .bind(&id)
        .execute(&mut *tx)
        .await?;
        if taken.rows_affected() == 0 {
            continue;
        }
        sqlx::query("UPDATE checks SET state = 'running' WHERE id = $1 AND state = 'queued'")
            .bind(check)
            .execute(&mut *tx)
            .await?;
        let job = sqlx::query_as(
            "SELECT jobs.id, repos.name AS repo, sha, base, scope AS event, pull, checks.name AS \"check\", command AS run, \
             shard, shards, timeout_ms, claim FROM jobs JOIN checks ON check_id = checks.id \
             JOIN repos ON repo_id = repos.id WHERE jobs.id = $1",
        )
        .bind(&id)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(Json(Some(job)));
    }
}

fn check_report(app: &App, by: &Member, claim: &str, log: &str) -> Reply<()> {
    check_runner(app, by)?;
    if !claim.split_once('/').is_some_and(|(name, _)| name == by.name) {
        return refuse(StatusCode::FORBIDDEN, "the claim belongs to another runner");
    }
    if log.len() > 3 * CHUNK + SUMMARY {
        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "CI log chunk is too long");
    }
    Ok(())
}

pub async fn beat(
    State(app): State<App>,
    by: Member,
    Path(id): Path<String>,
    Json(report): Json<JobBeat>,
) -> Reply<Json<JobControl>> {
    check_report(&app, &by, &report.claim, &report.log)?;
    let mut tx = app.db.begin().await?;
    let now = now_ms();
    let accepted =
        sqlx::query("UPDATE jobs SET beat_at = $1 WHERE id = $2 AND claim = $3 AND state = 'running' AND beat_at > $4")
            .bind(now)
            .bind(&id)
            .bind(&report.claim)
            .bind(now - LOST_MS)
            .execute(&mut *tx)
            .await?;
    let cancel = accepted.rows_affected() == 0;
    if !cancel {
        append(&app, &id, &report.log).await?;
    }
    tx.commit().await?;
    Ok(Json(JobControl { cancel }))
}

pub async fn finish(
    State(app): State<App>,
    by: Member,
    Path(id): Path<String>,
    Json(result): Json<JobResult>,
) -> Reply<Json<JobControl>> {
    check_report(&app, &by, &result.claim, &result.log)?;
    if result.summary.len() > SUMMARY {
        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "CI summary is too long");
    }
    let mut tx = app.db.begin().await?;
    let check: Option<String> =
        sqlx::query_scalar("SELECT check_id FROM jobs WHERE id = $1").bind(&id).fetch_optional(&mut *tx).await?;
    let Some(check) = check else { return Ok(Json(JobControl { cancel: true })) };
    lock_check(&mut tx, &check).await?;
    let now = now_ms();
    let done = sqlx::query(
        "UPDATE jobs SET state = $1, ended_at = $2, summary = $3 \
         WHERE id = $4 AND claim = $5 AND state = 'running' AND beat_at > $6",
    )
    .bind(if result.success { "success" } else { "failure" })
    .bind(now)
    .bind(result.summary.replace('\0', ""))
    .bind(&id)
    .bind(&result.claim)
    .bind(now - LOST_MS)
    .execute(&mut *tx)
    .await?;
    if done.rows_affected() == 0 {
        return Ok(Json(JobControl { cancel: true }));
    }
    append(&app, &id, &result.log).await?;
    trim(&app, &mut tx, &id).await?;
    settle_check(&app, &mut tx, &check).await?;
    tx.commit().await?;
    app.queued.notify_one();
    Ok(Json(JobControl { cancel: false }))
}

// Serialize claims, cancellation and shard results on their parent before writing jobs.
async fn lock_check(db: &mut AnyConnection, check: &str) -> Reply<()> {
    sqlx::query("UPDATE checks SET state = state WHERE id = $1").bind(check).execute(db).await?;
    Ok(())
}

async fn settle_check(app: &App, tx: &mut sqlx::Transaction<'_, sqlx::Any>, check: &str) -> Reply<()> {
    let shards: Vec<(String, String)> =
        sqlx::query_as("SELECT state, summary FROM jobs WHERE check_id = $1 ORDER BY shard")
            .bind(check)
            .fetch_all(&mut **tx)
            .await?;
    let mut state = state(shards.iter().map(|(state, _)| state.as_str()));
    if state == "queued" && shards.iter().any(|(state, _)| state == "success") {
        state = "running";
    }
    let ended = shards.iter().all(|(state, _)| !matches!(state.as_str(), "queued" | "running"));
    let summary = shards.iter().find(|(s, summary)| s == "failure" && !summary.is_empty());
    sqlx::query("UPDATE checks SET state = $1, ended_at = $2, summary = $3 WHERE id = $4")
        .bind(state)
        .bind(if ended { now_ms() } else { 0 })
        .bind(summary.map_or("", |(_, summary)| summary))
        .bind(check)
        .execute(&mut **tx)
        .await?;
    if !ended {
        return Ok(());
    }
    let about: Option<(String, i64, String, String, String)> = sqlx::query_as(
        "SELECT repos.name, pulls.number, pulls.title, pulls.author, checks.name FROM checks \
         JOIN repos ON repos.id = checks.repo_id JOIN pulls ON pulls.repo_id = checks.repo_id AND pulls.number = checks.pull \
         WHERE checks.id = $1 AND pulls.head_sha = checks.sha AND pulls.state = 'open'",
    )
    .bind(check)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((repo, number, title, author, name)) = about {
        let text = format!("CI check {name} of {}/{repo}#{number} \"{title}\" ended: {state}.", app.config.url);
        notify::queue(app, tx, &[author].into(), "", "ci", &text).await?;
    }
    Ok(())
}

pub async fn reap(app: App) {
    let mut tick = tokio::time::interval(BEAT);
    loop {
        tick.tick().await;
        if let Err(e) = expire(&app).await {
            tracing::error!("reaping CI jobs: {e:?}");
        }
    }
}

async fn expire(app: &App) -> Reply<()> {
    let before = now_ms() - LOST_MS;
    let lost: Vec<(String, String)> =
        sqlx::query_as("SELECT id, check_id FROM jobs WHERE state = 'running' AND beat_at <= $1")
            .bind(before)
            .fetch_all(&app.db)
            .await?;
    for (id, check) in lost {
        let mut tx = app.db.begin().await?;
        lock_check(&mut tx, &check).await?;
        let attempts: Option<i64> = sqlx::query_scalar(
            "UPDATE jobs SET claim = '', beat_at = 0 WHERE id = $1 AND state = 'running' AND beat_at <= $2 \
             RETURNING attempts",
        )
        .bind(&id)
        .bind(before)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(attempts) = attempts else { continue };
        let ended = attempts >= MAX_ATTEMPTS;
        sqlx::query("UPDATE jobs SET state = $1, ended_at = $2, summary = $3 WHERE id = $4")
            .bind(if ended { "failure" } else { "queued" })
            .bind(if ended { now_ms() } else { 0 })
            .bind(if ended { "runner lost" } else { "" })
            .bind(&id)
            .execute(&mut *tx)
            .await?;
        append(app, &id, "\nrunner lost\n").await?;
        if ended {
            trim(app, &mut tx, &id).await?;
        }
        settle_check(app, &mut tx, &check).await?;
        tx.commit().await?;
        app.queued.notify_one();
    }
    Ok(())
}

fn log_path(app: &App, id: &str) -> std::path::PathBuf {
    app.config.data.join("logs").join(format!("{id}.log"))
}

async fn append(app: &App, id: &str, text: &str) -> Reply<()> {
    if !text.is_empty() {
        let mut file = OpenOptions::new().create(true).append(true).open(log_path(app, id)).await?;
        file.write_all(text.as_bytes()).await?;
        file.flush().await?;
    }
    Ok(())
}

async fn open_log(app: &App, id: &str) -> std::io::Result<Option<File>> {
    match File::open(log_path(app, id)).await {
        Ok(file) => Ok(Some(file)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

async fn trim(app: &App, db: &mut AnyConnection, id: &str) -> Reply<()> {
    let Some(mut file) = open_log(app, id).await? else { return Ok(()) };
    let len = file.metadata().await?.len();
    if len <= KEEP {
        return Ok(());
    }
    file.seek(std::io::SeekFrom::Start(len - KEEP)).await?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).await?;
    let leading = bytes.iter().take_while(|&&b| b & 0xc0 == 0x80).count();
    let path = log_path(app, id);
    let tmp = path.with_extension("tmp");
    tokio::fs::write(&tmp, &bytes[leading..]).await?;
    tokio::fs::rename(tmp, path).await?;
    sqlx::query("UPDATE jobs SET log_start = log_start + $1 WHERE id = $2")
        .bind(i64::try_from(len - KEEP + u64::try_from(leading)?)?)
        .bind(id)
        .execute(db)
        .await?;
    Ok(())
}

#[derive(Deserialize)]
pub struct Offset {
    #[serde(default)]
    from: i64,
}

pub async fn log(
    State(app): State<App>,
    _: Member,
    Path(id): Path<String>,
    Query(offset): Query<Offset>,
) -> Reply<Json<JobLog>> {
    if offset.from < 0 {
        return refuse(StatusCode::BAD_REQUEST, "a log offset is nonnegative");
    }
    let mut tx = app.db.begin().await?;
    // Hold the job row while reading so the file cannot be rewritten under an offset.
    let found: Option<(String, i64)> =
        sqlx::query_as("UPDATE jobs SET log_start = log_start WHERE id = $1 RETURNING state, log_start")
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some((state, start)) = found else { return refuse(StatusCode::NOT_FOUND, "no such CI job") };
    let mut next = offset.from.max(start);
    let mut bytes = Vec::new();
    let mut more = false;
    if let Some(mut file) = open_log(&app, &id).await? {
        file.seek(std::io::SeekFrom::Start(u64::try_from(next - start)?)).await?;
        file.take(CHUNK as u64 + 1).read_to_end(&mut bytes).await?;
        more = bytes.len() > CHUNK;
        bytes.truncate(CHUNK);
        drop_partial_utf8(&mut bytes);
        next += i64::try_from(bytes.len())?;
    }
    tx.commit().await?;
    Ok(Json(JobLog { log: String::from_utf8_lossy(&bytes).into_owned(), next, more, state }))
}

/// Do not send half a codepoint when the next read can complete it.
pub fn drop_partial_utf8(bytes: &mut Vec<u8>) {
    let Some(at) = bytes.iter().rposition(|b| b & 0xc0 != 0x80) else { return };
    if std::str::from_utf8(&bytes[at..]).is_err_and(|e| e.error_len().is_none()) {
        bytes.truncate(at);
    }
}

async fn restart_shards(app: &App, db: &mut AnyConnection, check: &str) -> Reply<()> {
    let ids: Vec<String> = sqlx::query_scalar(
        "UPDATE jobs SET state = 'queued', claim = '', beat_at = 0, attempts = 0, started_at = 0, ended_at = 0, \
         log_start = 0, summary = '' WHERE check_id = $1 RETURNING id",
    )
    .bind(check)
    .fetch_all(db)
    .await?;
    for id in ids {
        match tokio::fs::remove_file(log_path(app, &id)).await {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

pub async fn rerun(State(app): State<App>, _: Member, Path((repo, number)): Path<(String, i64)>) -> Reply<()> {
    let repo = app.repo(&repo).await?;
    let pull = pulls::get(&app, &repo, number).await?;
    if pull.state != "open" {
        return refuse(StatusCode::CONFLICT, "only open pull requests can rerun CI");
    }
    let mut tx = app.db.begin().await?;
    let live = sqlx::query("UPDATE pulls SET head_sha = head_sha WHERE id = $1 AND head_sha = $2 AND state = 'open'")
        .bind(&pull.id)
        .bind(&pull.head_sha)
        .execute(&mut *tx)
        .await?;
    if live.rows_affected() == 0 {
        return refuse(StatusCode::CONFLICT, "the pull request moved meanwhile");
    }
    let checks: Vec<String> = sqlx::query_scalar(
        "UPDATE checks SET state = 'queued', summary = '', ended_at = 0 \
         WHERE repo_id = $1 AND pull = $2 AND key = $3 AND scope = 'pull' AND shards > 0 AND ended_at > 0 \
         AND state IN ('success', 'failure') RETURNING id",
    )
    .bind(&repo.id)
    .bind(number)
    .bind(&pull.head_sha)
    .fetch_all(&mut *tx)
    .await?;
    if checks.is_empty() {
        return refuse(StatusCode::CONFLICT, "no finished CI checks at this commit");
    }
    for check in checks {
        restart_shards(&app, &mut tx, &check).await?;
    }
    tx.commit().await?;
    Ok(())
}
