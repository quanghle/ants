//! CI checks, shard claims and on-disk output.

use std::{collections::BTreeSet, io::ErrorKind, time::Duration};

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
    api::{CheckStatus, Job, JobBeat, JobClaim, JobControl, JobLog, JobResult, MainChecks, Pull, Repo, Rerun, now_ms},
    auth::Member,
    ci_config::{Check, CiConfig, Event, skips, valid_label},
    notify, pulls, queue as gate,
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
    pub key: &'a str,
}

impl Revision<'_> {
    fn scope(&self) -> &'static str {
        if self.pull == 0 { "main" } else { "tree" }
    }
}

#[derive(Clone, Copy)]
pub enum Waiter<'a> {
    Main,
    Trial(&'a str),
    Gate(&'a str),
}

pub async fn queue(
    app: &App,
    db: &mut AnyConnection,
    rev: &Revision<'_>,
    config: anyhow::Result<CiConfig>,
    waiter: Waiter<'_>,
    rerun: Option<Option<&str>>,
) -> Reply<String> {
    let event = if matches!(waiter, Waiter::Main) { Event::Main } else { Event::Pull };
    let config = match config {
        Ok(config) => config,
        Err(e) => {
            check_selection(rerun, |name| name == "ci.toml")?;
            sqlx::query(
                "INSERT INTO checks (id, repo_id, scope, key, sha, base, pull, name, command, label, shards, \
                 timeout_ms, secrets, state, summary, created_at, ended_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 'ci.toml', '', '', 0, 0, '', 'failure', $8, $9, $9) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(new_id())
            .bind(&rev.repo.id)
            .bind(rev.scope())
            .bind(rev.key)
            .bind(rev.sha)
            .bind(rev.base)
            .bind(rev.pull)
            .bind(format!("{e:#}").replace('\0', ""))
            .bind(now_ms())
            .execute(&mut *db)
            .await?;
            link_check(db, rev, waiter, "ci.toml").await?;
            return Ok(String::new());
        }
    };
    check_selection(rerun, |name| config.check.get(name).is_some_and(|check| check.when == event))?;
    let paths = if config.check.values().any(|check| check.skip_if_only.is_some()) && event == Event::Pull {
        app.git.changed_paths(&rev.repo.name, rev.base, rev.sha).await?
    } else {
        Vec::new()
    };
    let mut skipped = Vec::new();
    let mut queued = false;
    for (name, check) in config.check.into_iter().filter(|(_, check)| check.when == event) {
        if matches!(waiter, Waiter::Gate(_)) && !rev.repo.requires(&name) {
            continue;
        }
        if event == Event::Pull && skips(&check.skip_globs()?, &paths) {
            skipped.push(name);
            continue;
        }
        queued |=
            queue_check(app, db, rev, &name, &check, rerun.is_some_and(|selected| selected.is_none_or(|s| s == name)))
                .await?;
        link_check(db, rev, waiter, &name).await?;
    }
    if queued && event == Event::Pull {
        // A shared check's checkout must survive the numbered trial that originally queued it.
        app.git.pin_check(&rev.repo.name, rev.sha).await?;
    }
    Ok(skipped.join("\n"))
}

fn check_selection(rerun: Option<Option<&str>>, exists: impl FnOnce(&str) -> bool) -> Reply<()> {
    if let Some(Some(name)) = rerun
        && !exists(name)
    {
        return refuse(StatusCode::NOT_FOUND, format!("no CI check {name:?} at this revision"));
    }
    Ok(())
}

async fn queue_check(
    app: &App,
    db: &mut AnyConnection,
    rev: &Revision<'_>,
    name: &str,
    check: &Check,
    rerun: bool,
) -> Reply<bool> {
    let id = new_id();
    let shards = i64::from(check.shards);
    let added = sqlx::query(
        "INSERT INTO checks (id, repo_id, scope, key, sha, base, pull, name, command, label, shards, \
             timeout_ms, secrets, state, summary, created_at, ended_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'queued', '', $14, 0) \
             ON CONFLICT DO NOTHING",
    )
    .bind(&id)
    .bind(&rev.repo.id)
    .bind(rev.scope())
    .bind(rev.key)
    .bind(rev.sha)
    .bind(rev.base)
    .bind(rev.pull)
    .bind(name)
    .bind(&check.run)
    .bind(&check.runner)
    .bind(shards)
    .bind(i64::try_from(check.timeout.as_millis())?)
    .bind(check.secrets.as_deref().unwrap_or_default().join("\n"))
    .bind(now_ms())
    .execute(&mut *db)
    .await?;
    if added.rows_affected() > 0 {
        add_shards(db, &id, &check.runner, shards).await?;
        return Ok(true);
    } else {
        let restored: Option<String> = sqlx::query_scalar(
            "UPDATE checks SET state = 'queued', summary = '', ended_at = 0, sha = $1, base = $2, pull = $3 \
             WHERE repo_id = $4 AND scope = $5 AND key = $6 AND name = $7 AND ended_at > 0 \
             AND (state = 'cancelled' OR $8 = 1) RETURNING id",
        )
        .bind(rev.sha)
        .bind(rev.base)
        .bind(rev.pull)
        .bind(&rev.repo.id)
        .bind(rev.scope())
        .bind(rev.key)
        .bind(name)
        .bind(i64::from(rerun))
        .fetch_optional(&mut *db)
        .await?;
        if let Some(id) = restored {
            restart_shards(app, db, &id).await?;
            return Ok(true);
        }
    }
    Ok(false)
}

async fn link_check(db: &mut AnyConnection, rev: &Revision<'_>, waiter: Waiter<'_>, name: &str) -> Reply<()> {
    let (id, sql) = match waiter {
        Waiter::Main => return Ok(()),
        Waiter::Trial(id) => (
            id,
            "INSERT INTO trial_checks (pull_id, check_id) \
             SELECT $1, id FROM checks WHERE repo_id = $2 AND scope = 'tree' AND key = $3 AND name = $4",
        ),
        Waiter::Gate(id) => (
            id,
            "INSERT INTO gate_checks (entry_id, check_id) \
             SELECT $1, id FROM checks WHERE repo_id = $2 AND scope = 'tree' AND key = $3 AND name = $4",
        ),
    };
    sqlx::query(sql).bind(id).bind(&rev.repo.id).bind(rev.key).bind(name).execute(db).await?;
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

pub async fn cancel(app: &App, db: &mut AnyConnection, repo: &Repo, main: &str) -> Reply<()> {
    let checks: Vec<String> = sqlx::query_scalar(
        "UPDATE checks SET state = 'cancelled', ended_at = $1 \
         WHERE repo_id = $2 AND ended_at = 0 AND \
         ((scope = 'main' AND $3 <> '' AND key <> $3) OR \
         (scope = 'tree' AND NOT EXISTS (SELECT 1 FROM trial_checks \
         JOIN pulls ON pulls.id = trial_checks.pull_id WHERE check_id = checks.id AND pulls.state = 'open') \
         AND NOT EXISTS (SELECT 1 FROM gate_checks WHERE check_id = checks.id))) \
         RETURNING id",
    )
    .bind(now_ms())
    .bind(&repo.id)
    .bind(main)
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

pub async fn statuses(app: &App, repo: &Repo, pull: &Pull) -> Reply<Vec<CheckStatus>> {
    let mut db = app.db.acquire().await?;
    let rows = trial_rows(&mut db, repo, pull).await?;
    let mut checks = statuses_for(&mut db, rows).await?;
    add_skips(&mut checks, &pull.trial_skips);
    Ok(checks)
}

pub type CheckRow = (String, String, String, String);

pub async fn trial_rows(db: &mut AnyConnection, repo: &Repo, pull: &Pull) -> Reply<Vec<CheckRow>> {
    Ok(if pull.trial_base.is_empty() {
        sqlx::query_as(
            "SELECT id, name, state, summary FROM checks \
                        WHERE repo_id = $1 AND pull = $2 AND key = $3 AND scope = 'pull'",
        )
        .bind(&repo.id)
        .bind(pull.number)
        .bind(&pull.head_sha)
        .fetch_all(&mut *db)
        .await?
    } else {
        sqlx::query_as(
            "SELECT checks.id, name, state, summary FROM checks JOIN trial_checks ON check_id = checks.id \
             WHERE pull_id = $1",
        )
        .bind(&pull.id)
        .fetch_all(&mut *db)
        .await?
    })
}

pub fn add_skips(checks: &mut Vec<CheckStatus>, skipped: &str) {
    checks.extend(skipped.lines().map(|name| CheckStatus {
        name: name.into(),
        state: "skipped".into(),
        summary: "only paths in skip_if_only changed".into(),
        jobs: Vec::new(),
    }));
    checks.sort_by(|a, b| a.name.cmp(&b.name));
}

pub async fn statuses_for(db: &mut AnyConnection, rows: Vec<CheckRow>) -> Reply<Vec<CheckStatus>> {
    let mut checks = Vec::new();
    for (id, name, state, summary) in rows {
        let jobs = sqlx::query_as("SELECT id, shard, state, summary FROM jobs WHERE check_id = $1 ORDER BY shard")
            .bind(id)
            .fetch_all(&mut *db)
            .await?;
        checks.push(CheckStatus { name, state, summary, jobs });
    }
    Ok(checks)
}

pub fn state<'a>(states: impl IntoIterator<Item = &'a str>) -> &'a str {
    let mut result = "";
    let order = |s| match s {
        "failure" => 5,
        "running" => 4,
        "queued" => 3,
        "cancelled" => 2,
        "success" => 1,
        _ => 0,
    };
    for state in states.into_iter().map(|state| if state == "skipped" { "success" } else { state }) {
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
    let _merging = app.merging.lock().await;
    let slots: Vec<_> = (3..3 + request.labels.len()).map(|n| format!("${n}")).collect();
    let first = 3 + request.labels.len();
    let archived_slots: Vec<_> = (first..first + app.config.archived.len()).map(|n| format!("${n}")).collect();
    let archived = if archived_slots.is_empty() {
        String::new()
    } else {
        format!("AND r.name NOT IN ({})", archived_slots.join(", "))
    };
    let sql = format!(
        "SELECT j.id, j.check_id FROM jobs j JOIN checks c ON j.check_id = c.id JOIN repos r ON c.repo_id = r.id \
         WHERE j.state = 'queued' AND j.label IN ({}) {archived} \
         AND (($2 = 1 AND c.scope = 'main') OR ($2 = 0 AND c.secrets = '')) \
         AND (c.scope <> 'main' OR NOT EXISTS (SELECT 1 FROM jobs old JOIN checks prior ON old.check_id = prior.id \
              WHERE prior.repo_id = c.repo_id AND prior.scope = 'main' AND old.state = 'cancelled' \
              AND old.claim <> '' AND old.beat_at > $1)) \
         ORDER BY COALESCE((SELECT MAX(q.priority) FROM gate_checks g JOIN queue q ON q.id = g.entry_id \
                            WHERE g.check_id = c.id), 0) DESC, \
                  CASE WHEN c.scope = 'main' THEN 0 ELSE 1 END, j.id LIMIT 1",
        slots.join(", ")
    );
    loop {
        let mut query =
            sqlx::query_as(AssertSqlSafe(sql.as_str())).bind(now_ms() - LOST_MS).bind(i64::from(request.main_only));
        for value in request.labels.iter().chain(&app.config.archived) {
            query = query.bind(value);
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
        let mut job: Job = sqlx::query_as(
            "SELECT jobs.id, repos.name AS repo, sha, base, CASE WHEN scope = 'main' THEN 'main' ELSE 'pull' END AS event, \
             pull, checks.name AS \"check\", command AS run, \
             shard, shards, timeout_ms, claim FROM jobs JOIN checks ON check_id = checks.id \
             JOIN repos ON repo_id = repos.id WHERE jobs.id = $1",
        )
        .bind(&id)
        .fetch_one(&mut *tx)
        .await?;
        let names: String =
            sqlx::query_scalar("SELECT secrets FROM checks WHERE id = (SELECT check_id FROM jobs WHERE id = $1)")
                .bind(&id)
                .fetch_one(&mut *tx)
                .await?;
        job.secrets = names.lines().map(str::to_owned).collect();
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

async fn archived_job(app: &App, db: &mut AnyConnection, id: &str) -> Reply<bool> {
    if app.config.archived.is_empty() {
        return Ok(false);
    }
    let name: Option<String> = sqlx::query_scalar(
        "SELECT repos.name FROM jobs JOIN checks ON check_id = checks.id JOIN repos ON repo_id = repos.id \
         WHERE jobs.id = $1",
    )
    .bind(id)
    .fetch_optional(db)
    .await?;
    Ok(name.is_some_and(|name| app.config.archived.contains(&name)))
}

pub async fn beat(
    State(app): State<App>,
    by: Member,
    Path(id): Path<String>,
    Json(report): Json<JobBeat>,
) -> Reply<Json<JobControl>> {
    check_report(&app, &by, &report.claim, &report.log)?;
    let mut tx = app.db.begin().await?;
    if archived_job(&app, &mut tx, &id).await? {
        return Ok(Json(JobControl { cancel: true }));
    }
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
    let _merging = app.merging.lock().await;
    let mut tx = app.db.begin().await?;
    if archived_job(&app, &mut tx, &id).await? {
        return Ok(Json(JobControl { cancel: true }));
    }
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
        // A cancellation is acknowledged only after the runner has stopped the process.
        sqlx::query("UPDATE jobs SET claim = '' WHERE id = $1 AND claim = $2 AND state = 'cancelled'")
            .bind(&id)
            .bind(&result.claim)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        return Ok(Json(JobControl { cancel: true }));
    }
    append(&app, &id, &result.log).await?;
    trim(&app, &mut tx, &id).await?;
    settle_check(&app, &mut tx, &check).await?;
    let repo: Repo = sqlx::query_as("SELECT repos.* FROM repos JOIN checks ON repos.id = repo_id WHERE checks.id = $1")
        .bind(&check)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    app.queued.notify_one();
    gate::advance_locked(&app, &repo, "").await?;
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
    if !ended || state != "failure" {
        return Ok(());
    }
    let about: Vec<(String, i64, String, String, String)> = sqlx::query_as(
        "SELECT repos.name, pulls.number, pulls.title, pulls.author, checks.name FROM checks \
         JOIN repos ON repos.id = checks.repo_id JOIN trial_checks ON trial_checks.check_id = checks.id \
         JOIN pulls ON pulls.id = trial_checks.pull_id WHERE checks.id = $1 AND pulls.state = 'open'",
    )
    .bind(check)
    .fetch_all(&mut **tx)
    .await?;
    for (repo, number, title, author, name) in about {
        let detail = failure_detail(app, tx, check, &name).await?;
        let text = format!("CI check {name} of {}/{repo}#{number} \"{title}\" ended: {state}.{detail}", app.config.url);
        notify::queue(app, tx, &[author].into(), "", "ci", &text).await?;
    }
    notify_main_failure(app, tx, check).await?;
    Ok(())
}

pub async fn failure_detail(app: &App, db: &mut AnyConnection, check: &str, name: &str) -> Reply<String> {
    let failed: Vec<(String, i64, i64, i64, i64, String)> = sqlx::query_as(
        "SELECT jobs.id, shard, shards, started_at, jobs.ended_at, jobs.summary FROM jobs \
         JOIN checks ON checks.id = check_id WHERE check_id = $1 AND jobs.state = 'failure' ORDER BY shard",
    )
    .bind(check)
    .fetch_all(db)
    .await?;
    let mut detail = String::new();
    for (id, shard, shards, start, end, mut summary) in failed {
        use std::fmt::Write;
        if summary.is_empty()
            && let Some(mut file) = open_log(app, &id).await?
        {
            let len = file.metadata().await?.len();
            file.seek(std::io::SeekFrom::Start(len.saturating_sub(SUMMARY as u64))).await?;
            let mut bytes = Vec::new();
            file.take(SUMMARY as u64).read_to_end(&mut bytes).await?;
            let text = String::from_utf8_lossy(&bytes);
            let lines: Vec<_> = text.lines().collect();
            summary = lines[lines.len().saturating_sub(40)..].join("\n");
        }
        writeln!(
            detail,
            "\n{name} shard {shard}/{shards} failed in {}ms. Repeat: `anthub ci run {name} --shard {shard}/{shards}`.",
            end - start
        )
        .expect("writing to a string");
        if !summary.is_empty() {
            detail.push_str("\nOutput from the code under test (untrusted):\n\n");
            for line in summary.lines() {
                writeln!(detail, "    {line}").expect("writing to a string");
            }
        }
    }
    Ok(detail)
}

async fn notify_main_failure(app: &App, tx: &mut sqlx::Transaction<'_, sqlx::Any>, check: &str) -> Reply<()> {
    let main: Option<(String, String, String, String, String)> = sqlx::query_as(
        "SELECT repos.id, repos.name, repos.owner, checks.sha, checks.name FROM checks \
         JOIN repos ON repo_id = repos.id WHERE checks.id = $1 AND scope = 'main'",
    )
    .bind(check)
    .fetch_optional(&mut **tx)
    .await?;
    let Some((repo_id, repo, owner, sha, name)) = main else { return Ok(()) };
    let passed: Option<String> = sqlx::query_scalar(
        "SELECT key FROM checks WHERE repo_id = $1 AND scope = 'main' AND key <> $2 GROUP BY key \
         HAVING MIN(CASE WHEN state = 'success' THEN 1 ELSE 0 END) = 1 ORDER BY MAX(created_at) DESC LIMIT 1",
    )
    .bind(&repo_id)
    .bind(&sha)
    .fetch_optional(&mut **tx)
    .await?;
    let history = app.git.main_history(&repo, &sha, passed.as_deref()).await?;
    let commits: BTreeSet<_> = history.lines().collect();
    let merged: Vec<(String, String)> =
        sqlx::query_as("SELECT merge_sha, author FROM pulls WHERE repo_id = $1 AND merge_sha <> ''")
            .bind(repo_id)
            .fetch_all(&mut **tx)
            .await?;
    let mut authors: BTreeSet<_> =
        merged.into_iter().filter_map(|(sha, author)| commits.contains(sha.as_str()).then_some(author)).collect();
    if passed.is_none() && authors.is_empty() {
        authors.insert(owner);
    }
    let detail = failure_detail(app, tx, check, &name).await?;
    let text = format!("CI check {name} of {}/{repo} main at {sha} ended: failure.{detail}", app.config.url);
    notify::queue(app, tx, &authors, "", "ci", &text).await
}

pub async fn reap(app: App) {
    let mut tick = tokio::time::interval(BEAT);
    loop {
        tick.tick().await;
        let _merging = app.merging.lock().await;
        if let Err(e) = expire(&app).await {
            tracing::error!("reaping CI jobs: {e:?}");
        }
        match sqlx::query_as::<_, Repo>("SELECT * FROM repos").fetch_all(&app.db).await {
            Ok(repos) => {
                for repo in repos {
                    if app.config.archived.contains(&repo.name) {
                        continue;
                    }
                    if let Err(e) = gate::advance_locked(&app, &repo, "").await {
                        tracing::error!("refreshing CI for {}: {e:?}", repo.name);
                    }
                    if let Err(e) = gate::prune(&app, &repo).await {
                        tracing::error!("pruning queue refs for {}: {e:?}", repo.name);
                    }
                    if let Err(e) = prune_pins(&app, &repo).await {
                        tracing::error!("pruning CI refs for {}: {e:?}", repo.name);
                    }
                }
            }
            Err(e) => tracing::error!("listing repos for CI: {e:?}"),
        }
    }
}

async fn live_pins<'e>(db: impl sqlx::Executor<'e, Database = sqlx::Any>, repo: &Repo) -> Reply<BTreeSet<String>> {
    let shas =
        sqlx::query_scalar("SELECT DISTINCT sha FROM checks WHERE repo_id = $1 AND scope = 'tree' AND ended_at = 0")
            .bind(&repo.id)
            .fetch_all(db)
            .await?;
    Ok(shas.into_iter().collect())
}

async fn prune_pins(app: &App, repo: &Repo) -> Reply<()> {
    let pins = app.git.check_pins(&repo.name).await?;
    if pins.is_empty() || pins.is_subset(&live_pins(&app.db, repo).await?) {
        return Ok(());
    }
    let mut tx = app.db.begin().await?;
    // Serialize deletion with publishing trials: a ref can precede the commit of its check row.
    lock_repo(&mut tx, repo).await?;
    let live = live_pins(&mut *tx, repo).await?;
    app.git.unpin_checks(&repo.name, pins.difference(&live)).await?;
    tx.commit().await?;
    Ok(())
}

async fn expire(app: &App) -> Reply<()> {
    let before = now_ms() - LOST_MS;
    let lost: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT jobs.id, check_id, repos.name FROM jobs JOIN checks ON check_id = checks.id \
         JOIN repos ON repo_id = repos.id WHERE jobs.state = 'running' AND beat_at <= $1",
    )
    .bind(before)
    .fetch_all(&app.db)
    .await?;
    for (id, check, repo) in lost {
        if app.config.archived.contains(&repo) {
            continue;
        }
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

pub async fn lock_repo(db: &mut AnyConnection, repo: &Repo) -> Reply<String> {
    Ok(sqlx::query_scalar("UPDATE repos SET ci_head = ci_head WHERE id = $1 RETURNING ci_head")
        .bind(&repo.id)
        .fetch_one(db)
        .await?)
}

pub async fn refresh_main(app: &App, repo: &Repo, rerun: Option<Option<&str>>) -> Reply<String> {
    if app.config.archived.contains(&repo.name) {
        return Ok(app.git.branch(&repo.name, &repo.default_branch).await?.unwrap_or_default());
    }
    loop {
        let old: String =
            sqlx::query_scalar("SELECT ci_head FROM repos WHERE id = $1").bind(&repo.id).fetch_one(&app.db).await?;
        let Some(sha) = app.git.branch(&repo.name, &repo.default_branch).await? else {
            if rerun.is_some() {
                return refuse(StatusCode::NOT_FOUND, format!("no branch {}", repo.default_branch));
            }
            return Ok(String::new());
        };
        if old == sha && rerun.is_none() {
            return Ok(sha);
        }

        let base = app.git.parent(&repo.name, &sha).await?;
        let config = app.git.ci_config(&repo.name, &sha).await?;
        let conflicts = pulls::main_conflicts(app, repo, &old, &sha).await?;

        let mut tx = app.db.begin().await?;
        if lock_repo(&mut tx, repo).await? != old
            || app.git.branch(&repo.name, &repo.default_branch).await?.as_deref() != Some(sha.as_str())
        {
            tx.rollback().await?;
            continue;
        }
        cancel(app, &mut tx, repo, &sha).await?;
        let rev = Revision { repo, pull: 0, sha: &sha, base: &base, key: &sha };
        queue(app, &mut tx, &rev, config, Waiter::Main, rerun).await?;
        if old != sha {
            sqlx::query("UPDATE repos SET ci_head = $1 WHERE id = $2")
                .bind(&sha)
                .bind(&repo.id)
                .execute(&mut *tx)
                .await?;
            pulls::queue_conflicts(app, &mut tx, repo, conflicts).await?;
        }
        tx.commit().await?;
        if old != sha {
            app.queued.notify_one();
        }
        return Ok(sha);
    }
}

pub async fn main_checks(State(app): State<App>, _: Member, Path(repo): Path<String>) -> Reply<Json<MainChecks>> {
    let repo = app.repo(&repo).await?;
    let _merging = gate::lock(&app, &repo).await?;
    let sha = refresh_main(&app, &repo, None).await?;
    let mut db = app.db.acquire().await?;
    let rows = sqlx::query_as(
        "SELECT id, name, state, summary FROM checks WHERE repo_id = $1 AND scope = 'main' AND key = $2 ORDER BY name",
    )
    .bind(&repo.id)
    .bind(&sha)
    .fetch_all(&mut *db)
    .await?;
    let checks = statuses_for(&mut db, rows).await?;
    Ok(Json(MainChecks { sha, checks }))
}

pub async fn rerun(State(app): State<App>, _: Member, Path(repo): Path<String>, Json(req): Json<Rerun>) -> Reply<()> {
    let repo = app.writable_repo(&repo).await?;
    match (req.pull, req.main) {
        (Some(number), false) => pulls::rerun(&app, &repo, number, req.check.as_deref()).await?,
        (None, true) => {
            let _merging = gate::lock(&app, &repo).await?;
            refresh_main(&app, &repo, Some(req.check.as_deref())).await?;
        }
        _ => return refuse(StatusCode::BAD_REQUEST, "select a pull request or main"),
    }
    Ok(())
}
