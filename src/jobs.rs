//! CI jobs: one per commit, taken by `anthub runner`.

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use sqlx::AnyConnection;

use crate::{
    api::{Job, JobResult, Repo, now_ms},
    auth::Member,
    notify, pulls,
    server::{App, Reply, new_id, refuse},
};

/// How long a runner has for a job before another may take it.
pub const LEASE_MS: i64 = 60 * 60 * 1000;

/// Queue the job of a commit, unless it has one.
pub async fn queue(db: &mut AnyConnection, repo: &Repo, sha: &str, branch: &str) -> Reply<()> {
    sqlx::query(
        "INSERT INTO jobs (id, repo_id, sha, branch, state, claim, lease_until, log, created_at) \
         VALUES ($1, $2, $3, $4, 'queued', '', 0, '', $5) ON CONFLICT DO NOTHING",
    )
    .bind(new_id())
    .bind(&repo.id)
    .bind(sha)
    .bind(branch)
    .bind(now_ms())
    .execute(db)
    .await?;
    Ok(())
}

pub async fn queue_branch(app: &App, repo: &Repo, branch: &str) -> Reply<()> {
    if let Some(sha) = app.git.branch(&repo.name, branch).await?
        && app.git.has_workflows(&repo.name, &sha).await?
    {
        queue(&mut *app.db.acquire().await?, repo, &sha, branch).await?;
    }
    Ok(())
}

pub async fn state(app: &App, repo: &Repo, sha: &str) -> Reply<String> {
    let state = sqlx::query_scalar("SELECT state FROM jobs WHERE repo_id = $1 AND sha = $2").bind(&repo.id).bind(sha);
    Ok(state.fetch_optional(&app.db).await?.unwrap_or_default())
}

/// Only runners the config names: whoever reports results decides what may be merged.
fn check_runner(app: &App, by: &Member) -> Reply<()> {
    if app.config.runners.contains(&by.name) {
        return Ok(());
    }
    refuse(StatusCode::FORBIDDEN, format!("{} is not among the server's runners", by.name))
}

pub async fn claim(State(app): State<App>, by: Member) -> Reply<Json<Option<Job>>> {
    check_runner(&app, &by)?;
    let claim = format!("{}/{}", by.name, new_id());
    // The state is checked again on the row itself: of two runners after the same job, PostgreSQL lets one through.
    let taken: Option<String> = sqlx::query_scalar(
        "UPDATE jobs SET state = 'running', claim = $1, lease_until = $2 WHERE id = (\
         SELECT id FROM jobs WHERE state = 'queued' OR (state = 'running' AND lease_until < $3) ORDER BY id LIMIT 1) \
         AND (state = 'queued' OR lease_until < $3) RETURNING id",
    )
    .bind(&claim)
    .bind(now_ms() + LEASE_MS)
    .bind(now_ms())
    .fetch_optional(&app.db)
    .await?;
    let Some(id) = taken else { return Ok(Json(None)) };
    let job = sqlx::query_as(
        "SELECT jobs.id, repos.name AS repo, sha, branch, claim FROM jobs JOIN repos ON repos.id = repo_id WHERE jobs.id = $1",
    );
    Ok(Json(job.bind(&id).fetch_optional(&app.db).await?))
}

pub async fn finish(
    State(app): State<App>,
    by: Member,
    Path(id): Path<String>,
    Json(result): Json<JobResult>,
) -> Reply<()> {
    check_runner(&app, &by)?;
    let state = if result.success { "success" } else { "failure" };
    let mut tx = app.db.begin().await?;
    let done = sqlx::query("UPDATE jobs SET state = $1, log = $2 WHERE id = $3 AND claim = $4 AND state = 'running'")
        .bind(state)
        .bind(result.log.replace('\0', ""))
        .bind(&id)
        .bind(&result.claim)
        .execute(&mut *tx)
        .await?;
    if done.rows_affected() == 0 {
        return refuse(StatusCode::CONFLICT, "another runner took this job over");
    }
    let about: Vec<(String, i64, String, String)> = sqlx::query_as(
        "SELECT repos.name, pulls.number, pulls.title, pulls.author FROM jobs JOIN repos ON repos.id = jobs.repo_id \
         JOIN pulls ON pulls.repo_id = jobs.repo_id AND pulls.head_sha = jobs.sha AND pulls.state = 'open' WHERE jobs.id = $1",
    )
    .bind(&id)
    .fetch_all(&mut *tx)
    .await?;
    for (repo, number, title, author) in about {
        // The log stays out: it is whatever the code under test printed.
        let text = format!("CI of {}/{repo}#{number} \"{title}\" ended: {state}.", app.config.url);
        notify::queue(&app, &mut tx, &[author].into(), "", "ci", &text).await?;
    }
    tx.commit().await?;
    app.queued.notify_one();
    Ok(())
}

pub async fn log(State(app): State<App>, _: Member, Path((repo, number)): Path<(String, i64)>) -> Reply<String> {
    let repo = app.repo(&repo).await?;
    let pull = pulls::get(&app, &repo, number).await?;
    let log =
        sqlx::query_scalar("SELECT log FROM jobs WHERE repo_id = $1 AND sha = $2").bind(&repo.id).bind(&pull.head_sha);
    Ok(log.fetch_optional(&app.db).await?.unwrap_or_default())
}

pub async fn rerun(State(app): State<App>, _: Member, Path((repo, number)): Path<(String, i64)>) -> Reply<()> {
    let repo = app.repo(&repo).await?;
    let pull = pulls::get(&app, &repo, number).await?;
    let again = sqlx::query(
        "UPDATE jobs SET state = 'queued', claim = '', log = '' WHERE repo_id = $1 AND sha = $2 AND state IN ('success', 'failure')",
    );
    if again.bind(&repo.id).bind(&pull.head_sha).execute(&app.db).await?.rows_affected() == 0 {
        return refuse(StatusCode::CONFLICT, "no finished CI run at its commit");
    }
    Ok(())
}
