//! The speculative merge train. Git holds the landed tip; the database journals the batch before moving it.

use std::{collections::BTreeSet, time::Duration};

use ants_proto::UserId;
use anyhow::Context;
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use globset::{GlobBuilder, GlobMatcher};
use sqlx::{AnyConnection, FromRow};
use tokio::{
    sync::MutexGuard,
    time::{Instant, timeout_at},
};

use crate::{
    api::{CheckStatus, Pull, QueueEntry, Repo, now_ms},
    auth::Member,
    ci_config::Event,
    git::Merged,
    jobs, notify, pulls,
    server::{App, Reply, new_id, refuse},
    signing,
};

#[derive(FromRow)]
struct Entry {
    id: String,
    pull_id: String,
    number: i64,
    state: String,
    sha: String,
    base: String,
    skipped: String,
    missing: String,
    priority: i64,
}

async fn rows(db: &mut AnyConnection, repo: &Repo) -> Reply<Vec<Entry>> {
    Ok(sqlx::query_as(
        "SELECT queue.*, pulls.number FROM queue JOIN pulls ON pulls.id = pull_id \
         WHERE queue.repo_id = $1 ORDER BY joined_at, queue.id",
    )
    .bind(&repo.id)
    .fetch_all(db)
    .await?)
}

pub async fn list(State(app): State<App>, _: Member, Path(repo): Path<String>) -> Reply<Json<Vec<QueueEntry>>> {
    let repo = app.repo(&repo).await?;
    let _merging = lock(&app, &repo).await?;
    advance_locked(&app, &repo, "").await?;
    views(&app, &repo, None).await.map(Json)
}

pub async fn position(app: &App, repo: &Repo, number: i64) -> Reply<Option<QueueEntry>> {
    Ok(views(app, repo, Some(number)).await?.pop())
}

async fn views(app: &App, repo: &Repo, number: Option<i64>) -> Reply<Vec<QueueEntry>> {
    let mut db = app.db.acquire().await?;
    let mut entries = Vec::new();
    for (i, entry) in rows(&mut db, repo).await?.into_iter().enumerate() {
        if number.is_some_and(|number| number != entry.number) {
            continue;
        }
        let rows = gate_checks(&mut db, &entry.id).await?;
        let mut checks = jobs::statuses_for(&mut db, rows).await?;
        checks.extend(entry.missing.lines().map(|name| CheckStatus {
            name: name.into(),
            state: "failure".into(),
            summary: "missing required pull check".into(),
            jobs: Vec::new(),
        }));
        jobs::add_skips(&mut checks, &entry.skipped);
        entries.push(QueueEntry {
            position: i + 1,
            number: entry.number,
            state: entry.state,
            sha: entry.sha,
            base: entry.base,
            checks,
        });
    }
    Ok(entries)
}

type Candidate = (Entry, Vec<jobs::CheckRow>);

fn state((entry, checks): &Candidate) -> &str {
    if entry.missing.is_empty() { jobs::state(checks.iter().map(|(_, _, state, _)| state.as_str())) } else { "failure" }
}

async fn gate_checks(db: &mut AnyConnection, entry: &str) -> Reply<Vec<jobs::CheckRow>> {
    Ok(sqlx::query_as(
        "SELECT id, name, state, summary FROM checks JOIN gate_checks ON check_id = id \
         WHERE entry_id = $1 ORDER BY name",
    )
    .bind(entry)
    .fetch_all(db)
    .await?)
}

fn patterns(group: &str) -> Reply<Vec<GlobMatcher>> {
    group
        .split('|')
        .map(|pattern| {
            let example = pattern.replace('*', "x");
            if example.parse::<UserId>().is_err() {
                return refuse(StatusCode::BAD_REQUEST, format!("invalid approver pattern {pattern:?}"));
            }
            Ok(GlobBuilder::new(pattern).build()?.compile_matcher())
        })
        .collect()
}

pub fn validate_groups(groups: &[String]) -> Reply<()> {
    if groups.len() > 64 {
        return refuse(StatusCode::BAD_REQUEST, "at most 64 approver groups");
    }
    for group in groups {
        patterns(group)?;
    }
    Ok(())
}

pub fn unmatched_groups(groups: &str, approved: &[&str]) -> Reply<Vec<String>> {
    let mut names = Vec::new();
    let mut matches = Vec::new();
    for group in groups.lines() {
        names.push(group);
        let patterns = patterns(group)?;
        matches.push(
            approved
                .iter()
                .enumerate()
                .filter_map(|(i, name)| patterns.iter().any(|pattern| pattern.is_match(name)).then_some(i))
                .collect::<Vec<_>>(),
        );
    }
    // Reassign earlier matches when a reviewer can satisfy a later, more specific group.
    fn assign(group: usize, matches: &[Vec<usize>], used: &mut [Option<usize>], seen: &mut [bool]) -> bool {
        for &reviewer in &matches[group] {
            if std::mem::replace(&mut seen[reviewer], true) {
                continue;
            }
            if used[reviewer].is_none_or(|other| assign(other, matches, used, seen)) {
                used[reviewer] = Some(group);
                return true;
            }
        }
        false
    }
    let mut used = vec![None; approved.len()];
    Ok(names
        .into_iter()
        .enumerate()
        .filter(|(i, _)| !assign(*i, &matches, &mut used, &mut vec![false; approved.len()]))
        .map(|(_, name)| format!("needs approval from {name}"))
        .collect())
}

pub async fn lock<'a>(app: &'a App, repo: &Repo) -> Reply<MutexGuard<'a, ()>> {
    let guard = app.merging.lock().await;
    if !app.config.archived.contains(&repo.name) {
        recover(app, repo).await?;
    }
    Ok(guard)
}

pub async fn leave(app: &App, db: &mut AnyConnection, repo: &Repo, pull: &Pull, by: &str, reason: &str) -> Reply<()> {
    if sqlx::query("DELETE FROM queue WHERE pull_id = $1").bind(&pull.id).execute(&mut *db).await?.rows_affected() > 0 {
        let text = format!("{} left the merge queue: {reason}", pulls::link(app, repo, pull));
        notify::queue(app, db, &[pull.author.clone()].into(), by, "queue-left", &text).await?;
    }
    Ok(())
}

pub async fn reset_from(db: &mut AnyConnection, repo: &Repo, pull: &str) -> Reply<()> {
    let entries = rows(db, repo).await?;
    for entry in entries.iter().skip_while(|entry| entry.pull_id != pull) {
        reset(db, entry).await?;
    }
    Ok(())
}

pub async fn reset_rules(db: &mut AnyConnection, repo: &Repo) -> Reply<()> {
    for entry in rows(db, repo).await? {
        reset(db, &entry).await?;
    }
    sqlx::query("UPDATE pulls SET gate_failure = '' WHERE repo_id = $1 AND state = 'open'")
        .bind(&repo.id)
        .execute(db)
        .await?;
    Ok(())
}

async fn reset(db: &mut AnyConnection, entry: &Entry) -> Reply<()> {
    sqlx::query("DELETE FROM gate_checks WHERE entry_id = $1").bind(&entry.id).execute(&mut *db).await?;
    sqlx::query("UPDATE queue SET state = 'queued', base = '', sha = '', missing = '', skipped = '', priority = 0 WHERE id = $1")
        .bind(&entry.id)
        .execute(db)
        .await?;
    Ok(())
}

pub async fn speculative_blocker(app: &App, pull: &Pull) -> Reply<Option<String>> {
    if pull.gate_conflict.is_empty() {
        return Ok(None);
    }
    let number: Option<i64> = sqlx::query_scalar(
        "SELECT pulls.number FROM queue JOIN pulls ON pulls.id = pull_id \
         WHERE sha = $1 AND queue.repo_id = (SELECT repo_id FROM pulls WHERE id = $2)",
    )
    .bind(&pull.gate_conflict)
    .bind(&pull.id)
    .fetch_optional(&app.db)
    .await?;
    Ok(number.map(|number| format!("conflicts with queue through #{number}")))
}

pub async fn advance_locked(app: &App, repo: &Repo, by: &str) -> Reply<()> {
    if app.config.archived.contains(&repo.name) {
        return Ok(());
    }
    recover(app, repo).await?;
    jobs::refresh_main(app, repo, None).await?;
    let Some(main) = app.git.branch(&repo.name, &repo.default_branch).await? else { return Ok(()) };
    let mut main = main;

    let armed: Vec<Pull> = sqlx::query_as("SELECT * FROM pulls WHERE repo_id = $1 AND state = 'open' AND armed <> ''")
        .bind(&repo.id)
        .fetch_all(&app.db)
        .await?;
    for pull in armed {
        pulls::refresh_branch(app, repo, pull, None).await?;
    }
    let mut signature_deadline = None;
    loop {
        let mut db = app.db.begin().await?;
        jobs::lock_repo(&mut db, repo).await?;
        let current: Repo =
            sqlx::query_as("SELECT * FROM repos WHERE id = $1").bind(&repo.id).fetch_one(&mut *db).await?;
        let open = admit(app, &mut db, &current, &main, by).await?;
        let mut window = Vec::new();
        let mut predecessor = &main;
        for mut entry in rows(&mut db, repo).await? {
            if window.len() == usize::try_from(current.queue_depth)? {
                if entry.state != "queued" {
                    reset(&mut db, &entry).await?;
                }
                continue;
            }
            let pull = open
                .iter()
                .find(|pull| pull.id == entry.pull_id)
                .ok_or_else(|| anyhow::anyhow!("queue entry without an open pull request"))?;
            if (entry.state != "built" || &entry.base != predecessor)
                && !build(app, &mut db, &current, &mut entry, pull, predecessor, window.last()).await?
            {
                continue;
            }
            let checks = gate_checks(&mut db, &entry.id).await?;
            window.push((entry, checks));
            predecessor = &window.last().expect("an entry was built").0.sha;
        }

        if let Some(last) = window.iter().rposition(|entry| matches!(state(entry), "success" | "")) {
            if current.signed != 0 {
                // The merge lock pins refs, rules, check results and trust through the eventual ref move.
                db.commit().await?;
                let deadline = *signature_deadline.get_or_insert_with(|| Instant::now() + Duration::from_secs(30));
                let blocked = timeout_at(deadline, signature_blocker(app, repo, &main, &window[..=last], &open))
                    .await
                    .context("timed out verifying the merge queue prefix")??;
                db = app.db.begin().await?;
                jobs::lock_repo(&mut db, repo).await?;
                if let Some((pull, reason)) = blocked {
                    leave(app, &mut db, repo, pull, by, &reason).await?;
                    sqlx::query(
                        "UPDATE pulls SET armed = '', armed_by = '', gate_conflict = '', gate_ready = 0 WHERE id = $1",
                    )
                    .bind(&pull.id)
                    .execute(&mut *db)
                    .await?;
                    jobs::cancel(app, &mut db, repo, "").await?;
                    db.commit().await?;
                    app.queued.notify_one();
                    continue;
                }
            }
            let target = &window[last].0.sha;
            for (entry, _) in &window[..=last] {
                let journal =
                    sqlx::query("UPDATE queue SET state = 'landing' WHERE id = $1 AND base = $2 AND state = 'built'")
                        .bind(&entry.id)
                        .bind(&entry.base)
                        .execute(&mut *db)
                        .await?;
                let pull = sqlx::query("UPDATE pulls SET merge_sha = $1 WHERE id = $2 AND state = 'open'")
                    .bind(&entry.sha)
                    .bind(&entry.pull_id)
                    .execute(&mut *db)
                    .await?;
                if journal.rows_affected() != 1 || pull.rows_affected() != 1 {
                    return Err(anyhow::anyhow!("queue prefix changed before landing").into());
                }
            }
            jobs::cancel(app, &mut db, repo, "").await?;
            db.commit().await?;
            let branch = format!("refs/heads/{}", repo.default_branch);
            app.git.move_ref(&repo.name, &branch, Some(&main), Some(target)).await?;
            recover(app, repo).await?;
            main = jobs::refresh_main(app, repo, None).await?;
            continue;
        }
        if window.first().is_some_and(|entry| state(entry) == "failure") {
            let (entry, checks) = &window[0];
            let pull = open.iter().find(|pull| pull.id == entry.pull_id).expect("entry has an open pull request");
            blame(app, &mut db, repo, entry, pull, checks).await?;
            jobs::cancel(app, &mut db, repo, "").await?;
            db.commit().await?;
            app.queued.notify_one();
            continue;
        }
        let failed = window.iter().position(|entry| state(entry) == "failure");
        for (i, (entry, _)) in window.iter().enumerate() {
            let priority = i64::try_from(match failed {
                Some(failed) if i == failed / 2 => window.len() + 1,
                Some(failed) if i > failed => 1,
                _ => i + 2,
            })?;
            if priority != entry.priority {
                sqlx::query("UPDATE queue SET priority = $1 WHERE id = $2")
                    .bind(priority)
                    .bind(&entry.id)
                    .execute(&mut *db)
                    .await?;
            }
        }
        jobs::cancel(app, &mut db, repo, "").await?;
        db.commit().await?;
        app.queued.notify_one();
        return Ok(());
    }
}

async fn signature_blocker<'a>(
    app: &App,
    repo: &Repo,
    base: &str,
    prefix: &[Candidate],
    open: &'a [Pull],
) -> anyhow::Result<Option<(&'a Pull, String)>> {
    for (entry, _) in prefix {
        let pull =
            open.iter().find(|pull| pull.id == entry.pull_id).context("queue entry without an open pull request")?;
        if let Some(reason) = signing::blocker(app, &repo.name, base, &pull.head_sha).await? {
            return Ok(Some((pull, reason)));
        }
    }
    Ok(None)
}

async fn admit(app: &App, db: &mut AnyConnection, repo: &Repo, main: &str, by: &str) -> Reply<Vec<Pull>> {
    let open: Vec<Pull> = sqlx::query_as("SELECT * FROM pulls WHERE repo_id = $1 AND state = 'open' ORDER BY number")
        .bind(&repo.id)
        .fetch_all(&mut *db)
        .await?;
    let entries = rows(db, repo).await?;
    for pull in &open {
        let mut blockers = pulls::reviews(repo, pull, &pulls::comments_in(db, pull).await?)?;
        let checks = jobs::trial_rows(db, repo, pull).await?;
        let states = checks.iter().map(|(_, name, state, _)| (name.as_str(), state.as_str()));
        blockers.extend(pulls::trial_blockers(repo, pull, states, main));
        if !pull.gate_failure.is_empty() {
            blockers.push(pull.gate_failure.clone());
        }
        if !pull.gate_conflict.is_empty() {
            let blocked: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM queue WHERE repo_id = $1 AND sha = $2")
                .bind(&repo.id)
                .bind(&pull.gate_conflict)
                .fetch_one(&mut *db)
                .await?;
            if blocked > 0 {
                blockers.push("conflicts with an entry ahead".into());
            }
        }
        if blockers.is_empty()
            && (pull.trial_base != main || pull.trial_tree.is_empty())
            && let Merged::Conflicts(files) = app.git.merge_tree(&repo.name, main, &pull.head_sha).await?
        {
            blockers.push(format!("conflicts with {}: {}", repo.default_branch, files.join(", ")));
        }
        if !blockers.is_empty() && entries.iter().any(|entry| entry.pull_id == pull.id) {
            leave(app, db, repo, pull, by, &blockers.join("; ")).await?;
        }
        if blockers.is_empty() && !pull.armed.is_empty() {
            if !entries.iter().any(|entry| entry.pull_id == pull.id) {
                sqlx::query(
                    "INSERT INTO queue (id, repo_id, pull_id, joined_at, state) VALUES ($1, $2, $3, $4, 'queued')",
                )
                .bind(new_id())
                .bind(&repo.id)
                .bind(&pull.id)
                .bind(now_ms())
                .execute(&mut *db)
                .await?;
            }
            continue;
        }
        let ready = blockers.is_empty()
            && checks.iter().filter(|(_, name, _, _)| repo.requires(name)).all(|(_, _, state, _)| state == "success");
        if i64::from(ready) != pull.gate_ready {
            sqlx::query("UPDATE pulls SET gate_ready = $1 WHERE id = $2")
                .bind(i64::from(ready))
                .bind(&pull.id)
                .execute(&mut *db)
                .await?;
            if ready && pull.armed.is_empty() {
                let link = pulls::link(app, repo, pull);
                let text = if repo.signed != 0 {
                    format!("{link} is ready for a merge attempt; signatures still need checking.")
                } else {
                    format!("{link} is ready to merge; not armed.")
                };
                notify::queue(app, db, &[pull.author.clone()].into(), "", "ready", &text).await?;
            }
        }
    }
    Ok(open)
}

async fn build(
    app: &App,
    db: &mut AnyConnection,
    repo: &Repo,
    entry: &mut Entry,
    pull: &Pull,
    base: &str,
    previous: Option<&Candidate>,
) -> Reply<bool> {
    let git = &app.git;
    let tree = match git.merge_tree(&repo.name, base, &pull.head_sha).await? {
        Merged::Tree(tree) => tree,
        Merged::Conflicts(files) => {
            let against = previous
                .map_or_else(|| repo.default_branch.clone(), |(entry, _)| format!("queue through #{}", entry.number));
            let reason = format!("conflicts with {against}: {}", files.join(", "));
            leave(app, db, repo, pull, "", &reason).await?;
            sqlx::query("UPDATE pulls SET gate_conflict = $1 WHERE id = $2")
                .bind(base)
                .bind(&pull.id)
                .execute(db)
                .await?;
            return Ok(false);
        }
    };
    let parents = if pull.armed == "squash" { vec![base] } else { vec![base, &pull.head_sha] };
    let message = format!("{} (#{})\n\n{}\n\nMerged-by: {}", pull.title, pull.number, pull.body, pull.armed_by);
    let sha = git.merge_commit(&repo.name, &tree, &parents, &pull.author, &message, &app.signing_key.path).await?;
    let config = git.ci_config(&repo.name, &sha).await?;
    let missing = config.as_ref().map_or_else(
        |_| String::new(),
        |config| {
            repo.require
                .lines()
                .filter(|name| !config.check.get(*name).is_some_and(|c| c.when == Event::Pull))
                .collect::<Vec<_>>()
                .join("\n")
        },
    );
    sqlx::query("DELETE FROM gate_checks WHERE entry_id = $1").bind(&entry.id).execute(&mut *db).await?;
    let rev = jobs::Revision { repo, pull: pull.number, sha: &sha, base, key: &tree };
    let skipped = jobs::queue(app, db, &rev, config, jobs::Waiter::Gate(&entry.id), None).await?;
    git.move_ref(&repo.name, &format!("refs/anthub/gate/{}", entry.id), None, Some(&sha)).await?;
    let changed = sqlx::query(
        "UPDATE queue SET state = 'built', sha = $1, base = $2, skipped = $3, missing = $4 WHERE id = $5 AND base = $6",
    )
    .bind(&sha)
    .bind(base)
    .bind(&skipped)
    .bind(&missing)
    .bind(&entry.id)
    .bind(&entry.base)
    .execute(&mut *db)
    .await?;
    if changed.rows_affected() != 1 {
        return Err(anyhow::anyhow!("queue entry changed while building").into());
    }
    entry.sha = sha;
    entry.base = base.into();
    entry.skipped = skipped;
    entry.missing = missing;
    entry.state = "built".into();
    Ok(true)
}

async fn blame(
    app: &App,
    db: &mut AnyConnection,
    repo: &Repo,
    entry: &Entry,
    pull: &Pull,
    checks: &[jobs::CheckRow],
) -> Reply<()> {
    let mut reasons: Vec<_> = entry.missing.lines().map(|name| format!("missing required pull check {name}")).collect();
    let mut detail = String::new();
    for (id, name, state, summary) in checks {
        if state == "failure" {
            reasons.push(format!("required queue check {name} failed"));
            if name == "ci.toml" {
                detail.push_str(&format!("\n{summary}"));
            }
            detail.push_str(&jobs::failure_detail(app, db, id, name).await?);
        }
    }
    let reason = reasons.join("; ");
    sqlx::query("UPDATE pulls SET gate_failure = $1 WHERE id = $2")
        .bind(&reason)
        .bind(&pull.id)
        .execute(&mut *db)
        .await?;
    leave(app, db, repo, pull, "", &format!("{reason}.{detail}")).await
}

async fn recover(app: &App, repo: &Repo) -> Reply<()> {
    let mut db = app.db.begin().await?;
    let landing: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT id, pull_id, sha FROM queue WHERE repo_id = $1 AND state = 'landing' ORDER BY joined_at, id",
    )
    .bind(&repo.id)
    .fetch_all(&mut *db)
    .await?;
    let Some((_, _, target)) = landing.last() else { return Ok(()) };
    jobs::lock_repo(&mut db, repo).await?;
    let landed = app.git.branch(&repo.name, &repo.default_branch).await?.as_deref() == Some(target.as_str());
    for (id, pull_id, _) in &landing {
        if landed {
            let pull: Pull =
                sqlx::query_as("SELECT * FROM pulls WHERE id = $1").bind(pull_id).fetch_one(&mut *db).await?;
            if app.git.branch(&repo.name, &pull.head).await?.as_deref() == Some(pull.head_sha.as_str()) {
                app.git.move_ref(&repo.name, &format!("refs/heads/{}", pull.head), Some(&pull.head_sha), None).await?;
            }
            pulls::settle_in(app, &mut db, repo, &pull, "merged", &pull.armed_by).await?;
            sqlx::query("DELETE FROM queue WHERE id = $1").bind(id).execute(&mut *db).await?;
        } else {
            sqlx::query("UPDATE queue SET state = 'built' WHERE id = $1").bind(id).execute(&mut *db).await?;
            sqlx::query("UPDATE pulls SET merge_sha = '' WHERE id = $1").bind(pull_id).execute(&mut *db).await?;
        }
    }
    jobs::cancel(app, &mut db, repo, "").await?;
    db.commit().await?;
    app.queued.notify_one();
    Ok(())
}

pub async fn prune(app: &App, repo: &Repo) -> Reply<()> {
    let live: BTreeSet<String> = sqlx::query_scalar("SELECT id FROM queue WHERE repo_id = $1 AND sha <> ''")
        .bind(&repo.id)
        .fetch_all(&app.db)
        .await?
        .into_iter()
        .collect();
    for id in app.git.gate_refs(&repo.name).await?.difference(&live) {
        app.git.move_ref(&repo.name, &format!("refs/anthub/gate/{id}"), None, None).await?;
    }
    Ok(())
}
