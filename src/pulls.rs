//! Pull requests: opened, reviewed, kept in step with their branches, merged.
//!
//! The branch is the truth about what a pull request holds. [`refresh`] brings the database in step with it, after each
//! push and whenever the pull request is read, so a push whose handling was cut short is caught up.

use std::collections::{BTreeMap, BTreeSet};

use ants_proto::UserId;
use axum::http::StatusCode;
use sqlx::{Any, Transaction};

use crate::{
    api::{Comment, NewComment, NewPull, Pull, PullView, Repo, now_ms},
    auth::Member,
    git::Merged,
    jobs, notify,
    server::{App, Reply, new_id, refuse},
};

pub async fn get(app: &App, repo: &Repo, number: i64) -> Reply<Pull> {
    let pull = stored(app, repo, number).await?;
    refresh(app, repo, pull, None).await
}

async fn stored(app: &App, repo: &Repo, number: i64) -> Reply<Pull> {
    let pull = sqlx::query_as("SELECT * FROM pulls WHERE repo_id = $1 AND number = $2").bind(&repo.id).bind(number);
    let pull = pull.fetch_optional(&app.db).await?;
    pull.map_or_else(|| refuse(StatusCode::NOT_FOUND, format!("no pull request {number} in {}", repo.name)), Ok)
}

/// What a pull request's number means to people.
fn link(app: &App, repo: &Repo, pull: &Pull) -> String {
    format!("{}/{}#{} \"{}\"", app.config.url, repo.name, pull.number, pull.title)
}

pub async fn open(app: &App, repo: &Repo, by: &Member, new: NewPull) -> Reply<i64> {
    if new.title.trim().is_empty() || new.title.contains('\n') {
        return refuse(StatusCode::BAD_REQUEST, "a title is one line");
    }
    if let Some(bad) = new.reviewers.iter().find(|name| name.parse::<UserId>().is_err()) {
        return refuse(StatusCode::BAD_REQUEST, format!("{bad:?} is no member's name"));
    }
    if new.head == repo.default_branch {
        return refuse(StatusCode::BAD_REQUEST, format!("{} is what it would merge into", new.head));
    }
    let mut tx = app.db.begin().await?;
    jobs::lock_repo(&mut tx, repo).await?;
    let Some(sha) = app.git.branch(&repo.name, &new.head).await? else {
        return refuse(StatusCode::BAD_REQUEST, format!("no branch {}: push it first", new.head));
    };
    let Some(base) = app.git.branch(&repo.name, &repo.default_branch).await? else {
        return refuse(StatusCode::BAD_REQUEST, format!("{} has no {} yet", repo.name, repo.default_branch));
    };
    let number: i64 =
        sqlx::query_scalar("UPDATE repos SET last_pull = last_pull + 1 WHERE id = $1 RETURNING last_pull")
            .bind(&repo.id)
            .fetch_one(&mut *tx)
            .await?;
    let pull = Pull {
        id: new_id(),
        number,
        title: new.title,
        body: new.body,
        author: by.name.clone(),
        reviewers: new.reviewers.join(" "),
        head: new.head,
        base: repo.default_branch.clone(),
        head_sha: sha,
        pusher: by.name.clone(),
        state: "open".into(),
        merge_sha: String::new(),
        trial_sha: String::new(),
        trial_base: String::new(),
        trial_tree: String::new(),
        trial_skips: String::new(),
        created_at: now_ms(),
    };
    let added = sqlx::query(
        "INSERT INTO pulls (id, repo_id, number, title, body, author, reviewers, head, base, head_sha, pusher, state, \
         merge_sha, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, 'open', '', $12) \
         ON CONFLICT DO NOTHING",
    )
    .bind(&pull.id)
    .bind(&repo.id)
    .bind(number)
    .bind(&pull.title)
    .bind(&pull.body)
    .bind(&pull.author)
    .bind(&pull.reviewers)
    .bind(&pull.head)
    .bind(&pull.base)
    .bind(&pull.head_sha)
    .bind(&pull.pusher)
    .bind(pull.created_at)
    .execute(&mut *tx)
    .await?;
    if added.rows_affected() == 0 {
        return refuse(StatusCode::CONFLICT, format!("{} has an open pull request already", pull.head));
    }
    trial(app, &mut tx, repo, &pull, &base, None).await?;
    keep(app, repo, &pull).await?;
    let ci = ci_notice(app, repo, &base, &pull.head_sha).await?;
    let text = format!("{} opened {} and asks for a review.{ci}\n\n{}", by.name, link(app, repo, &pull), pull.body);
    notify::queue(app, &mut tx, &people(&pull, &[]), &by.name, "opened", &text).await?;
    tx.commit().await?;
    app.queued.notify_one();
    Ok(number)
}

async fn trial(
    app: &App,
    tx: &mut Transaction<'_, Any>,
    repo: &Repo,
    pull: &Pull,
    base: &str,
    rerun: Option<Option<&str>>,
) -> Reply<()> {
    let git = &app.git;
    let name = format!("refs/anthub/trial/{}", pull.number);
    sqlx::query("DELETE FROM trial_checks WHERE pull_id = $1").bind(&pull.id).execute(&mut **tx).await?;
    let (sha, tree, skipped) = match git.merge_tree(&repo.name, base, &pull.head_sha).await? {
        Merged::Tree(tree) => {
            let sha = git
                .commit(&repo.name, &tree, &[base, &pull.head_sha], &pull.author, &format!("Trial #{}", pull.number))
                .await?;
            let rev = jobs::Revision { repo, pull: pull.number, sha: &sha, base, key: &tree };
            let config = git.ci_config(&repo.name, &sha).await?;
            let skipped = jobs::queue(app, tx, &rev, config, Some(&pull.id), rerun).await?;
            git.move_ref(&repo.name, &name, None, Some(&sha)).await?;
            (sha, tree, skipped)
        }
        Merged::Conflicts(_) => {
            git.move_ref(&repo.name, &name, None, None).await?;
            (String::new(), String::new(), String::new())
        }
    };
    sqlx::query("UPDATE pulls SET trial_sha = $1, trial_base = $2, trial_tree = $3, trial_skips = $4 WHERE id = $5")
        .bind(sha)
        .bind(base)
        .bind(tree)
        .bind(skipped)
        .bind(&pull.id)
        .execute(&mut **tx)
        .await?;
    jobs::cancel(app, tx, repo, "").await?;
    Ok(())
}

/// Keep the pull request's commits, whatever becomes of its branch.
async fn keep(app: &App, repo: &Repo, pull: &Pull) -> Reply<()> {
    let name = format!("refs/pull/{}/head", pull.number);
    Ok(app.git.move_ref(&repo.name, &name, None, Some(&pull.head_sha)).await?)
}

async fn ci_notice(app: &App, repo: &Repo, base: &str, head: &str) -> Reply<&'static str> {
    Ok(if app.git.changed_ci(&repo.name, base, head).await? { " This changes .anthub/." } else { "" })
}

/// Bring `pull` in step with its branch, which `pusher` pushed to, if known.
pub async fn refresh(app: &App, repo: &Repo, pull: Pull, pusher: Option<&str>) -> Reply<Pull> {
    if pull.state != "open" {
        return Ok(pull);
    }
    // A merge cut short between moving the base and saying so.
    if !pull.merge_sha.is_empty() && app.git.contains(&repo.name, &pull.base, &pull.merge_sha).await? {
        settle(app, repo, &pull, "merged", "").await?;
        return stored(app, repo, pull.number).await;
    }
    if !pull.trial_base.is_empty()
        && app.git.branch(&repo.name, &pull.head).await?.as_deref() == Some(pull.head_sha.as_str())
    {
        return Ok(pull);
    }
    let mut tx = app.db.begin().await?;
    jobs::lock_repo(&mut tx, repo).await?;
    let mut pull: Pull = sqlx::query_as("SELECT * FROM pulls WHERE id = $1").bind(&pull.id).fetch_one(&mut *tx).await?;
    let Some(sha) = app.git.branch(&repo.name, &pull.head).await? else {
        tx.rollback().await?;
        settle(app, repo, &pull, "closed", pusher.unwrap_or_default()).await?;
        return stored(app, repo, pull.number).await;
    };
    let moved = sha != pull.head_sha;
    if pull.state == "open" && (moved || pull.trial_base.is_empty()) {
        let Some(base) = app.git.branch(&repo.name, &pull.base).await? else {
            return refuse(StatusCode::CONFLICT, format!("no branch {}", pull.base));
        };
        if moved {
            pull.head_sha = sha;
            pull.pusher = pusher.unwrap_or_default().into();
            sqlx::query("UPDATE pulls SET head_sha = $1, pusher = $2 WHERE id = $3")
                .bind(&pull.head_sha)
                .bind(&pull.pusher)
                .bind(&pull.id)
                .execute(&mut *tx)
                .await?;
            let comments = sqlx::query_as("SELECT * FROM comments WHERE pull_id = $1 ORDER BY id")
                .bind(&pull.id)
                .fetch_all(&mut *tx)
                .await?;
            let who = pusher.unwrap_or("someone");
            let ci = ci_notice(app, repo, &base, &pull.head_sha).await?;
            let text = format!("{who} pushed to {}: now at {}.{ci}", link(app, repo, &pull), pull.head_sha);
            notify::queue(app, &mut tx, &people(&pull, &comments), who, "pushed", &text).await?;
        }
        trial(app, &mut tx, repo, &pull, &base, None).await?;
        keep(app, repo, &pull).await?;
    }
    tx.commit().await?;
    app.queued.notify_one();
    stored(app, repo, pull.number).await
}

/// After a push to `branch`.
pub async fn pushed(app: &App, repo: &Repo, branch: &str, by: &str) -> Reply<()> {
    if branch == repo.default_branch {
        jobs::refresh_main(app, repo, None).await?;
        return Ok(());
    }
    let open = sqlx::query_as("SELECT * FROM pulls WHERE repo_id = $1 AND head = $2 AND state = 'open'");
    let open: Option<Pull> = open.bind(&repo.id).bind(branch).fetch_optional(&app.db).await?;
    if let Some(pull) = open {
        refresh(app, repo, pull, Some(by)).await?;
    }
    Ok(())
}

pub async fn rerun(app: &App, repo: &Repo, number: i64, check: Option<&str>) -> Reply<()> {
    let pull = get(app, repo, number).await?;
    let mut tx = app.db.begin().await?;
    jobs::lock_repo(&mut tx, repo).await?;
    let pull: Pull = sqlx::query_as("SELECT * FROM pulls WHERE id = $1").bind(&pull.id).fetch_one(&mut *tx).await?;
    if pull.state != "open" {
        return refuse(StatusCode::CONFLICT, "only open pull requests can rerun CI");
    }
    if app.git.branch(&repo.name, &pull.head).await?.as_deref() != Some(pull.head_sha.as_str()) {
        return refuse(StatusCode::CONFLICT, "the pull request moved meanwhile");
    }
    let Some(base) = app.git.branch(&repo.name, &pull.base).await? else {
        return refuse(StatusCode::CONFLICT, format!("no branch {}", pull.base));
    };
    trial(app, &mut tx, repo, &pull, &base, Some(check)).await?;
    tx.commit().await?;
    Ok(())
}

pub struct MainConflict {
    pull: Pull,
    head: String,
    files: Vec<String>,
}

pub async fn main_conflicts(app: &App, repo: &Repo, old: &str, sha: &str) -> Reply<Vec<MainConflict>> {
    if old.is_empty() || old == sha {
        return Ok(Vec::new());
    }
    let open: Vec<Pull> = sqlx::query_as("SELECT * FROM pulls WHERE repo_id = $1 AND state = 'open'")
        .bind(&repo.id)
        .fetch_all(&app.db)
        .await?;
    let mut conflicts = Vec::new();
    for pull in open {
        if !pull.merge_sha.is_empty() && app.git.contains(&repo.name, &pull.base, &pull.merge_sha).await? {
            continue;
        }
        if let Some(head) = app.git.branch(&repo.name, &pull.head).await?
            && let Merged::Conflicts(files) = app.git.merge_tree(&repo.name, sha, &head).await?
            && matches!(app.git.merge_tree(&repo.name, old, &head).await?, Merged::Tree(_))
        {
            conflicts.push(MainConflict { pull, head, files });
        }
    }
    Ok(conflicts)
}

pub async fn queue_conflicts(
    app: &App,
    tx: &mut Transaction<'_, Any>,
    repo: &Repo,
    conflicts: Vec<MainConflict>,
) -> Reply<()> {
    for MainConflict { pull, head, files } in conflicts {
        let still_open: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM pulls WHERE id = $1 AND head_sha = $2 AND state = 'open'")
                .bind(&pull.id)
                .bind(head)
                .fetch_one(&mut **tx)
                .await?;
        if still_open > 0 {
            let text = format!("{} now conflicts with {}: {}.", link(app, repo, &pull), pull.base, files.join(", "));
            notify::queue(app, tx, &[pull.author].into(), "", "conflict", &text).await?;
        }
    }
    Ok(())
}

async fn comments(app: &App, pull: &Pull) -> Reply<Vec<Comment>> {
    let comments = sqlx::query_as("SELECT * FROM comments WHERE pull_id = $1 ORDER BY id").bind(&pull.id);
    Ok(comments.fetch_all(&app.db).await?)
}

/// Who hears of what happens to a pull request: its author, its reviewers and everyone who commented.
fn people(pull: &Pull, comments: &[Comment]) -> BTreeSet<String> {
    let named = pull.reviewers.split_whitespace().chain([pull.author.as_str()]);
    named.chain(comments.iter().map(|c| c.author.as_str())).map(str::to_owned).collect()
}

pub async fn comment(app: &App, repo: &Repo, number: i64, by: &Member, new: NewComment) -> Reply<()> {
    let pull = get(app, repo, number).await?;
    let did = match new.verdict.as_str() {
        "" if new.body.trim().is_empty() => return refuse(StatusCode::BAD_REQUEST, "an empty comment"),
        "" => "commented on",
        _ if pull.state != "open" => return refuse(StatusCode::CONFLICT, format!("it is {}", pull.state)),
        _ if by.name == pull.author => return refuse(StatusCode::FORBIDDEN, "authors do not review their own"),
        "approve" => "approved",
        "changes" => "asks for changes to",
        _ => return refuse(StatusCode::BAD_REQUEST, "a verdict is approve or changes"),
    };
    // A verdict names the commit read, so a push in the meantime is never approved unseen.
    if !new.verdict.is_empty() && (new.sha.len() < 7 || !pull.head_sha.starts_with(&new.sha)) {
        return refuse(StatusCode::CONFLICT, format!("it is at {}: review that commit", pull.head_sha));
    }
    let mut all = comments(app, &pull).await?;
    let comment = Comment {
        author: by.name.clone(),
        body: new.body,
        path: new.path,
        line: new.line,
        sha: if new.verdict.is_empty() { String::new() } else { pull.head_sha.clone() },
        verdict: new.verdict,
        created_at: now_ms(),
    };
    let mut tx = app.db.begin().await?;
    sqlx::query(
        "INSERT INTO comments (id, pull_id, author, body, path, line, verdict, sha, created_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(new_id())
    .bind(&pull.id)
    .bind(&comment.author)
    .bind(&comment.body)
    .bind(&comment.path)
    .bind(comment.line)
    .bind(&comment.verdict)
    .bind(&comment.sha)
    .bind(comment.created_at)
    .execute(&mut *tx)
    .await?;
    let at = if comment.path.is_empty() { String::new() } else { format!(" ({}:{})", comment.path, comment.line) };
    let text = format!("{} {did} {}{at}.\n\n{}", by.name, link(app, repo, &pull), comment.body);
    all.push(comment);
    notify::queue(app, &mut tx, &people(&pull, &all), &by.name, "comment", &text).await?;
    tx.commit().await?;
    app.queued.notify_one();
    Ok(())
}

pub async fn view(app: &App, repo: &Repo, pull: Pull) -> Reply<PullView> {
    let comments = comments(app, &pull).await?;
    let checks = jobs::statuses(app, repo, &pull).await?;
    let ci = jobs::state(checks.iter().map(|c| c.state.as_str())).to_owned();
    let mut blockers = Vec::new();
    let base = app.git.branch(&repo.name, &pull.base).await?;
    let trial_behind = match base.as_deref() {
        Some(base) if !pull.trial_base.is_empty() && pull.trial_base != base => {
            app.git.behind(&repo.name, &pull.trial_base, base).await?
        }
        _ => 0,
    };
    if pull.state == "open" {
        blockers = reviews(repo, &pull, &comments);
        if !matches!(ci.as_str(), "" | "success") {
            blockers.push(format!("CI: {ci}"));
        }
        if let Some(base) = base {
            match app.git.merge_tree(&repo.name, &base, &pull.head_sha).await? {
                Merged::Conflicts(files) => {
                    blockers.push(format!("conflicts with {}: {}", pull.base, files.join(", ")))
                }
                Merged::Tree(tree) if stale_trial(&pull, &base, &tree) => {
                    blockers.push(format!("trial is stale: run anthub ci rerun {}", pull.number));
                }
                Merged::Tree(_) => {}
            }
        }
    }
    Ok(PullView { pull, comments, ci, checks, blockers, trial_behind })
}

fn stale_trial(pull: &Pull, base: &str, tree: &str) -> bool {
    pull.trial_tree != tree || (pull.trial_base != base && !pull.trial_skips.is_empty())
}

/// What the reviews still hold against merging: each reviewer's last verdict counts, an approval only of the commit the
/// pull request is at, and not from whoever pushed it.
fn reviews(repo: &Repo, pull: &Pull, comments: &[Comment]) -> Vec<String> {
    let given = comments.iter().filter(|c| !c.verdict.is_empty());
    let last: BTreeMap<&str, &Comment> = given.map(|c| (c.author.as_str(), c)).collect();
    let mut against: Vec<_> =
        last.values().filter(|c| c.verdict == "changes").map(|c| format!("{} asks for changes", c.author)).collect();
    let counts = |c: &&&Comment| c.verdict == "approve" && c.sha == pull.head_sha && c.author != pull.pusher;
    let approvals = last.values().filter(counts).count();
    if i64::try_from(approvals).is_ok_and(|n| n < repo.approvals) {
        against.push(format!("{approvals} of {} approvals", repo.approvals));
    }
    against
}

pub async fn merge(app: &App, repo: &Repo, number: i64, by: &Member, squash: bool) -> Reply<()> {
    let _merging = app.merging.lock().await;
    let pull = get(app, repo, number).await?;
    if pull.state != "open" {
        return refuse(StatusCode::CONFLICT, format!("it is {}", pull.state));
    }
    let view = view(app, repo, pull).await?;
    if !view.blockers.is_empty() {
        return refuse(StatusCode::CONFLICT, view.blockers.join("; "));
    }
    let (pull, git) = (view.pull, &app.git);
    let Some(base) = git.branch(&repo.name, &pull.base).await? else {
        return refuse(StatusCode::CONFLICT, format!("no branch {}", pull.base));
    };
    if git.contains(&repo.name, &pull.base, &pull.head_sha).await? {
        return refuse(StatusCode::CONFLICT, format!("{} holds all of it already", pull.base));
    }
    let Merged::Tree(tree) = git.merge_tree(&repo.name, &base, &pull.head_sha).await? else {
        return refuse(StatusCode::CONFLICT, format!("conflicts with {}", pull.base));
    };
    if stale_trial(&pull, &base, &tree) {
        return refuse(StatusCode::CONFLICT, format!("trial is stale: run anthub ci rerun {}", pull.number));
    }
    let parents = if squash { vec![base.as_str()] } else { vec![base.as_str(), pull.head_sha.as_str()] };
    let message = format!("{} (#{})\n\n{}\n\nMerged-by: {}", pull.title, pull.number, pull.body, by.name);
    let sha = git.commit(&repo.name, &tree, &parents, &pull.author, &message).await?;
    // Recorded first, so `refresh` finishes a merge cut short after the base moved.
    let record =
        sqlx::query("UPDATE pulls SET merge_sha = $1 WHERE id = $2 AND state = 'open'").bind(&sha).bind(&pull.id);
    record.execute(&app.db).await?;
    if git.move_ref(&repo.name, &format!("refs/heads/{}", pull.base), Some(&base), Some(&sha)).await.is_err() {
        return refuse(StatusCode::CONFLICT, format!("{} moved meanwhile: try again", pull.base));
    }
    settle(app, repo, &pull, "merged", &by.name).await?;
    jobs::refresh_main(app, repo, None).await?;
    // Left alone if pushed to since.
    let branch = format!("refs/heads/{}", pull.head);
    if let Err(e) = git.move_ref(&repo.name, &branch, Some(&pull.head_sha), None).await {
        tracing::warn!("keeping merged branch {}: {e:#}", pull.head);
    }
    Ok(())
}

/// End an open pull request, once.
pub async fn settle(app: &App, repo: &Repo, pull: &Pull, state: &str, by: &str) -> Reply<()> {
    let comments = comments(app, pull).await?;
    let mut tx = app.db.begin().await?;
    jobs::lock_repo(&mut tx, repo).await?;
    let ended = sqlx::query("UPDATE pulls SET state = $1 WHERE id = $2 AND state = 'open'")
        .bind(state)
        .bind(&pull.id)
        .execute(&mut *tx)
        .await?;
    if ended.rows_affected() > 0 {
        jobs::cancel(app, &mut tx, repo, "").await?;
        let by_whom = if by.is_empty() { String::new() } else { format!(" by {by}") };
        let text = format!("{} was {state}{by_whom}.", link(app, repo, pull));
        notify::queue(app, &mut tx, &people(pull, &comments), by, state, &text).await?;
    }
    tx.commit().await?;
    app.queued.notify_one();
    Ok(())
}
