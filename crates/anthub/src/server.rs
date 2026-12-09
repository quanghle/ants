//! The HTTP server: its state, sign-in and routes.

use std::{collections::BTreeSet, sync::Arc};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{FromRequestParts, Path, Request, State},
    http::{HeaderMap, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use data_encoding::BASE64;
use semver::Version;
use serde_json::json;
use sqlx::AnyPool;
use tokio::sync::{Mutex, Notify, Semaphore};

use crate::{
    api::{Merge, NewComment, NewPull, NewRepo, Pull, PullDetails, PullView, Repo, RepoChange, now_ms},
    auth::{Member, Session, Sessions, SignIn},
    ci_config::check_name,
    config::Config,
    db,
    git::Git,
    git_http, jobs, notify, pulls, queue, signing,
};

pub struct Server {
    pub config: Config,
    pub db: AnyPool,
    pub git: Git,
    pub sessions: Sessions,
    pub signing_key: signing::ServerKey,
    /// Serializes the merge queue with pushes and changes to its inputs, including signing trust.
    pub merging: Mutex<()>,
    pub push_uploads: Semaphore,
    pub key_checks: Semaphore,
    pub signature_views: Semaphore,
    /// Told of each delivery queued.
    pub queued: Notify,
}

pub type App = Arc<Server>;

/// A request refused or failed.
#[derive(Debug)]
pub struct Fail(pub StatusCode, pub String);

pub type Reply<T> = std::result::Result<T, Fail>;

impl<E: Into<anyhow::Error>> From<E> for Fail {
    fn from(error: E) -> Self {
        tracing::error!("{:#}", error.into());
        Self(StatusCode::INTERNAL_SERVER_ERROR, "the server failed; its log says why".into())
    }
}

impl IntoResponse for Fail {
    fn into_response(self) -> Response {
        let mut response = (self.0, Json(json!({ "error": self.1 }))).into_response();
        if self.0 == StatusCode::UNAUTHORIZED {
            // git asks its credential helper once it sees this.
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, header::HeaderValue::from_static("Basic realm=\"anthub\""));
        }
        response
    }
}

pub fn refuse<T>(status: StatusCode, why: impl Into<String>) -> Reply<T> {
    Err(Fail(status, why.into()))
}

impl FromRequestParts<App> for Member {
    type Rejection = Fail;

    async fn from_request_parts(parts: &mut Parts, app: &App) -> Reply<Self> {
        let Some(token) = token(&parts.headers) else { return refuse(StatusCode::UNAUTHORIZED, "not signed in") };
        app.sessions.check(&token, &app.config).or_else(|e| refuse(StatusCode::UNAUTHORIZED, e.to_string()))
    }
}

/// The session token: a bearer token, or git's password.
fn token(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    if let Some(token) = value.strip_prefix("Bearer ") {
        return Some(token.to_owned());
    }
    let basic = String::from_utf8(BASE64.decode(value.strip_prefix("Basic ")?.as_bytes()).ok()?).ok()?;
    Some(basic.split_once(':')?.1.to_owned())
}

pub async fn serve(config: Config) -> Result<()> {
    for dir in ["repos", "logs"] {
        std::fs::create_dir_all(config.data.join(dir))?;
    }
    let app = Arc::new(Server {
        signing_key: signing::ServerKey::open(&config.data).await.context("opening the server signing key")?,
        db: db::open(&config.database).await.context("opening the database")?,
        git: Git { root: config.data.join("repos") },
        sessions: Sessions::open(&config.data.join("session.key"))?,
        merging: Mutex::new(()),
        push_uploads: Semaphore::new(git_http::PUSH_SLOTS),
        key_checks: Semaphore::new(4),
        signature_views: Semaphore::new(4),
        queued: Notify::new(),
        config,
    });
    for name in &app.config.archived {
        app.repo(name).await.map_err(|e| anyhow::anyhow!("archived repository {name}: {}", e.1))?;
    }
    signing::write_files(&app).await.context("writing SSH trust files")?;
    let routes = Router::new()
        .route("/api/session", post(sign_in))
        .route_layer(middleware::from_fn(check_client_version))
        .route("/api/signing-key", get(signing::server_key))
        .route("/api/keys", get(signing::list).post(signing::add))
        .route("/api/keys/remove", post(signing::remove))
        .route("/api/keys/revoke", post(signing::revoke))
        .route("/api/repos", get(list_repos).post(create_repo))
        .route("/api/repos/{repo}", patch(change_repo))
        .route("/api/repos/{repo}/pulls", get(list_pulls).post(open_pull))
        .route("/api/repos/{repo}/pulls/{number}", get(show_pull))
        .route("/api/repos/{repo}/pulls/{number}/diff", get(diff))
        .route("/api/repos/{repo}/pulls/{number}/comments", post(comment))
        .route("/api/repos/{repo}/pulls/{number}/merge", post(merge))
        .route("/api/repos/{repo}/pulls/{number}/close", post(close))
        .route("/api/repos/{repo}/rerun", post(jobs::rerun))
        .route("/api/repos/{repo}/ci/main", get(jobs::main_checks))
        .route("/api/repos/{repo}/queue", get(queue::list))
        .route("/api/jobs/claim", post(jobs::claim))
        .route("/api/jobs/{id}", post(jobs::finish))
        .route("/api/jobs/{id}/beat", post(jobs::beat))
        .route("/api/jobs/{id}/log", get(jobs::log))
        .route("/{repo}/info/refs", get(git_http::refs))
        .route("/{repo}/git-upload-pack", post(git_http::fetch))
        .route("/{repo}/git-receive-pack", post(git_http::push))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(app.config.listen).await?;
    tracing::info!("serving {} on {}", app.config.url, listener.local_addr()?);
    tokio::spawn(jobs::reap(app.clone()));
    tokio::spawn(notify::deliver(app));
    let stop = async {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            () = async { match &mut term { Some(term) => { term.recv().await; } None => std::future::pending().await } } => {}
        }
    };
    Ok(axum::serve(listener, routes).with_graceful_shutdown(stop).await?)
}

async fn sign_in(State(app): State<App>, Json(sign_in): Json<SignIn>) -> Reply<Json<Session>> {
    app.sessions.start(&sign_in, &app.config).map(Json).or_else(|e| refuse(StatusCode::UNAUTHORIZED, format!("{e:#}")))
}

async fn check_client_version(request: Request, next: Next) -> Reply<Response> {
    let server = Version::parse(crate::VERSION).context("parsing the server version")?;
    let client = request
        .headers()
        .get(crate::VERSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Version::parse(value).ok());
    if client.is_none_or(|version| version.cmp_precedence(&server).is_lt()) {
        return refuse(
            StatusCode::UPGRADE_REQUIRED,
            format!("anthub client version v{server} or newer required; run `ants update --version v{server}`"),
        );
    }
    Ok(next.run(request).await)
}

impl Server {
    pub async fn repo(&self, name: &str) -> Reply<Repo> {
        let repo = sqlx::query_as("SELECT * FROM repos WHERE name = $1").bind(name).fetch_optional(&self.db).await?;
        repo.map_or_else(|| refuse(StatusCode::NOT_FOUND, format!("no repo {name}")), Ok)
    }

    pub fn writable(&self, name: &str) -> Reply<()> {
        if self.config.archived.contains(name) {
            return refuse(StatusCode::FORBIDDEN, format!("{name} is archived read-only"));
        }
        Ok(())
    }

    pub async fn writable_repo(&self, name: &str) -> Reply<Repo> {
        self.writable(name)?;
        self.repo(name).await
    }
}

async fn list_repos(State(app): State<App>, _: Member) -> Reply<Json<Vec<Repo>>> {
    Ok(Json(sqlx::query_as("SELECT * FROM repos ORDER BY name").fetch_all(&app.db).await?))
}

async fn create_repo(State(app): State<App>, by: Member, Json(new): Json<NewRepo>) -> Reply<Json<Repo>> {
    if !by.human {
        return refuse(StatusCode::FORBIDDEN, "only humans create repos");
    }
    let plain = new.name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b));
    if !plain || new.name.is_empty() || new.name.len() > 64 || new.name.starts_with('-') || new.name == "api" {
        return refuse(StatusCode::BAD_REQUEST, "a repo's name is up to 64 of a-z, 0-9, - and _");
    }
    check_approvals(new.approvals)?;
    let added = sqlx::query(
        "INSERT INTO repos (id, name, owner, default_branch, approvals, last_pull, created_at, signed) \
         VALUES ($1, $2, $3, 'main', $4, 0, $5, $6) ON CONFLICT DO NOTHING",
    )
    .bind(new_id())
    .bind(&new.name)
    .bind(&by.name)
    .bind(new.approvals)
    .bind(now_ms())
    .bind(i64::from(new.signed))
    .execute(&app.db)
    .await?;
    if added.rows_affected() == 0 {
        return refuse(StatusCode::CONFLICT, format!("repo {} exists", new.name));
    }
    if let Err(e) = app.git.create(&new.name, "main").await {
        sqlx::query("DELETE FROM repos WHERE name = $1").bind(&new.name).execute(&app.db).await?;
        return Err(e.into());
    }
    app.repo(&new.name).await.map(Json)
}

async fn change_repo(
    State(app): State<App>,
    by: Member,
    Path(name): Path<String>,
    Json(change): Json<RepoChange>,
) -> Reply<Json<Repo>> {
    let repo = app.writable_repo(&name).await?;
    if !by.admin && !(by.human && by.name == repo.owner) {
        return refuse(StatusCode::FORBIDDEN, format!("only {} and admins change {name}", repo.owner));
    }
    if change.signed.is_some() && !by.human {
        return refuse(StatusCode::FORBIDDEN, "only humans change the signed-commit rule");
    }
    if let Some(approvals) = change.approvals {
        check_approvals(approvals)?;
    }
    if let Some(groups) = &change.approvers {
        queue::validate_groups(groups)?;
    }
    if let Some(names) = &change.require
        && (names.iter().any(|name| !check_name(name)) || names.iter().collect::<BTreeSet<_>>().len() != names.len())
    {
        return refuse(StatusCode::BAD_REQUEST, "required checks need distinct, valid check names");
    }
    if change.queue_depth.is_some_and(|depth| !(1..=64).contains(&depth)) {
        return refuse(StatusCode::BAD_REQUEST, "queue depth must be 1 to 64");
    }
    let _merging = queue::lock(&app, &repo).await?;
    let repo = app.repo(&name).await?;
    let mut tx = app.db.begin().await?;
    let require = change.require.map_or_else(|| repo.require.clone(), |names| names.join("\n"));
    if require != repo.require {
        queue::reset_rules(&mut tx, &repo).await?;
    }
    sqlx::query(
        "UPDATE repos SET approvals = $1, approvers = $2, require = $3, queue_depth = $4, signed = $5 WHERE id = $6",
    )
    .bind(change.approvals.unwrap_or(repo.approvals))
    .bind(change.approvers.map_or_else(|| repo.approvers.clone(), |groups| groups.join("\n")))
    .bind(require)
    .bind(change.queue_depth.unwrap_or(repo.queue_depth))
    .bind(change.signed.map_or(repo.signed, i64::from))
    .bind(&repo.id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    queue::advance_locked(&app, &repo, &by.name).await?;
    app.repo(&name).await.map(Json)
}

fn check_approvals(approvals: i64) -> Reply<()> {
    if (0..=10).contains(&approvals) { Ok(()) } else { refuse(StatusCode::BAD_REQUEST, "0 to 10 approvals") }
}

async fn list_pulls(State(app): State<App>, _: Member, Path(repo): Path<String>) -> Reply<Json<Vec<Pull>>> {
    let repo = app.repo(&repo).await?;
    let pulls = sqlx::query_as("SELECT * FROM pulls WHERE repo_id = $1 ORDER BY number DESC LIMIT 200").bind(&repo.id);
    Ok(Json(pulls.fetch_all(&app.db).await?))
}

async fn open_pull(
    State(app): State<App>,
    by: Member,
    Path(repo): Path<String>,
    Json(new): Json<NewPull>,
) -> Reply<Json<PullView>> {
    let repo = app.writable_repo(&repo).await?;
    let number = pulls::open(&app, &repo, &by, new).await?;
    show(&app, &repo, number).await
}

async fn show(app: &App, repo: &Repo, number: i64) -> Reply<Json<PullView>> {
    pulls::view(app, repo, number).await.map(Json)
}

async fn show_pull(
    State(app): State<App>,
    _: Member,
    Path((repo, number)): Path<(String, i64)>,
) -> Reply<Json<PullDetails>> {
    pulls::details(&app, &app.repo(&repo).await?, number).await.map(Json)
}

async fn diff(State(app): State<App>, _: Member, Path((repo, number)): Path<(String, i64)>) -> Reply<String> {
    let repo = app.repo(&repo).await?;
    let pull = pulls::get(&app, &repo, number).await?;
    Ok(app.git.diff(&repo.name, &pull.base, &pull.head_sha).await?)
}

async fn comment(
    State(app): State<App>,
    by: Member,
    Path((repo, number)): Path<(String, i64)>,
    Json(new): Json<NewComment>,
) -> Reply<Json<PullView>> {
    let repo = app.writable_repo(&repo).await?;
    pulls::comment(&app, &repo, number, &by, new).await?;
    show(&app, &repo, number).await
}

async fn merge(
    State(app): State<App>,
    by: Member,
    Path((repo, number)): Path<(String, i64)>,
    Json(how): Json<Merge>,
) -> Reply<Json<PullView>> {
    let repo = app.writable_repo(&repo).await?;
    pulls::merge(&app, &repo, number, &by, how).await?;
    show(&app, &repo, number).await
}

async fn close(State(app): State<App>, by: Member, Path((repo, number)): Path<(String, i64)>) -> Reply<Json<PullView>> {
    let repo = app.writable_repo(&repo).await?;
    pulls::close(&app, &repo, number, &by).await?;
    show(&app, &repo, number).await
}

pub fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}
