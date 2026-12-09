//! git's smart HTTP protocol, served by `git upload-pack` and `git receive-pack`.

use std::{fs::File, io::Read, process::Stdio};

use axum::{
    body::{Body, Bytes},
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::StreamExt;
use serde::Deserialize;
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    process::Command,
};
use tokio_util::io::ReaderStream;

use crate::{
    api::Repo,
    auth::Member,
    pulls, queue,
    server::{App, Reply, refuse},
};

/// The most a fetch's request and the list of refs a push changes may take.
const MAX_REQUEST: u64 = 16 << 20;

#[derive(Deserialize)]
pub struct Service {
    service: String,
}

async fn repo(app: &App, path: &str) -> Reply<Repo> {
    app.repo(path.strip_suffix(".git").unwrap_or(path)).await
}

fn git(app: &App, repo: &Repo, service: &str, headers: &HeaderMap, advertise: bool) -> Command {
    let mut git = app.git.command();
    if headers.get("git-protocol").is_some_and(|v| v == "version=2") {
        git.env("GIT_PROTOCOL", "version=2");
    }
    if service == "upload-pack" {
        git.args(["-c", "uploadpack.hideRefs=refs/anthub", "-c", "uploadpack.allowTipSHA1InWant=true"]);
    } else if service == "receive-pack" {
        git.args(["-c", "receive.hideRefs=refs/anthub"]);
    }
    git.args([service, "--stateless-rpc"]).args(advertise.then_some("--http-backend-info-refs"));
    git.arg(app.git.dir(&repo.name)).stdin(Stdio::piped()).stdout(Stdio::piped());
    git
}

fn answer(service: &str, what: &str, body: impl Into<Body>) -> Response {
    let kind = format!("application/x-git-{service}-{what}");
    ([(header::CONTENT_TYPE, kind), (header::CACHE_CONTROL, "no-cache".into())], body.into()).into_response()
}

pub async fn refs(
    State(app): State<App>,
    _: Member,
    Path(path): Path<String>,
    Query(asked): Query<Service>,
    headers: HeaderMap,
) -> Reply<Response> {
    let repo = repo(&app, &path).await?;
    let service = match asked.service.as_str() {
        "git-upload-pack" => "upload-pack",
        "git-receive-pack" => "receive-pack",
        _ => return refuse(StatusCode::FORBIDDEN, "no such service"),
    };
    let refs = git(&app, &repo, service, &headers, true).output().await?;
    let mut body = packet(format!("# service=git-{service}\n").as_bytes());
    body.extend_from_slice(b"0000");
    body.extend(refs.stdout);
    Ok(answer(service, "advertisement", body))
}

pub async fn fetch(
    State(app): State<App>,
    _: Member,
    Path(path): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Response> {
    let repo = repo(&app, &path).await?;
    let Ok(mut request) = axum::body::to_bytes(body, MAX_REQUEST as usize).await else {
        return refuse(StatusCode::PAYLOAD_TOO_LARGE, "too long a request");
    };
    if headers.get(header::CONTENT_ENCODING).is_some_and(|v| v == "gzip") {
        let mut plain = Vec::new();
        flate2::read::GzDecoder::new(&request[..]).take(MAX_REQUEST).read_to_end(&mut plain)?;
        request = plain.into();
    }
    let mut child = git(&app, &repo, "upload-pack", &headers, false).spawn()?;
    let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return refuse(StatusCode::INTERNAL_SERVER_ERROR, "git has no pipes");
    };
    tokio::spawn(async move {
        let _ = stdin.write_all(&request).await;
        drop(stdin);
        let _ = child.wait().await;
    });
    Ok(answer("upload-pack", "result", Body::from_stream(ReaderStream::new(stdout))))
}

pub async fn push(
    State(app): State<App>,
    by: Member,
    Path(path): Path<String>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Response> {
    let repo = repo(&app, &path).await?;
    let mut body = body.into_data_stream();
    let mut start = Vec::new();
    let commands = loop {
        if let Some(commands) = commands(&start) {
            break commands;
        }
        match body.next().await {
            Some(chunk) if (start.len() as u64) < MAX_REQUEST => start.extend_from_slice(&chunk?),
            _ => return refuse(StatusCode::BAD_REQUEST, "not a push"),
        }
    };
    // The first push makes the default branch; from then on it changes by merging. receive-pack itself checks that the
    // old commit a command names is where the branch is.
    let default = format!("refs/heads/{}", repo.default_branch);
    let refusal = if commands.list.iter().any(|c| c.name == default && !c.creates) {
        Some(format!("{} changes through pull requests", repo.default_branch))
    } else if commands.list.iter().any(|c| c.name == default) && by.name != repo.owner {
        Some(format!("only {} can create {}", repo.owner, repo.default_branch))
    } else if commands.list.iter().any(|c| c.name == "refs/anthub" || c.name.starts_with("refs/anthub/")) {
        Some("hidden ref".into())
    } else {
        None
    };
    if let Some(why) = refusal {
        while body.next().await.is_some() {}
        return Ok(answer("receive-pack", "result", commands.refusal(&why)));
    }

    // Stage on disk so the queue never waits for the network and a pack need not fit in memory.
    let mut upload = tokio::fs::File::from_std(tempfile::tempfile_in(&app.config.data)?);
    upload.write_all(&start).await?;
    drop(start);
    while let Some(chunk) = body.next().await {
        upload.write_all(&chunk?).await?;
    }
    upload.flush().await?;
    upload.rewind().await?;
    let upload = upload.into_std().await;
    // Finish an uploaded push even if the client stops listening.
    tokio::spawn(receive(app, by, repo, headers, commands, upload)).await?
}

async fn receive(
    app: App,
    by: Member,
    repo: Repo,
    headers: HeaderMap,
    commands: Commands,
    upload: File,
) -> Reply<Response> {
    let _merging = queue::lock(&app, &repo).await?;
    let result = git(&app, &repo, "receive-pack", &headers, false).stdin(upload).spawn()?.wait_with_output().await?;
    // Attribute all branches before advancing, which can refresh any armed pull request.
    let mut has_branch = false;
    for command in &commands.list {
        if let Some(branch) = command.name.strip_prefix("refs/heads/") {
            has_branch = true;
            if let Err(e) = pulls::pushed(&app, &repo, branch, &by.name).await {
                tracing::error!("refreshing {}/{branch} after push: {e:?}", repo.name);
            }
        }
    }
    if has_branch && let Err(e) = queue::advance_locked(&app, &repo, &by.name).await {
        tracing::error!("advancing the queue of {} after push: {e:?}", repo.name);
    }
    if !result.status.success() {
        let why = format!("receive-pack for {} on {}: {}", by.name, repo.name, result.status);
        if result.stdout.is_empty() {
            return Err(anyhow::anyhow!("{why}").into());
        }
        tracing::warn!("{why}");
    }
    Ok(answer("receive-pack", "result", Bytes::from(result.stdout)))
}

struct RefChange {
    name: String,
    creates: bool,
}

struct Commands {
    list: Vec<RefChange>,
    side_band: bool,
}

/// The refs a push asks to change, once `start` holds them all.
fn commands(start: &[u8]) -> Option<Commands> {
    let mut found = Commands { list: Vec::new(), side_band: false };
    let mut rest = start;
    loop {
        let length = usize::from_str_radix(std::str::from_utf8(rest.get(..4)?).ok()?, 16).ok()?;
        if length < 4 {
            return Some(found);
        }
        let line = rest.get(4..length)?;
        rest = &rest[length..];
        let mut parts = line.splitn(2, |b| *b == 0);
        let command = String::from_utf8_lossy(parts.next()?).trim_end().to_owned();
        if let Some(capabilities) = parts.next() {
            found.side_band = String::from_utf8_lossy(capabilities).split_whitespace().any(|c| c == "side-band-64k");
        }
        if let [old, new, name] = command.splitn(3, ' ').collect::<Vec<_>>()[..] {
            let none = |sha: &str| sha.bytes().all(|b| b == b'0');
            // A deletion naming no old commit counts as no creation: receive-pack takes it for one of a corrupt ref,
            // and deletes whatever is there.
            found.list.push(RefChange { name: name.to_owned(), creates: none(old) && !none(new) });
        }
    }
}

impl Commands {
    /// receive-pack's report that none of them was done.
    fn refusal(&self, why: &str) -> Vec<u8> {
        let mut report = packet(b"unpack ok\n");
        for command in &self.list {
            report.extend(packet(format!("ng {} {why}\n", command.name).as_bytes()));
        }
        report.extend_from_slice(b"0000");
        if !self.side_band {
            return report;
        }
        let mut banded: Vec<u8> = report.chunks(60_000).flat_map(|part| packet(&[&[1], part].concat())).collect();
        banded.extend_from_slice(b"0000");
        banded
    }
}

fn packet(line: &[u8]) -> Vec<u8> {
    [format!("{:04x}", line.len() + 4).as_bytes(), line].concat()
}
