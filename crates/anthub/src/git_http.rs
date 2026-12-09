//! git's smart HTTP protocol, served by `git upload-pack` and `git receive-pack`.

use std::{fs::File, io::Read, path::Path as FsPath, process::Stdio, time::Duration};

use axum::{
    body::{Body, BodyDataStream, Bytes, HttpBody},
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::StreamExt;
use serde::Deserialize;
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    process::Command,
    time::timeout,
};
use tokio_util::io::ReaderStream;

use crate::{
    api::Repo,
    auth::Member,
    pulls, queue,
    server::{App, Fail, Reply, refuse},
};

/// The most a fetch's request and the list of refs a push changes may take.
const MAX_REQUEST: u64 = 16 << 20;
const MAX_PUSH: u64 = 256 << 20;
const PUSH_IDLE: Duration = Duration::from_secs(30);
pub(crate) const PUSH_SLOTS: usize = 4;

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
        "git-receive-pack" => {
            app.writable(&repo.name)?;
            "receive-pack"
        }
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
    app.writable(&repo.name)?;
    let body = PushBody::new(body, MAX_PUSH, PUSH_IDLE)?;
    // Keep the slot through cleanup, even if the connection drops during a pending file write.
    tokio::spawn(async move {
        let _slot = app
            .push_uploads
            .try_acquire()
            .map_err(|_| Fail(StatusCode::SERVICE_UNAVAILABLE, "all push upload slots are busy; retry later".into()))?;
        stage(&app, &by, &repo, &headers, body).await
    })
    .await?
}

struct PushBody {
    stream: BodyDataStream,
    remaining: u64,
    idle: Duration,
}

impl PushBody {
    fn new(body: Body, max: u64, idle: Duration) -> Reply<Self> {
        if body.size_hint().lower() > max {
            return push_too_large();
        }
        Ok(Self { stream: body.into_data_stream(), remaining: max, idle })
    }

    async fn next(&mut self) -> Reply<Option<Bytes>> {
        let next = timeout(self.idle, async {
            loop {
                match self.stream.next().await {
                    Some(Ok(chunk)) if chunk.is_empty() => {}
                    other => break other,
                }
            }
        })
        .await;
        match next {
            Ok(Some(Ok(chunk))) => {
                let Some(remaining) = self.remaining.checked_sub(chunk.len() as u64) else {
                    return push_too_large();
                };
                self.remaining = remaining;
                Ok(Some(chunk))
            }
            Ok(None) => Ok(None),
            Ok(Some(Err(error))) => {
                tracing::debug!("push upload interrupted: {error:#}");
                refuse(StatusCode::BAD_REQUEST, "push upload interrupted")
            }
            Err(_) => refuse(StatusCode::REQUEST_TIMEOUT, "push upload idle for too long"),
        }
    }
}

fn push_too_large<T>() -> Reply<T> {
    refuse(StatusCode::PAYLOAD_TOO_LARGE, "push upload exceeds the body size limit")
}

async fn stage(app: &App, by: &Member, repo: &Repo, headers: &HeaderMap, mut body: PushBody) -> Reply<Response> {
    let mut start = Vec::new();
    let mut commands = Commands { list: Vec::new(), side_band: false };
    let mut offset = 0;
    let pack = loop {
        let Some(chunk) = body.next().await? else {
            return refuse(StatusCode::BAD_REQUEST, "not a push");
        };
        let prefix = chunk.len().min(MAX_REQUEST as usize - start.len());
        start.extend_from_slice(&chunk[..prefix]);
        if commands.parse(&start, &mut offset) {
            break chunk.slice(prefix..);
        }
        if start.len() == MAX_REQUEST as usize {
            return refuse(StatusCode::PAYLOAD_TOO_LARGE, "push command list exceeds the size limit");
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
        while body.next().await?.is_some() {}
        return Ok(answer("receive-pack", "result", commands.refusal(&why)));
    }

    let upload = spool(&app.config.data, start, pack, body).await?;
    receive(app, by, repo, headers, commands, upload).await
}

async fn spool(data: &FsPath, start: Vec<u8>, pack: Bytes, mut body: PushBody) -> Reply<File> {
    // Stage on disk so the queue never waits for the network and a pack need not fit in memory.
    let mut upload = tokio::fs::File::from_std(tempfile::tempfile_in(data)?);
    upload.write_all(&start).await?;
    drop(start);
    upload.write_all(&pack).await?;
    drop(pack);
    loop {
        // A pending Tokio file write can retain the anonymous file after a body error.
        upload.flush().await?;
        let Some(chunk) = body.next().await? else { break };
        upload.write_all(&chunk).await?;
    }
    upload.rewind().await?;
    Ok(upload.into_std().await)
}

async fn receive(
    app: &App,
    by: &Member,
    repo: &Repo,
    headers: &HeaderMap,
    commands: Commands,
    upload: File,
) -> Reply<Response> {
    let _merging = queue::lock(app, repo).await?;
    let result = git(app, repo, "receive-pack", headers, false).stdin(upload).spawn()?.wait_with_output().await?;
    // Attribute all branches before advancing, which can refresh any armed pull request.
    let mut has_branch = false;
    for command in &commands.list {
        if let Some(branch) = command.name.strip_prefix("refs/heads/") {
            has_branch = true;
            if let Err(e) = pulls::pushed(app, repo, branch, &by.name).await {
                tracing::error!("refreshing {}/{branch} after push: {e:?}", repo.name);
            }
        }
    }
    if has_branch && let Err(e) = queue::advance_locked(app, repo, &by.name).await {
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

impl Commands {
    /// Resume at the first incomplete packet; return true once the ref list ends.
    fn parse(&mut self, start: &[u8], offset: &mut usize) -> bool {
        loop {
            let rest = &start[*offset..];
            let Some(length) = rest
                .get(..4)
                .and_then(|hex| std::str::from_utf8(hex).ok())
                .and_then(|hex| usize::from_str_radix(hex, 16).ok())
            else {
                return false;
            };
            if length < 4 {
                return true;
            }
            let Some(line) = rest.get(4..length) else { return false };
            *offset += length;
            let mut parts = line.splitn(2, |b| *b == 0);
            let command = String::from_utf8_lossy(parts.next().unwrap_or_default());
            if let Some(capabilities) = parts.next() {
                self.side_band = String::from_utf8_lossy(capabilities).split_whitespace().any(|c| c == "side-band-64k");
            }
            if let [old, new, name] = command.trim_end().splitn(3, ' ').collect::<Vec<_>>()[..] {
                let none = |sha: &str| sha.bytes().all(|b| b == b'0');
                // receive-pack treats a deletion naming no old commit as a corrupt ref, and deletes whatever is there.
                self.list.push(RefChange { name: name.to_owned(), creates: none(old) && !none(new) });
            }
        }
    }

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

#[cfg(test)]
mod tests {
    use std::io;

    use futures::stream;

    use super::*;

    #[tokio::test]
    async fn push_size_limit_counts_streamed_bytes_before_spooling() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            PushBody::new(Body::from("123456789"), 8, PUSH_IDLE).err().unwrap().0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        for tail in ["abcd", "abcde"] {
            let stream = stream::iter([Ok::<_, io::Error>("0000"), Ok(tail)]);
            let mut body = PushBody::new(Body::from_stream(stream), 8, PUSH_IDLE).unwrap();
            let start = body.next().await.unwrap().unwrap().to_vec();
            let result = spool(dir.path(), start, Bytes::new(), body).await;
            if tail.len() == 4 {
                let mut staged = Vec::new();
                result.unwrap().read_to_end(&mut staged).unwrap();
                assert_eq!(staged, b"0000abcd");
            } else {
                assert_eq!(result.unwrap_err().0, StatusCode::PAYLOAD_TOO_LARGE);
            }
            assert!(dir.path().read_dir().unwrap().next().is_none());
        }
    }

    #[tokio::test]
    async fn push_spool_is_discarded_on_idle_or_interrupted_body() {
        let dir = tempfile::tempdir().unwrap();
        let start = || stream::iter([Ok::<_, io::Error>("0000"), Ok("part of a pack")]);
        let idle = Duration::from_millis(10);
        let interrupted = io::Error::from(io::ErrorKind::ConnectionReset);
        for (body, expected) in [
            (Body::from_stream(start().chain(stream::pending())), StatusCode::REQUEST_TIMEOUT),
            (Body::from_stream(start().chain(stream::iter([Err(interrupted)]))), StatusCode::BAD_REQUEST),
        ] {
            let mut body = PushBody::new(body, MAX_PUSH, idle).unwrap();
            let start = body.next().await.unwrap().unwrap().to_vec();
            assert_eq!(spool(dir.path(), start, Bytes::new(), body).await.unwrap_err().0, expected);
            assert!(dir.path().read_dir().unwrap().next().is_none());
        }
    }
}
