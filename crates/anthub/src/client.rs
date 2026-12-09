//! What the commands share: the server's API, signed in to as a member, and the repo of the current directory.

use std::{io::BufRead, path::PathBuf, process::Command, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use clap::Args;
use serde::{Serialize, de::DeserializeOwned};
use ureq::http;

use crate::auth::{Session, SignIn};

#[derive(Debug, Args)]
pub struct Connect {
    /// The server; unset, that of the clone's remote origin
    #[arg(long, env = "ANTHUB_URL", global = true)]
    url: Option<String>,
    /// Credentials file of `ants auth` to sign in with
    #[arg(long, env = "ANTHUB_CREDS", global = true)]
    creds: Option<PathBuf>,
    /// The repo; unset, that of the clone's remote origin
    #[arg(long, short = 'R', global = true)]
    repo: Option<String>,
}

pub struct Client {
    pub url: String,
    pub session: Session,
    agent: ureq::Agent,
}

impl Connect {
    /// The URL and credentials file given, for `anthub init`.
    #[cfg(unix)]
    pub fn server(&self) -> Result<(String, PathBuf)> {
        let url = self.url.as_deref().context("name the URL clients will use with --url")?;
        let creds = self.creds.clone().context("name a human's credentials file with --creds")?;
        Ok((url.trim_end_matches('/').to_owned(), creds))
    }

    /// The server's URL and the repo's name in the clone's remote.
    fn origin() -> Option<(String, String)> {
        let origin = Command::new("git").args(["remote", "get-url", "origin"]).output().ok()?;
        let origin = String::from_utf8(origin.stdout).ok()?;
        let (url, repo) = origin.trim().rsplit_once('/')?;
        Some((url.to_owned(), repo.trim_end_matches(".git").to_owned()))
    }

    pub fn repo(&self) -> Result<String> {
        self.repo.clone().or_else(|| Some(Self::origin()?.1)).context("not in a clone: name the repo with --repo")
    }

    pub fn client(&self) -> Result<Client> {
        self.client_with_timeout(Duration::from_mins(2))
    }

    pub fn client_with_timeout(&self, timeout: Duration) -> Result<Client> {
        let url = self.url.clone().or_else(|| Some(Self::origin()?.0));
        self.client_of(&url.context("not in a clone: name the server with --url or ANTHUB_URL")?, timeout)
    }

    pub fn credentials(&self) -> Result<PathBuf> {
        self.creds
            .clone()
            .or_else(|| std::env::var_os("ANTS_CREDS").map(PathBuf::from))
            .context("name the credentials file with --creds, ANTHUB_CREDS or ANTS_CREDS")
    }

    fn client_of(&self, url: &str, timeout: Duration) -> Result<Client> {
        let url = url.trim_end_matches('/');
        let uri: http::Uri = url.parse().with_context(|| format!("{url} is no URL"))?;
        let local = matches!(uri.host(), Some("127.0.0.1" | "localhost" | "[::1]"));
        ensure!(uri.scheme_str() == Some("https") || local, "{url} is not https, which the session needs");
        let file = self.credentials()?;
        let creds = std::fs::read_to_string(&file).with_context(|| format!("reading {}", file.display()))?;
        let agent = ureq::Agent::config_builder().timeout_global(Some(timeout)).http_status_as_error(false);
        let mut client = Client {
            url: url.to_owned(),
            session: Session { name: String::new(), token: String::new(), expires_at: 0 },
            agent: agent.build().new_agent(),
        };
        client.session = client.post("/api/session", &SignIn::new(&creds, url)?)?;
        Ok(client)
    }
}

impl Client {
    pub fn text(&self, method: &str, path: &str, body: Option<&impl Serialize>) -> Result<String> {
        let request = http::Request::builder()
            .method(method)
            .uri(format!("{}{path}", self.url))
            .header("authorization", format!("Bearer {}", self.session.token))
            .header(crate::VERSION_HEADER, crate::VERSION)
            .header("content-type", "application/json");
        let answer = match body {
            Some(body) => self.agent.run(request.body(serde_json::to_string(body)?)?),
            None => self.agent.run(request.body(())?),
        };
        let mut answer = answer.with_context(|| format!("asking {}", self.url))?;
        let text = answer.body_mut().with_config().limit(256 << 20).read_to_string()?;
        if !answer.status().is_success() {
            let error = serde_json::from_str::<serde_json::Value>(&text).ok();
            bail!("{}", error.as_ref().and_then(|e| e["error"].as_str()).unwrap_or(&text));
        }
        Ok(text)
    }

    pub fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        Ok(serde_json::from_str(&self.text("GET", path, None::<&()>)?)?)
    }

    pub fn post<T: DeserializeOwned>(&self, path: &str, body: &impl Serialize) -> Result<T> {
        Ok(serde_json::from_str(&self.text("POST", path, Some(body))?)?)
    }
}

/// `git`, signing in to the server at `url` through `anthub credential` alone: not through the user's other helpers,
/// which would store the short-lived token.
pub fn git_for(url: &str) -> Result<Command> {
    let mut git = Command::new("git");
    git.arg("-c").arg(format!("credential.{url}.helper="));
    git.arg("-c").arg(format!("credential.{url}.helper={}", credential_helper()?));
    Ok(git)
}

fn credential_helper() -> Result<String> {
    let path = std::env::current_exe()?;
    let path = path.to_string_lossy();
    #[cfg(windows)]
    let path = path.replace('\\', "/");
    Ok(format!("!'{}' credential", path.replace('\'', r"'\''")))
}

pub fn clone(connect: &Connect, repo: &str, dir: Option<PathBuf>) -> Result<()> {
    let url = connect.url.as_deref().context("name the server with --url or ANTHUB_URL")?.trim_end_matches('/');
    let dir = dir.unwrap_or_else(|| repo.into());
    let cloned = git_for(url)?.arg("clone").arg(format!("{url}/{repo}.git")).arg(&dir).status()?;
    ensure!(cloned.success(), "git clone failed");
    set_up(url, &dir)
}

/// Have git sign in by itself in the clone `dir`.
pub fn set_up(url: &str, dir: &std::path::Path) -> Result<()> {
    let helper = credential_helper()?;
    let key = format!("credential.{url}.helper");
    for args in [["--replace-all", &key, ""], ["--add", &key, &helper]] {
        let set = Command::new("git").arg("-C").arg(dir).arg("config").args(args).status()?;
        ensure!(set.success(), "git config failed");
    }
    Ok(())
}

/// git's credential helper: answers `get` with a session token as the password.
pub fn credential(connect: &Connect, action: &str) -> Result<()> {
    if action != "get" {
        return Ok(());
    }
    let lines: Vec<String> = std::io::stdin().lock().lines().collect::<std::io::Result<_>>()?;
    let field =
        |name: &str| lines.iter().find_map(|l| l.strip_prefix(name)).with_context(|| format!("git sent no {name}"));
    let url = format!("{}://{}", field("protocol=")?, field("host=")?);
    let session = connect.client_of(&url, Duration::from_mins(2))?.session;
    println!("username={}\npassword={}\npassword_expiry_utc={}", session.name, session.token, session.expires_at);
    Ok(())
}
