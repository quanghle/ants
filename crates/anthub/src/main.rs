//! A small git forge for an ants colony.

#[cfg_attr(not(unix), expect(dead_code, reason = "the API types are shared with the Unix-only server and runner"))]
mod api;
mod auth;
#[cfg(unix)]
mod ci_config;
mod client;
#[cfg(unix)]
mod config;
#[cfg(unix)]
mod db;
#[cfg(unix)]
mod git;
#[cfg(unix)]
mod git_http;
#[cfg(unix)]
mod jobs;
#[cfg(unix)]
mod notify;
mod public_key;
#[cfg(unix)]
mod pulls;
#[cfg(unix)]
mod queue;
#[cfg(unix)]
mod runner;
#[cfg(unix)]
mod server;
#[cfg(unix)]
mod signing;

use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use clap::{Parser, Subcommand};

use api::{
    CheckStatus, JobLog, KeyChange, MainChecks, Merge, NewComment, NewKey, NewPull, NewRepo, Pull, PullCommit,
    PullDetails, PullView, QueueEntry, Repo, RepoChange, Rerun, SignatureState, SigningKey, now_ms,
};
use client::Connect;
#[cfg(unix)]
use config::Config;

const VERSION: &str = match option_env!("ANTHUB_RELEASE_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};
const VERSION_HEADER: &str = "anthub-version";

#[derive(Parser)]
#[command(version = VERSION, about)]
struct Cli {
    #[command(flatten)]
    connect: Connect,
    /// Print the server's answer as JSON
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write a server's config file, trusting the colony of the credentials given with --creds
    #[cfg(unix)]
    Init {
        #[arg(long, default_value = "anthub.toml")]
        config: PathBuf,
        /// Where repositories and the SQLite database go
        #[arg(long)]
        data: PathBuf,
        /// sqlite:PATH or postgres://USER:PASSWORD@HOST/DATABASE; unset, SQLite in --data
        #[arg(long)]
        database: Option<String>,
    },
    /// Run the server
    #[cfg(unix)]
    Serve {
        #[arg(long, default_value = "anthub.toml")]
        config: PathBuf,
    },
    /// Move to another database: copy everything from the config file's into an empty one, with the server stopped
    #[cfg(unix)]
    MoveDatabase {
        #[arg(long, default_value = "anthub.toml")]
        config: PathBuf,
        /// sqlite:PATH or postgres://USER:PASSWORD@HOST/DATABASE
        to: String,
    },
    /// Take CI jobs matching this runner's labels
    #[cfg(unix)]
    Runner {
        /// Label of jobs to take; may be repeated (default: default)
        #[arg(long)]
        label: Vec<String>,
        /// Take at most one job, then exit
        #[arg(long)]
        once: bool,
        /// Local NAME=value file; this runner takes only main jobs
        #[arg(long)]
        secrets: Option<PathBuf>,
    },
    /// Clone a repo, with git signing in by itself from then on
    Clone { name: String, dir: Option<PathBuf> },
    /// Have git sign in by itself in this clone, whose remote origin is on the server
    Setup,
    /// git's credential helper
    #[command(hide = true)]
    Credential { action: String },
    /// SSH commit signing keys
    #[command(subcommand)]
    Key(KeyCmd),
    /// Repos
    #[command(subcommand)]
    Repo(RepoCmd),
    /// Pull requests
    #[command(subcommand)]
    Pr(PrCmd),
    /// CI checks
    #[command(subcommand)]
    Ci(CiCmd),
    /// Show the merge queue and its checks
    Queue,
}

#[derive(Subcommand)]
enum KeyCmd {
    /// Register an OpenSSH public key
    Add { file: PathBuf },
    /// List registered keys, including retired and revoked keys
    List { member: Option<String> },
    /// Retire a signing key without invalidating earlier signatures
    Remove { fingerprint: String },
    /// Distrust a leaked signing key, including earlier signatures
    Revoke { fingerprint: String },
}

#[derive(Subcommand)]
enum CiCmd {
    /// Run checks from the working tree without credentials or secrets
    #[cfg(unix)]
    Run {
        name: Option<String>,
        /// Run only shard I/N
        #[arg(long, requires = "name", conflicts_with = "list")]
        shard: Option<String>,
        /// List checks, runner labels and shard counts
        #[arg(long)]
        list: bool,
    },
    /// Print the log of a pull request or main check
    Log {
        #[arg(required_unless_present = "main")]
        number: Option<i64>,
        #[arg(long, conflicts_with = "number")]
        main: bool,
        #[arg(long)]
        check: Option<String>,
        /// Shard number (starting at one)
        #[arg(long, value_parser = clap::value_parser!(i64).range(1..=16))]
        shard: Option<i64>,
        /// Follow the job until it ends
        #[arg(long, short)]
        follow: bool,
    },
    /// Build a fresh trial or rerun checks at the current main commit
    Rerun {
        #[arg(required_unless_present = "main")]
        number: Option<i64>,
        #[arg(long, conflicts_with = "number")]
        main: bool,
        #[arg(long)]
        check: Option<String>,
    },
}

#[derive(Subcommand)]
enum RepoCmd {
    /// Create an empty repo
    Create {
        name: String,
        /// Approvals a pull request needs
        #[arg(long, default_value_t = 1)]
        approvals: i64,
        /// Require verified SSH signatures on pull commits
        #[arg(long)]
        signed: bool,
    },
    List,
    /// Change the repository's merge rules
    #[command(visible_alias = "set")]
    Edit {
        /// Repository name; unset, use -R or the clone's origin
        name: Option<String>,
        #[arg(long)]
        approvals: Option<i64>,
        /// One required group, such as 'team-*|owner'; may be repeated
        #[arg(long, conflicts_with = "clear_approvers")]
        approvers: Vec<String>,
        /// Remove all approver groups
        #[arg(long)]
        clear_approvers: bool,
        /// One required pull check; may be repeated
        #[arg(long, conflicts_with = "require_all")]
        require: Vec<String>,
        /// Require all pull checks in the candidate's CI file (the default)
        #[arg(long)]
        require_all: bool,
        #[arg(long)]
        queue_depth: Option<i64>,
        /// Require verified SSH signatures on pull commits
        #[arg(long, conflicts_with = "no_signed")]
        signed: bool,
        /// Do not require verified signatures
        #[arg(long)]
        no_signed: bool,
    },
}

#[derive(Subcommand)]
enum PrCmd {
    /// Open a pull request for a pushed branch
    Create {
        #[arg(long, short)]
        title: String,
        #[arg(long, short, default_value = "")]
        body: String,
        /// The branch; unset, the current one
        #[arg(long)]
        head: Option<String>,
        /// Who to ask for a review; may be repeated
        #[arg(long, short)]
        reviewer: Vec<String>,
    },
    List,
    /// Show a pull request, its discussion and what keeps it from merging
    Show {
        number: i64,
    },
    Diff {
        number: i64,
    },
    Comment {
        number: i64,
        body: String,
        /// The file it is about
        #[arg(long, default_value = "")]
        path: String,
        #[arg(long, default_value_t = 0)]
        line: i64,
    },
    /// Approve the commit reviewed
    Approve {
        number: i64,
        /// The commit reviewed, as `pr show` gives it: refused if the pull request has moved on
        #[arg(long)]
        commit: String,
        #[arg(default_value = "")]
        body: String,
    },
    /// Ask for changes: it cannot merge until the same reviewer approves
    Reject {
        number: i64,
        #[arg(long)]
        commit: String,
        body: String,
    },
    /// Arm a pull request for the merge queue, or disarm it
    Merge {
        number: i64,
        /// As one commit
        #[arg(long, conflicts_with = "cancel")]
        squash: bool,
        #[arg(long)]
        cancel: bool,
    },
    Close {
        number: i64,
    },
}

fn main() -> Result<()> {
    #[cfg(unix)]
    {
        let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,sqlx=warn".into());
        tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    }
    let Cli { connect, json, command } = Cli::parse();
    match command {
        #[cfg(unix)]
        Cmd::Init { config, data, database } => init(&connect, &config, &data, database),
        #[cfg(unix)]
        Cmd::Serve { config } => runtime()?.block_on(server::serve(Config::load(&config)?)),
        #[cfg(unix)]
        Cmd::MoveDatabase { config, to } => {
            let from = Config::load(&config)?.database;
            ensure!(from != to, "{to} is the database in use");
            let copied =
                runtime()?.block_on(async { db::copy(&db::open(&from).await?, &db::open(&to).await?).await })?;
            println!("copied {copied} rows: now set database in {} and start the server", config.display());
            Ok(())
        }
        #[cfg(unix)]
        Cmd::Runner { label, once, secrets } => runner::run(&connect, label, once, secrets.as_deref()),
        Cmd::Clone { name, dir } => client::clone(&connect, &name, dir),
        Cmd::Setup => client::set_up(&connect.client()?.url, Path::new(".")),
        Cmd::Credential { action } => client::credential(&connect, &action),
        Cmd::Key(command) => key(&connect, json, command),
        Cmd::Repo(command) => repo(&connect, json, command),
        Cmd::Pr(command) => pr(&connect, json, command),
        Cmd::Ci(command) => ci(&connect, json, command),
        Cmd::Queue => {
            let entries: Vec<QueueEntry> = connect.client()?.get(&format!("/api/repos/{}/queue", connect.repo()?))?;
            print(json, &entries, || {
                if entries.is_empty() {
                    println!("merge queue is empty");
                }
                for entry in &entries {
                    println!("{}: #{} {}", entry.position, entry.number, entry.state);
                    if !entry.sha.is_empty() {
                        println!("  {} on {}", entry.sha, entry.base);
                    }
                    show_checks(&entry.checks);
                }
            })
        }
    }
}

#[cfg(unix)]
fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread().enable_all().build()?)
}

#[cfg(unix)]
fn init(connect: &Connect, file: &Path, data: &Path, database: Option<String>) -> Result<()> {
    ensure!(!file.exists(), "{} exists", file.display());
    let (url, creds) = connect.server()?;
    let account = auth::SignIn::new(&std::fs::read_to_string(&creds)?, &url)?.account()?;
    std::fs::create_dir_all(data)?;
    let data = data.canonicalize()?;
    let revoked = creds.canonicalize()?.with_file_name("revoked.json");
    let config = Config {
        url,
        listen: ([127, 0, 0, 1], 4290).into(),
        database: database.unwrap_or_else(|| format!("sqlite:{}", data.join("anthub.db").display())),
        data,
        accounts: vec![account],
        revoked: Some(revoked),
        runners: Vec::new(),
        archived: Default::default(),
        notify: Vec::new(),
    };
    // Its database URL may hold a password.
    auth::write_private(file, toml::to_string(&config)?.as_bytes())?;
    println!("wrote {}: start the server with `anthub serve --config {0}`", file.display());
    Ok(())
}

fn print(json: bool, answer: &impl serde::Serialize, text: impl FnOnce()) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(answer)?);
    } else {
        text();
    }
    Ok(())
}

fn key(connect: &Connect, json: bool, command: KeyCmd) -> Result<()> {
    let client = connect.client()?;
    let line = |key: &SigningKey| {
        let state = if key.revoked != 0 {
            "revoked"
        } else if key.removed_at != 0 {
            "removed"
        } else {
            "active"
        };
        println!("{}  {}  {state}  {}", key.member, key.fingerprint, key.key);
    };
    match command {
        KeyCmd::Add { file } => {
            let mut text = String::new();
            std::fs::File::open(&file)
                .and_then(|file| file.take(public_key::MAX_KEY_BYTES as u64 + 1).read_to_string(&mut text))
                .with_context(|| format!("reading public key {}", file.display()))?;
            let key: SigningKey = client.post("/api/keys", &NewKey { key: public_key::public_key(&text)? })?;
            print(json, &key, || line(&key))
        }
        KeyCmd::List { member } => {
            let path = match member {
                Some(member) => {
                    ensure!(public_key::plain_principal(&member), "not a valid member name");
                    format!("/api/keys?member={member}")
                }
                None => "/api/keys".into(),
            };
            let keys: Vec<SigningKey> = client.get(&path)?;
            print(json, &keys, || {
                if keys.is_empty() {
                    println!("no signing keys");
                }
                keys.iter().for_each(line);
            })
        }
        KeyCmd::Remove { fingerprint } => {
            let key: SigningKey = client.post("/api/keys/remove", &KeyChange { fingerprint })?;
            print(json, &key, || line(&key))
        }
        KeyCmd::Revoke { fingerprint } => {
            let key: SigningKey = client.post("/api/keys/revoke", &KeyChange { fingerprint })?;
            print(json, &key, || line(&key))
        }
    }
}

fn repo(connect: &Connect, json: bool, command: RepoCmd) -> Result<()> {
    let client = connect.client()?;
    let line = |r: &Repo| {
        let signed = if r.signed != 0 { ", signed commits required" } else { "" };
        println!("{}/{}.git  owner {}, {} approvals{signed}", client.url, r.name, r.owner, r.approvals);
    };
    match command {
        RepoCmd::List => {
            let repos: Vec<Repo> = client.get("/api/repos")?;
            print(json, &repos, || repos.iter().for_each(line))
        }
        RepoCmd::Create { name, approvals, signed } => {
            let repo: Repo = client.post("/api/repos", &NewRepo { name, approvals, signed })?;
            print(json, &repo, || line(&repo))
        }
        RepoCmd::Edit {
            name,
            approvals,
            approvers,
            clear_approvers,
            require,
            require_all,
            queue_depth,
            signed,
            no_signed,
        } => {
            let change = RepoChange {
                approvals,
                approvers: (clear_approvers || !approvers.is_empty()).then_some(approvers),
                require: (require_all || !require.is_empty()).then_some(require),
                queue_depth,
                signed: (signed || no_signed).then_some(signed),
            };
            ensure!(
                change.approvals.is_some()
                    || change.approvers.is_some()
                    || change.require.is_some()
                    || change.queue_depth.is_some()
                    || change.signed.is_some(),
                "no merge rules specified"
            );
            let name = name.map_or_else(|| connect.repo(), Ok)?;
            ensure!(
                name.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"-_".contains(&b))
                    && !name.is_empty(),
                "not a repository name"
            );
            let path = format!("/api/repos/{name}");
            let repo: Repo = serde_json::from_str(&client.text("PATCH", &path, Some(&change))?)?;
            print(json, &repo, || {
                line(&repo);
                println!("queue depth: {}", repo.queue_depth);
                println!(
                    "approver groups: {}",
                    if repo.approvers.is_empty() { "none".into() } else { repo.approvers.replace('\n', ", ") }
                );
                println!(
                    "required checks: {}",
                    if repo.require.is_empty() { "all pull checks".into() } else { repo.require.replace('\n', ", ") }
                );
            })
        }
    }
}

fn pr(connect: &Connect, json: bool, command: PrCmd) -> Result<()> {
    let client = connect.client()?;
    let pulls = format!("/api/repos/{}/pulls", connect.repo()?);
    let verdict = |number, verdict: &str, sha, body| -> Result<PullView> {
        let new = NewComment { body, verdict: verdict.into(), sha, ..NewComment::default() };
        client.post(&format!("{pulls}/{number}/comments"), &new)
    };
    let view: PullView = match command {
        PrCmd::List => {
            let all: Vec<Pull> = client.get(&pulls)?;
            return print(json, &all, || {
                for p in &all {
                    println!("#{} {} {} ({} by {})", p.number, p.state, p.title, p.head, p.author);
                }
            });
        }
        PrCmd::Diff { number } => {
            print!("{}", client.text("GET", &format!("{pulls}/{number}/diff"), None::<&()>)?);
            return Ok(());
        }
        PrCmd::Create { title, body, head, reviewer } => {
            let head = head.map_or_else(current_branch, Ok)?;
            client.post(&pulls, &NewPull { title, body, head, reviewers: reviewer })?
        }
        PrCmd::Show { number } => {
            let details: PullDetails = client.get(&format!("{pulls}/{number}"))?;
            return print(json, &details, || show(&details.view, &details.commits));
        }
        PrCmd::Comment { number, body, path, line } => {
            let new = NewComment { body, path, line, ..NewComment::default() };
            client.post(&format!("{pulls}/{number}/comments"), &new)?
        }
        PrCmd::Approve { number, commit, body } => verdict(number, "approve", commit, body)?,
        PrCmd::Reject { number, commit, body } => verdict(number, "changes", commit, body)?,
        PrCmd::Merge { number, squash, cancel } => {
            client.post(&format!("{pulls}/{number}/merge"), &Merge { squash, cancel })?
        }
        PrCmd::Close { number } => client.post(&format!("{pulls}/{number}/close"), &())?,
    };
    print(json, &view, || show(&view, &[]))
}

fn ci(connect: &Connect, json: bool, command: CiCmd) -> Result<()> {
    #[cfg(unix)]
    if let CiCmd::Run { name, shard, list } = &command {
        return runner::local(connect, name.as_deref(), shard.as_deref(), *list);
    }
    let mut client = connect.client()?;
    let repo = format!("/api/repos/{}", connect.repo()?);
    match command {
        #[cfg(unix)]
        CiCmd::Run { .. } => unreachable!(),
        CiCmd::Rerun { number, main, check } => {
            client.text("POST", &format!("{repo}/rerun"), Some(&Rerun { pull: number, main, check }))?;
            if let Some(number) = number {
                let view: PullView = client.get(&format!("{repo}/pulls/{number}"))?;
                print(json, &view, || show(&view, &[]))
            } else {
                let main: MainChecks = client.get(&format!("{repo}/ci/main"))?;
                print(json, &main, || {
                    println!("main at {}", main.sha);
                    show_checks(&main.checks);
                })
            }
        }
        CiCmd::Log { number, main: _, check, shard, follow } => {
            let statuses = if let Some(number) = number {
                let mut view = client.get::<PullView>(&format!("{repo}/pulls/{number}"))?;
                if let Some(entry) = view.queue {
                    view.checks.retain(|check| !entry.checks.iter().any(|gate| gate.name == check.name));
                    view.checks.extend(entry.checks);
                }
                view.checks
            } else {
                client.get::<MainChecks>(&format!("{repo}/ci/main"))?.checks
            };
            let mut checks = statuses.iter().filter(|c| check.as_ref().is_none_or(|name| name == &c.name));
            let check = checks.next().context("no matching CI check at this commit")?;
            ensure!(checks.next().is_none(), "more than one CI check: select one with --check");
            if check.jobs.is_empty() && shard.is_none() {
                println!("{}", check.summary);
                return Ok(());
            }
            let mut jobs = check.jobs.iter().filter(|job| shard.is_none_or(|i| job.shard == i));
            let job = jobs.next().context("no matching CI shard")?;
            ensure!(jobs.next().is_none(), "more than one shard: select one with --shard");
            let mut from = 0;
            loop {
                if client.session.expires_at <= now_ms().unsigned_abs() / 1000 + 30 {
                    client = connect.client()?;
                }
                let chunk: JobLog = client.get(&format!("/api/jobs/{}/log?from={from}", job.id))?;
                print!("{}", chunk.log);
                std::io::stdout().flush()?;
                from = chunk.next;
                if !chunk.more {
                    if !follow || !matches!(chunk.state.as_str(), "queued" | "running") {
                        return Ok(());
                    }
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        }
    }
}

fn current_branch() -> Result<String> {
    let branch = std::process::Command::new("git").args(["branch", "--show-current"]).output()?;
    let branch = String::from_utf8(branch.stdout)?.trim().to_owned();
    ensure!(!branch.is_empty(), "on no branch: name one with --head");
    Ok(branch)
}

fn show(view: &PullView, commits: &[PullCommit]) {
    let p = &view.pull;
    println!(
        "#{} {}\n{} by {}, {} into {}, commit {}",
        p.number, p.title, p.state, p.author, p.head, p.base, p.head_sha
    );
    for commit in commits {
        let signature = match (&commit.signature.state, &commit.signature.signer) {
            (SignatureState::Verified, Some(signer)) => format!("verified by {signer}"),
            (SignatureState::Unsigned, _) => "unsigned".into(),
            _ => "unverified".into(),
        };
        let subject = commit.subject.replace(char::is_control, " ");
        println!("  {} {subject} ({signature})", commit.sha.get(..7).unwrap_or(&commit.sha));
    }
    if !p.trial_sha.is_empty() {
        println!("trial {} against {} ({} commits behind)", p.trial_sha, p.trial_base, view.trial_behind);
    }
    if !view.ci.is_empty() {
        println!("CI: {}", view.ci);
        show_checks(&view.checks);
    }
    if let Some(entry) = &view.queue {
        println!("merge queue: position {}, {}", entry.position, entry.state);
        show_checks(&entry.checks);
    } else if !p.armed.is_empty() {
        println!("merge armed ({})", p.armed);
    }

    if !view.blockers.is_empty() {
        println!("cannot merge: {}", view.blockers.join("; "));
    }
    if !p.body.is_empty() {
        println!("\n{}", p.body);
    }
    for c in &view.comments {
        let did = match c.verdict.as_str() {
            "approve" => " approves",
            "changes" => " asks for changes",
            _ => "",
        };
        let at = if c.path.is_empty() { String::new() } else { format!(" on {}:{}", c.path, c.line) };
        println!("\n{}{did}{at}:\n{}", c.author, c.body);
    }
}

fn show_checks(checks: &[CheckStatus]) {
    for check in checks {
        let status = if check.jobs.len() > 1 {
            let shards: Vec<_> = check.jobs.iter().map(|job| format!("{} {}", job.shard, job.state)).collect();
            format!(" ({})", shards.join(", "))
        } else {
            String::new()
        };
        println!("  {}: {}{status}", check.name, check.state);
        if !check.summary.is_empty() {
            println!("    {}", check.summary);
        }
    }
}
