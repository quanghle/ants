//! A small git forge for an ants colony.

mod api;
mod auth;
mod client;
mod config;
mod db;
mod git;
mod git_http;
mod jobs;
mod notify;
mod pulls;
mod runner;
mod server;

use std::path::{Path, PathBuf};

use anyhow::{Result, ensure};
use clap::{Parser, Subcommand};

use api::{Merge, NewComment, NewPull, NewRepo, Pull, PullView, Repo, RepoChange};
use client::Connect;
use config::Config;

#[derive(Parser)]
#[command(version, about)]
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
    Serve {
        #[arg(long, default_value = "anthub.toml")]
        config: PathBuf,
    },
    /// Move to another database: copy everything from the config file's into an empty one, with the server stopped
    MoveDatabase {
        #[arg(long, default_value = "anthub.toml")]
        config: PathBuf,
        /// sqlite:PATH or postgres://USER:PASSWORD@HOST/DATABASE
        to: String,
    },
    /// Take CI jobs and run a command at each one's commit
    Runner {
        /// Run by sh, in a checkout of the commit
        #[arg(long, default_value = "act push")]
        command: String,
        /// Take at most one job, then exit
        #[arg(long)]
        once: bool,
    },
    /// Clone a repo, with git signing in by itself from then on
    Clone { name: String, dir: Option<PathBuf> },
    /// Have git sign in by itself in this clone, whose remote origin is on the server
    Setup,
    /// git's credential helper
    #[command(hide = true)]
    Credential { action: String },
    /// Repos
    #[command(subcommand)]
    Repo(RepoCmd),
    /// Pull requests
    #[command(subcommand)]
    Pr(PrCmd),
}

#[derive(Subcommand)]
enum RepoCmd {
    /// Create an empty repo
    Create {
        name: String,
        /// Approvals a pull request needs
        #[arg(long, default_value_t = 1)]
        approvals: i64,
    },
    List,
    /// Change how many approvals a pull request needs
    Set {
        #[arg(long)]
        approvals: i64,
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
    /// Print the output of its CI run
    Log {
        number: i64,
    },
    /// Run its CI again
    Rerun {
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
    Merge {
        number: i64,
        /// As one commit
        #[arg(long)]
        squash: bool,
    },
    Close {
        number: i64,
    },
}

fn main() -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,sqlx=warn".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    let Cli { connect, json, command } = Cli::parse();
    match command {
        Cmd::Init { config, data, database } => init(&connect, &config, &data, database),
        Cmd::Serve { config } => runtime()?.block_on(server::serve(Config::load(&config)?)),
        Cmd::MoveDatabase { config, to } => {
            let from = Config::load(&config)?.database;
            ensure!(from != to, "{to} is the database in use");
            let copied =
                runtime()?.block_on(async { db::copy(&db::open(&from).await?, &db::open(&to).await?).await })?;
            println!("copied {copied} rows: now set database in {} and start the server", config.display());
            Ok(())
        }
        Cmd::Runner { command, once } => runner::run(&connect, &command, once),
        Cmd::Clone { name, dir } => client::clone(&connect, &name, dir),
        Cmd::Setup => client::set_up(&connect.client()?.url, Path::new(".")),
        Cmd::Credential { action } => client::credential(&connect, &action),
        Cmd::Repo(command) => repo(&connect, json, command),
        Cmd::Pr(command) => pr(&connect, json, command),
    }
}

fn runtime() -> Result<tokio::runtime::Runtime> {
    Ok(tokio::runtime::Builder::new_current_thread().enable_all().build()?)
}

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

fn repo(connect: &Connect, json: bool, command: RepoCmd) -> Result<()> {
    let client = connect.client()?;
    let line = |r: &Repo| println!("{}/{}.git  owner {}, {} approvals", client.url, r.name, r.owner, r.approvals);
    match command {
        RepoCmd::List => {
            let repos: Vec<Repo> = client.get("/api/repos")?;
            print(json, &repos, || repos.iter().for_each(line))
        }
        RepoCmd::Create { name, approvals } => {
            let repo: Repo = client.post("/api/repos", &NewRepo { name, approvals })?;
            print(json, &repo, || line(&repo))
        }
        RepoCmd::Set { approvals } => {
            let path = format!("/api/repos/{}", connect.repo()?);
            let repo: Repo = serde_json::from_str(&client.text("PATCH", &path, Some(&RepoChange { approvals }))?)?;
            print(json, &repo, || line(&repo))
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
        PrCmd::Log { number } => {
            print!("{}", client.text("GET", &format!("{pulls}/{number}/log"), None::<&()>)?);
            return Ok(());
        }
        PrCmd::Rerun { number } => {
            client.text("POST", &format!("{pulls}/{number}/rerun"), Some(&()))?;
            client.get(&format!("{pulls}/{number}"))?
        }
        PrCmd::Create { title, body, head, reviewer } => {
            let head = head.map_or_else(current_branch, Ok)?;
            client.post(&pulls, &NewPull { title, body, head, reviewers: reviewer })?
        }
        PrCmd::Show { number } => client.get(&format!("{pulls}/{number}"))?,
        PrCmd::Comment { number, body, path, line } => {
            let new = NewComment { body, path, line, ..NewComment::default() };
            client.post(&format!("{pulls}/{number}/comments"), &new)?
        }
        PrCmd::Approve { number, commit, body } => verdict(number, "approve", commit, body)?,
        PrCmd::Reject { number, commit, body } => verdict(number, "changes", commit, body)?,
        PrCmd::Merge { number, squash } => client.post(&format!("{pulls}/{number}/merge"), &Merge { squash })?,
        PrCmd::Close { number } => client.post(&format!("{pulls}/{number}/close"), &())?,
    };
    print(json, &view, || show(&view))
}

fn current_branch() -> Result<String> {
    let branch = std::process::Command::new("git").args(["branch", "--show-current"]).output()?;
    let branch = String::from_utf8(branch.stdout)?.trim().to_owned();
    ensure!(!branch.is_empty(), "on no branch: name one with --head");
    Ok(branch)
}

fn show(view: &PullView) {
    let p = &view.pull;
    println!(
        "#{} {}\n{} by {}, {} into {}, commit {}",
        p.number, p.title, p.state, p.author, p.head, p.base, p.head_sha
    );
    if !view.ci.is_empty() {
        println!("CI: {}", view.ci);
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
