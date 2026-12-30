//! CLI commands over the public HTTP contract and the scoped event stream.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ants_client::api::{Api, ApiError, Event, Events, HttpRequest};
use ants_proto::api::{ChangeOp, EntityKind, WritableMessage};
use ants_proto::{ChannelPost, NotesPost, TaskDraft, TaskOp, TaskRequest, UserId};
use anyhow::{Context, Result, bail};
use clap_complete::engine::ArgValueCompleter;
use nkeys::{KeyPair, XKey};
use serde::{Deserialize, Serialize};

use crate::http::HttpApi;

pub(crate) mod sealed;

// Keep full stored outcomes below the HTTP call body cap.
const ADMIN_ORDER_PAGE_LIMIT: usize = 50;

macro_rules! command_args {
    ($name:ident { $($(#[$attr:meta])* $field:ident : $kind:ident $ty:ty),* $(,)? }) => {
        #[derive(clap::Args, Debug, Default)]
        pub(crate) struct $name { $( $(#[$attr])* $field: $ty, )* }
        impl From<$name> for Args {
            fn from(command: $name) -> Self {
                let mut args = Args::default();
                let _ = &command;
                let _ = &mut args;
                $(command_args!(@put args, command.$field, $kind, $field);)*
                args
            }
        }
    };
    (@put $args:ident, $field:expr, pos, $name:ident) => { $args.values.push(format!("\0{}", $field)); };
    (@put $args:ident, $field:expr, default, $name:ident) => { $args.values.push(format!("\0{}", $field)); };
    (@put $args:ident, $field:expr, maybe, $name:ident) => { if let Some(value) = $field { $args.values.push(format!("\0{value}")); } };
    (@put $args:ident, $field:expr, many, $name:ident) => { $args.values.extend($field.into_iter().map(|value| format!("\0{value}"))); };
    (@put $args:ident, $field:expr, opt, thread_kind) => {
        if let Some(value) = $field { $args.values.extend(["--type".to_owned(), value.to_string()]); }
    };
    (@put $args:ident, $field:expr, opt, for_duration) => {
        if let Some(value) = $field { $args.values.extend(["--for".to_owned(), value.to_string()]); }
    };
    (@put $args:ident, $field:expr, opt, $name:ident) => {
        if let Some(value) = $field { $args.values.extend([format!("--{}", stringify!($name).replace('_', "-")), value.to_string()]); }
    };
    (@put $args:ident, $field:expr, path, $name:ident) => {
        if let Some(value) = $field { $args.values.extend([format!("--{}", stringify!($name).replace('_', "-")), value.to_string_lossy().into_owned()]); }
    };
    (@put $args:ident, $field:expr, pathpos, $name:ident) => {
        if let Some(value) = $field { $args.values.push(format!("\0{}", value.to_string_lossy())); }
    };
    (@put $args:ident, $field:expr, pathlist, $name:ident) => {
        for value in $field { $args.values.extend([format!("--{}", stringify!($name).replace('_', "-")), value.to_string_lossy().into_owned()]); }
    };
    (@put $args:ident, $field:expr, flag, use_it) => { if $field { $args.values.push("--use".to_owned()); } };
    (@put $args:ident, $field:expr, flag, $name:ident) => {
        if $field { $args.values.push(format!("--{}", stringify!($name).replace('_', "-"))); }
    };
    (@put $args:ident, $field:expr, list, $name:ident) => {
        for value in $field { $args.values.extend([format!("--{}", stringify!($name).replace('_', "-")), value.to_string()]); }
    };
}

fn notification_until(now: chrono::DateTime<chrono::Utc>, value: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    let hold = duration(value)?;
    anyhow::ensure!(
        (1..=ants_proto::NOTIFY_HOLD_MAX.num_seconds().unsigned_abs()).contains(&hold.as_secs()),
        "from 1s to 365d"
    );
    Ok(now + chrono::Duration::from_std(hold)?)
}

async fn tools_list(api: &HttpApi, base: &str, args: &[String]) -> Result<()> {
    let closed = closed_tools(api, base).await?;
    let page = filtered_page(api, base, "messages", args, async |item| {
        if item.get("tool").is_none() || item.get("options").is_none() || item.get("cancelled_at").is_some() {
            return Ok(false);
        }
        let id = item.get("id").and_then(serde_json::Value::as_str);
        if id.is_some_and(|id| closed.contains(id)) {
            return Ok(false);
        }
        let expires = item.get("expires_at").and_then(serde_json::Value::as_str);
        let pending = expires
            .and_then(|expires| chrono::DateTime::parse_from_rfc3339(expires).ok())
            .is_some_and(|expires| expires > chrono::Utc::now());
        Ok(pending)
    })
    .await?;
    output(page)
}

command_args!(Doctor { #[arg(long)] json: flag bool });
command_args!(Login { #[arg(add = ArgValueCompleter::new(crate::completions::login_operations))] operation: maybe Option<String>, target: maybe Option<String>, #[arg(long)] name: opt Option<String>, #[arg(long)] account: opt Option<String>, #[arg(long)] admin: flag bool, #[arg(long)] grant: opt Option<String>, #[arg(long)] label: opt Option<String>, #[arg(long)] challenge: opt Option<String>, #[arg(long)] fresh_creds: path Option<PathBuf>, #[arg(long)] store_key: flag bool, #[arg(long = "use")] use_it: flag bool, #[arg(long)] idempotency_key: opt Option<uuid::Uuid> });
command_args!(Chat { #[arg(long)] compact: flag bool, #[arg(long)] since: opt Option<String> });
command_args!(Ask { #[arg(add = ArgValueCompleter::new(crate::completions::mentions))] recipient: maybe Option<String>, #[arg(num_args = 0..)] text: many Vec<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::threads))] thread: opt Option<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::messages))] reply_to: opt Option<uuid::Uuid>, #[arg(long)] queue: flag bool, #[arg(long)] plaintext: flag bool, #[arg(long)] json: flag bool, #[arg(long)] wait: flag bool, #[arg(long)] follow: flag bool, #[arg(long)] timeout: opt Option<String>, #[arg(long)] attach: pathlist Vec<PathBuf>, #[arg(long)] file: path Option<PathBuf> });
command_args!(Reply { task: pos String, #[arg(num_args = 0..)] text: many Vec<String>, #[arg(long)] json: flag bool, #[arg(long)] wait: flag bool, #[arg(long)] follow: flag bool, #[arg(long)] timeout: opt Option<String> });
command_args!(Inbox { #[arg(long, add = ArgValueCompleter::new(crate::completions::threads))] thread: opt Option<String>, #[arg(long)] peek: flag bool, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Thread { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::thread_operations))] operation: default String, #[arg(add = ArgValueCompleter::new(crate::completions::thread_target))] id: maybe Option<String>, #[arg(num_args = 0..)] text: many Vec<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::ants))] ant: opt Option<String>, #[arg(long)] owner: opt Option<String>, #[arg(long)] grep: opt Option<String>, #[arg(long)] from: opt Option<String>, #[arg(long)] to: opt Option<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::channels))] channel: opt Option<String>, #[arg(long = "type")] thread_kind: opt Option<String>, #[arg(long)] since: opt Option<String>, #[arg(long)] until: opt Option<String>, #[arg(long)] escalated: flag bool, #[arg(long)] pinned: flag bool, #[arg(long)] archived: flag bool, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long, alias = "clear")] remove: flag bool, #[arg(long = "for")] for_duration: opt Option<String>, #[arg(long, help = "Ask again even when the stored TL;DR is current")] new: flag bool });
command_args!(Post { #[arg(add = ArgValueCompleter::new(crate::completions::channels))] channel: pos String, #[arg(num_args = 0..)] text: many Vec<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::threads))] thread: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long)] attach: pathlist Vec<PathBuf> });
command_args!(Notes { #[arg(add = ArgValueCompleter::new(crate::completions::threads))] thread: pos String, #[arg(num_args = 0..)] text: many Vec<String>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long)] attach: pathlist Vec<PathBuf> });
command_args!(React { #[arg(add = ArgValueCompleter::new(crate::completions::messages))] message: pos uuid::Uuid, #[arg(add = ArgValueCompleter::new(crate::completions::reactions))] reaction: pos String, #[arg(long)] remove: flag bool });
command_args!(Answer { #[arg(add = ArgValueCompleter::new(crate::completions::messages))] message: pos uuid::Uuid, #[arg(num_args = 0..)] picks: many Vec<String>, #[arg(long)] json: flag bool });
command_args!(Questions { #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Tools { #[arg(default_value = "list", value_parser = ["list", "show", "decide", "approve", "reject"])] operation: default String, id: maybe Option<String>, verdict: maybe Option<String>, #[arg(long)] always: flag bool, #[arg(long)] rule: flag bool, #[arg(long)] config: path Option<PathBuf>, #[arg(long)] note: opt Option<String>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Dead { #[arg(default_value = "list", value_parser = ["list", "replay", "drop"])] operation: default String, id: maybe Option<String>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Queue { #[arg(add = ArgValueCompleter::new(crate::completions::ants))] ant: pos String, #[arg(long)] json: flag bool });
command_args!(Cancel { #[arg(add = ArgValueCompleter::new(crate::completions::ants))] ant: pos String, #[arg(add = ArgValueCompleter::new(crate::completions::threads))] thread: pos String });
command_args!(Withdraw { #[arg(add = ArgValueCompleter::new(crate::completions::ants))] ant: pos String, #[arg(add = ArgValueCompleter::new(crate::completions::withdraw_targets))] target: pos String, #[arg(add = ArgValueCompleter::new(crate::completions::messages))] message: maybe Option<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::threads))] thread: opt Option<String> });
command_args!(Channel { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::channel_operations))] operation: default String, #[arg(add = ArgValueCompleter::new(crate::completions::channels))] name: maybe Option<String>, #[arg(num_args = 0..)] users: many Vec<String>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long, value_delimiter = ',')] member: list Vec<String>, #[arg(long)] messenger: opt Option<String>, #[arg(long)] default_messenger: flag bool, #[arg(long)] owner: opt Option<String>, #[arg(long)] no_owner: flag bool, #[arg(long)] description: opt Option<String>, #[arg(long)] no_description: flag bool });
command_args!(Colony { #[arg(value_parser = ["list", "use", "add", "remove", "set"])] operation: maybe Option<String>, #[arg(add = ArgValueCompleter::new(crate::completions::colonies))] name: maybe Option<String>, #[arg(long)] config: path Option<PathBuf>, #[arg(long = "use")] use_it: flag bool, #[arg(long, add = ArgValueCompleter::new(crate::completions::teams))] team: opt Option<String>, #[arg(long)] trails: opt Option<String>, #[arg(long)] navigator: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Attachment { #[arg(value_parser = ["get"])] operation: pos String, handle: pos String, #[arg(short = 'o', long)] output: path Option<PathBuf> });
command_args!(Team { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::team_operations))] operation: default String, #[arg(add = ArgValueCompleter::new(crate::completions::teams))] name: maybe Option<String>, #[arg(num_args = 0..)] members: many Vec<String>, #[arg(long)] json: flag bool, #[arg(long)] lead: opt Option<String>, #[arg(long)] no_lead: flag bool, #[arg(long, value_delimiter = ',')] member: list Vec<String>, #[arg(long)] owner: opt Option<String>, #[arg(long)] no_owner: flag bool, #[arg(long)] description: opt Option<String>, #[arg(long)] no_description: flag bool, #[arg(long)] apply: flag bool });
command_args!(Task { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::task_operations))] operation: default String, id: maybe Option<String>, #[arg(num_args = 0..)] words: many Vec<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::boards))] board: opt Option<String>, #[arg(long)] title: opt Option<String>, #[arg(long)] body: opt Option<String>, #[arg(long)] acceptance: opt Option<String>, #[arg(long)] kind: opt Option<String>, #[arg(long)] area: opt Option<String>, #[arg(long)] assignee: opt Option<String>, #[arg(long)] priority: opt Option<String>, #[arg(long)] parent: opt Option<String>, #[arg(long)] reason: opt Option<String>, #[arg(long)] failed: flag bool, #[arg(long)] recoverable: flag bool, #[arg(long)] all: flag bool, #[arg(long)] state: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long)] no_assignee: flag bool, #[arg(long)] no_trail: flag bool, #[arg(long)] trail: flag bool, #[arg(long)] verdict: opt Option<String>, #[arg(long)] note: opt Option<String>, #[arg(long)] until: opt Option<String>, #[arg(long)] pr: opt Option<String>, #[arg(long)] wait_revision: opt Option<String>, #[arg(long)] on: opt Option<String> });
command_args!(Board { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::board_operations))] operation: default String, #[arg(add = ArgValueCompleter::new(crate::completions::boards))] name: maybe Option<String>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long)] title: opt Option<String>, #[arg(long)] team: opt Option<String>, #[arg(long)] owner: opt Option<String>, #[arg(long)] description: opt Option<String>, #[arg(long)] no_description: flag bool, #[arg(long)] review: list Vec<String>, #[arg(long)] no_reviews: flag bool, #[arg(long)] channel: opt Option<String>, #[arg(long)] no_channel: flag bool });
command_args!(Milestone { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::milestone_operations))] operation: default String, id: maybe Option<String>, #[arg(num_args = 0..)] words: many Vec<String>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long)] board: opt Option<String>, #[arg(long)] release_version: opt Option<String>, #[arg(long)] owner: opt Option<String>, #[arg(long)] phase: opt Option<String>, #[arg(long)] all: flag bool, #[arg(long)] after: opt Option<String>, #[arg(long)] reason: opt Option<String>, #[arg(long)] blocker: flag bool, #[arg(long)] unset: flag bool, #[arg(long)] none: flag bool, #[arg(long)] spillover: opt Option<String>, #[arg(long, num_args = 0..=1, default_missing_value = "on")] backlog: opt Option<String>, #[arg(long)] repo: opt Option<String>, #[arg(long)] branch: opt Option<String>, #[arg(long)] tip: opt Option<String>, #[arg(long)] tip_as_of: opt Option<String>, #[arg(long)] as_of: opt Option<String>, #[arg(long)] preview: flag bool, #[arg(long)] preview_digest: opt Option<String>, #[arg(long)] request_exclusion: flag bool, #[arg(long)] action: opt Option<String>, #[arg(long)] task: list Vec<String>, #[arg(long)] pr: opt Option<String>, #[arg(long)] landing_commit: opt Option<String>, #[arg(long)] candidate: opt Option<String>, #[arg(long)] observed_at: opt Option<String>, #[arg(long)] observed_head: opt Option<String>, #[arg(long)] accept_risk: flag bool, #[arg(long)] note: opt Option<String>, #[arg(long)] removal_seq: opt Option<String>, #[arg(long)] to: opt Option<String>, #[arg(long)] approve: list Vec<String>, #[arg(long)] void_candidate: list Vec<String>, #[arg(long)] void_reason: opt Option<String>, #[arg(long)] follow_up: list Vec<String> });
command_args!(Trail { #[arg(default_value = "list", add = ArgValueCompleter::new(crate::completions::trail_operations))] operation: default String, target: maybe Option<String>, #[arg(num_args = 0..)] words: many Vec<String>, #[arg(long)] file: path Option<PathBuf>, #[arg(long)] limit: opt Option<String>, #[arg(long)] cursor: opt Option<String>, #[arg(long)] json: flag bool, #[arg(long)] name: opt Option<String>, #[arg(long)] ant: opt Option<String>, #[arg(long)] args: opt Option<String>, #[arg(long)] goal: opt Option<String>, #[arg(long)] yes: flag bool, #[arg(long)] follow: flag bool, #[arg(long)] steps: opt Option<String>, #[arg(long)] at_once: opt Option<String>, #[arg(long)] turns: opt Option<String>, #[arg(long)] wall: opt Option<String>, #[arg(long)] explore: opt Option<String>, #[arg(long)] autopilot: opt Option<String>, #[arg(long)] why: opt Option<String>, #[arg(long)] from: opt Option<String>, #[arg(long)] to: opt Option<String>, #[arg(long)] outcome: opt Option<String>, #[arg(long)] place: opt Option<String>, #[arg(long)] edge: opt Option<String>, #[arg(long)] retire: opt Option<String>, #[arg(long)] writer: opt Option<String>, #[arg(long)] tip: opt Option<String>, #[arg(long)] thread: opt Option<String>, #[arg(long)] task: opt Option<String>, #[arg(long)] key: opt Option<String>, #[arg(long)] all: flag bool });
command_args!(Assistant { #[arg(default_value = "show", add = ArgValueCompleter::new(crate::completions::assistant_operations))] operation: default String, target: maybe Option<String>, #[arg(num_args = 0..)] words: many Vec<String>, #[arg(long)] json: flag bool, #[arg(long)] deny: flag bool, #[arg(long)] remove: flag bool, #[arg(long)] clear: flag bool, #[arg(long)] key: opt Option<String> });
command_args!(Remind { #[arg(default_value = "list", value_parser = ["list", "set", "clear"])] operation: default String, #[arg(add = ArgValueCompleter::new(crate::completions::withdraw_targets))] target: maybe Option<String>, when: maybe Option<String>, #[arg(num_args = 0..)] note: many Vec<String>, #[arg(long)] file: path Option<PathBuf>, #[arg(long)] json: flag bool });
command_args!(Notify { #[arg(default_value = "status", value_parser = ["status", "show", "snooze", "resume"])] operation: default String, when: maybe Option<String>, #[arg(long)] json: flag bool });
command_args!(Spend { #[arg(add = ArgValueCompleter::new(crate::completions::ants))] ant: maybe Option<String>, #[arg(long, add = ArgValueCompleter::new(crate::completions::threads))] thread: opt Option<String>, #[arg(long)] days: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Digest { #[arg(long)] since: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Status {});
command_args!(Watch { #[arg(long)] scope: list Vec<String>, #[arg(long)] stream: opt Option<String>, #[arg(long)] json: flag bool });
command_args!(Ant { #[arg(default_value = "list", value_parser = ["list", "show", "memories", "set", "pause", "resume", "restart", "add", "retire", "clone", "move", "orders", "mcp", "stop-trail", "resume-trail", "avatar", "sense-id", "export", "import", "unseal", "moves"])] operation: default String, #[arg(add = ArgValueCompleter::new(crate::completions::ants))] name: maybe Option<String>, #[arg(num_args = 0..)] fields: many Vec<String>, #[arg(long)] json: flag bool, #[arg(long, alias = "on")] machine: opt Option<String>, #[arg(long)] to: opt Option<String>, #[arg(long)] new: opt Option<String>, #[arg(long)] now: flag bool, #[arg(long)] wait: opt Option<String>, #[arg(long)] no_wait: flag bool, #[arg(long)] harness: opt Option<String>, #[arg(long)] model: opt Option<String>, #[arg(long)] workdir: opt Option<String>, #[arg(long)] home: opt Option<String>, #[arg(long)] whoami: opt Option<String>, #[arg(long)] sign_in: opt Option<String>, #[arg(long)] callback: opt Option<String>, #[arg(long)] check: flag bool, #[arg(long)] ignore_missing: flag bool, #[arg(long, conflicts_with = "reset")] seed: opt Option<String>, #[arg(long)] reset: flag bool, #[arg(long, conflicts_with = "auto_color")] color: opt Option<String>, #[arg(long)] auto_color: flag bool, #[arg(long)] idempotency_key: opt Option<uuid::Uuid>, #[arg(long)] take: opt Option<String>, #[arg(long)] config: path Option<PathBuf>, #[arg(long)] file: path Option<PathBuf>, #[arg(long)] steps: opt Option<u32>, #[arg(long)] at_once: opt Option<u32>, #[arg(long)] turns: opt Option<u32>, #[arg(long)] wall: opt Option<String>, #[arg(long)] explore: opt Option<u32>, #[arg(long, num_args = 1, value_name = "on|off", value_parser = clap::builder::BoolishValueParser::new())] autopilot: opt Option<bool> });
command_args!(Machines {});
command_args!(Renew { file: pathpos Option<PathBuf>, #[arg(long)] store_key: flag bool });
command_args!(Keys { #[arg(default_value = "list", value_parser = ["list", "store", "unstore", "remove"])] operation: default String, #[arg(num_args = 0..)] files: many Vec<String> });

#[derive(clap::Args, Debug, Default)]
pub(crate) struct Args {
    /// Command arguments.
    #[arg(num_args = 0..)]
    values: Vec<String>,
    #[arg(long, value_name = "THREAD")]
    thread: Option<String>,
    #[arg(long, value_name = "MESSAGE")]
    reply_to: Option<String>,
    #[arg(long)]
    queue: bool,
    #[arg(long)]
    plaintext: bool,
    #[arg(long)]
    json: bool,
    #[arg(long)]
    remove: bool,
    #[arg(long, value_name = "FILE")]
    file: Option<String>,
    #[arg(long, value_name = "NAME")]
    name: Option<String>,
    #[arg(long, value_name = "ACCOUNT")]
    account: Option<String>,
    #[arg(long, value_name = "TEXT")]
    title: Option<String>,
    #[arg(long, value_name = "TEXT")]
    body: Option<String>,
    #[arg(long, value_name = "TEXT")]
    acceptance: Option<String>,
    #[arg(long, value_name = "NUMBER")]
    priority: Option<String>,
    #[arg(long, value_name = "KIND")]
    kind: Option<String>,
    #[arg(long, value_name = "BOARD")]
    board: Option<String>,
    #[arg(long, value_name = "TASK")]
    parent: Option<String>,
    #[arg(long, value_name = "WHO")]
    assignee: Option<String>,
    #[arg(long, value_name = "TEXT")]
    reason: Option<String>,
    #[arg(long, value_name = "STATE")]
    state: Option<String>,
    #[arg(long, value_name = "COUNT")]
    limit: Option<String>,
    #[arg(long, value_name = "CURSOR")]
    after: Option<String>,
    #[arg(long, value_name = "CURSOR")]
    cursor: Option<String>,
    #[arg(long, value_name = "SCOPE")]
    scope: Vec<String>,
    #[arg(long, value_name = "ID")]
    stream: Option<String>,
    #[arg(long, value_name = "AREA")]
    area: Option<String>,
    #[arg(long)]
    failed: bool,
    #[arg(long)]
    recoverable: bool,
    #[arg(long)]
    all: bool,
    #[arg(long, value_name = "GRANT")]
    grant: Option<String>,
    #[arg(long)]
    admin: bool,
    #[arg(long)]
    label: Option<String>,
    #[arg(long, value_name = "CHALLENGE")]
    challenge: Option<String>,
    #[arg(long, value_name = "FILE")]
    fresh_creds: Option<PathBuf>,
    #[arg(long)]
    store_key: bool,
    #[arg(long = "use")]
    use_it: bool,
    #[arg(long, value_name = "UUID")]
    idempotency_key: Option<String>,
    #[arg(long, value_name = "SEED")]
    seed: Option<String>,
    #[arg(long)]
    reset: bool,
    #[arg(long, value_name = "COLOR")]
    color: Option<String>,
    #[arg(long)]
    auto_color: bool,
    #[arg(long)]
    peek: bool,
    #[arg(long, value_name = "DURATION")]
    timeout: Option<String>,
    #[arg(long)]
    wait: bool,
    #[arg(long)]
    follow: bool,
    #[arg(long, value_name = "FILE")]
    attach: Vec<String>,
    #[arg(long, value_name = "PATH")]
    output: Option<PathBuf>,
}

impl Args {
    fn values(mut self) -> Vec<String> {
        let mut values = std::mem::take(&mut self.values);
        for (name, value) in [
            ("--thread", self.thread),
            ("--reply-to", self.reply_to),
            ("--file", self.file),
            ("--name", self.name),
            ("--account", self.account),
            ("--title", self.title),
            ("--body", self.body),
            ("--acceptance", self.acceptance),
            ("--priority", self.priority),
            ("--kind", self.kind),
            ("--board", self.board),
            ("--parent", self.parent),
            ("--assignee", self.assignee),
            ("--reason", self.reason),
            ("--state", self.state),
            ("--limit", self.limit),
            ("--after", self.after),
            ("--cursor", self.cursor),
            ("--stream", self.stream),
            ("--area", self.area),
            ("--grant", self.grant),
            ("--label", self.label),
            ("--challenge", self.challenge),
            ("--idempotency-key", self.idempotency_key),
            ("--timeout", self.timeout),
            ("--seed", self.seed),
            ("--color", self.color),
        ] {
            if let Some(value) = value {
                values.extend([name.to_owned(), value]);
            }
        }
        for (name, enabled) in [
            ("--queue", self.queue),
            ("--plaintext", self.plaintext),
            ("--json", self.json),
            ("--remove", self.remove),
            ("--failed", self.failed),
            ("--recoverable", self.recoverable),
            ("--all", self.all),
            ("--admin", self.admin),
            ("--store-key", self.store_key),
            ("--use", self.use_it),
            ("--peek", self.peek),
            ("--wait", self.wait),
            ("--follow", self.follow),
            ("--reset", self.reset),
            ("--auto-color", self.auto_color),
        ] {
            if enabled {
                values.push(name.to_owned());
            }
        }
        if let Some(path) = self.fresh_creds {
            values.extend(["--fresh-creds".into(), path.to_string_lossy().into_owned()]);
        }
        if let Some(path) = self.output {
            values.extend(["--output".into(), path.to_string_lossy().into_owned()]);
        }
        for scope in self.scope {
            values.extend(["--scope".into(), scope]);
        }
        for file in self.attach {
            values.extend(["--attach".into(), file]);
        }
        values
    }
}

#[derive(Clone)]
pub(crate) struct Device {
    pub(crate) human: UserId,
    pub(crate) account: String,
    pub(crate) jwt: String,
    pub(crate) key: KeyPair,
    pub(crate) path: PathBuf,
}

impl Device {
    fn encryption(&self) -> Result<(ants_proto::DeviceId, XKey)> {
        let (device, public) = verified_device(&self.account, &self.human, &self.jwt)?.context(
            "the credentials bind no encryption key: `ants renew` binds one; `--plaintext` sends it in the clear",
        )?;
        let text = std::fs::read_to_string(&self.path)?;
        let seed = if let Some(public) = block(&text, "ANTS STORED XKEY") {
            store_read(&public)?.with_context(|| format!("no encryption key {public} in the OS credential store"))?
        } else {
            block(&text, "ANTS XKEY SEED").with_context(|| {
                format!(
                    "no encryption key in {}; `ants renew` binds one; `--plaintext` sends it in the clear",
                    self.path.display()
                )
            })?
        };
        let key = XKey::from_seed(&seed)?;
        anyhow::ensure!(key.public_key() == public.as_str(), "encryption key does not match the credentials");
        Ok((device, key))
    }
}

fn verified_device(
    account: &str,
    human: &UserId,
    jwt: &str,
) -> Result<Option<(ants_proto::DeviceId, ants_proto::DeviceKey)>> {
    let (_, body) = ants_proto::verified_jwt(jwt)?;
    let user = ants_proto::verify_user_jwt(jwt, [account], u64::try_from(chrono::Utc::now().timestamp())?)?;
    anyhow::ensure!(user.id == *human, "JWT names {}, not {human}", user.id);
    let publish = body["nats"]["pub"]["allow"].as_array().into_iter().flatten().filter_map(serde_json::Value::as_str);
    anyhow::ensure!(ants_proto::writes_human_entries(publish), "not a human's credentials");
    let device = ants_proto::DeviceId::from_tags(user.tags.iter().map(String::as_str))
        .context("a human's credentials without a device id")?;
    Ok(ants_proto::DeviceKey::from_tags(user.tags.iter().map(String::as_str)).map(|key| (device, key)))
}

fn block(text: &str, name: &str) -> Option<String> {
    let marker = format!("BEGIN {name}");
    let mut lines = text.lines().map(str::trim);
    lines.find(|line| line.starts_with("---") && line.contains(&marker))?;
    lines.find(|line| !line.is_empty()).filter(|line| !line.starts_with("---")).map(str::to_owned)
}

#[test]
fn stored_credential_text_names_both_public_keys_without_their_seeds() {
    let key = KeyPair::new_user();
    let xkey = XKey::new();
    let text = credential_text("jwt", &key, Some(&xkey), true, true).unwrap();
    assert_eq!(block(&text, "ANTS STORED NKEY").as_deref(), Some(key.public_key().as_str()));
    assert_eq!(block(&text, "ANTS STORED XKEY").as_deref(), Some(xkey.public_key().as_str()));
    assert!(!text.contains(&key.seed().unwrap()) && !text.contains(&xkey.seed().unwrap()));
    assert!(text.contains("Ants reads it; Anthub can read it\nonly after an explicit OS-store grant"));
    assert!(text.contains("only ants reads it"));
    let mixed = credential_text("jwt", &key, Some(&xkey), true, false).unwrap();
    assert_eq!(block(&mixed, "ANTS STORED NKEY").as_deref(), Some(key.public_key().as_str()));
    assert_eq!(block(&mixed, "ANTS XKEY SEED"), Some(xkey.seed().unwrap()));
}

#[test]
fn key_removal_is_local_and_natural_reminders_reject_invalid_times() {
    let directory = std::env::temp_dir().join(format!("ants-cli-keys-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&directory).unwrap();
    let credentials = directory.join("invalid.creds");
    std::fs::write(&credentials, [0xff]).unwrap();
    assert!(keys_local("remove", &credentials).is_ok());
    assert!(!credentials.exists());
    std::fs::remove_dir(directory).unwrap();
    let now = chrono::DateTime::parse_from_rfc3339("2026-12-23T23:00:00Z").unwrap().with_timezone(&chrono::Utc);
    assert_eq!(reminder_due(now, "2h").unwrap(), now + chrono::Duration::hours(2));
    assert_eq!(
        reminder_due(now, "tomorrow").unwrap().with_timezone(&chrono::Local).date_naive().to_string(),
        "2026-12-24"
    );
    assert_eq!(reminder_due(now, "2026-12-25T10:00:00+01:00").unwrap().to_rfc3339(), "2026-12-25T09:00:00+00:00");
    assert!(reminder_due(now, "09:15").unwrap() > now);
    assert!(reminder_due(now, "2026-12-26T09:15").unwrap() > now);
    assert!(reminder_due(now, "not-a-time").is_err());
}

#[test]
fn key_store_unstore_and_remove_keep_both_seeds_consistent() {
    use std::cell::RefCell;
    let directory = std::env::temp_dir().join(format!("ants-cli-keys-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&directory).unwrap();
    let file = directory.join("alice.creds");
    let key = KeyPair::new_user();
    let xkey = XKey::new();
    let account = KeyPair::new_account();
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let payload = format!(
        r#"{{"iss":"{}","sub":"{}","name":"alice","iat":0,"nats":{{"type":"user","version":2}}}}"#,
        account.public_key(),
        key.public_key()
    );
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.as_bytes()));
    let jwt = format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()));
    std::fs::write(&file, credential_text(&jwt, &key, Some(&xkey), false, false).unwrap()).unwrap();
    let seeds = RefCell::new(BTreeMap::new());
    let read = |key: &str| Ok(seeds.borrow().get(key).cloned());
    let write = |key: &str, seed: &str| {
        if let Some(previous) = seeds.borrow().get(key) {
            anyhow::ensure!(previous == seed, "another seed");
        } else {
            seeds.borrow_mut().insert(key.to_owned(), seed.to_owned());
        }
        Ok(())
    };
    let delete = |key: &str| {
        seeds.borrow_mut().remove(key);
        Ok(())
    };
    keys_with_store("store", &file, read, write, delete).unwrap();
    assert_eq!(seeds.borrow().len(), 2);
    assert!(block(&std::fs::read_to_string(&file).unwrap(), "USER NKEY SEED").is_none());
    keys_with_store("store", &file, read, write, delete).unwrap();
    keys_with_store("unstore", &file, read, write, delete).unwrap();
    assert!(seeds.borrow().is_empty());
    assert!(block(&std::fs::read_to_string(&file).unwrap(), "USER NKEY SEED").is_some());
    keys_with_store("store", &file, read, write, delete).unwrap();
    assert_eq!(seeds.borrow().len(), 2);
    keys_with_store("remove", &file, read, write, delete).unwrap();
    assert!(!file.exists());
    assert!(seeds.borrow().is_empty());
    std::fs::remove_dir(directory).unwrap();
}

#[test]
fn login_profile_keeps_comments_and_existing_values() {
    let original = "# keep\n[cli]\ncreds = 'old' # credential\nserver = 'http://old'\n[colonies.dev]\nserver = 'http://dev' # colony\n";
    let text = profile_text(original, Some("dev"), Path::new("new"), "http://new", true).unwrap();
    assert!(text.contains("# keep") && text.contains("# credential") && text.contains("# colony"));
    assert!(text.contains("creds = 'new'") && text.contains("server = 'http://new'"));
    assert!(!text.contains("server = 'http://dev'") && text.contains("colony = \"dev\""));
    assert!(
        profile_text(&text, Some("dev"), Path::new("other"), "http://later", false).unwrap().contains("creds = 'new'")
    );
}

fn config_path() -> Option<PathBuf> {
    std::env::var_os("ANTS_CONFIG").filter(|path| !path.is_empty()).map(PathBuf::from).or_else(|| {
        std::env::var_os("HOME")
            .or_else(|| std::env::var_os("USERPROFILE"))
            .map(PathBuf::from)
            .map(|p| p.join(".ants/config.toml"))
    })
}

fn config() -> Result<toml::Table> {
    let Some(path) = config_path().filter(|path| path.exists()) else { return Ok(toml::Table::new()) };
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("configuration: fail reading {}", path.display()))?;
    toml::from_str(&text).with_context(|| format!("configuration: fail parsing {}", path.display()))
}

pub(crate) fn configured(colony: Option<&str>, key: &str, registering: bool) -> Result<Option<String>> {
    configured_in(&config()?, colony, key, registering)
}

fn configured_in(config: &toml::Table, colony: Option<&str>, key: &str, registering: bool) -> Result<Option<String>> {
    let value = if let Some(colony) = colony {
        let colonies =
            config.get("colonies").map(|value| value.as_table().context("colonies must be a table")).transpose()?;
        let profile = colonies.and_then(|colonies| colonies.get(colony));
        let Some(profile) = profile else {
            if registering {
                return Ok(None);
            }
            let names = colonies.map_or_else(String::new, |colonies| {
                colonies.keys().map(String::as_str).collect::<Vec<_>>().join(", ")
            });
            bail!(
                "colony {colony:?} is not defined in the config file; it defines {}",
                if names.is_empty() { "none" } else { &names }
            );
        };
        let profile = profile.as_table().with_context(|| format!("colony {colony} must be a table"))?;
        if key == "creds" && !profile.contains_key(key) && !registering {
            bail!("colony {colony} needs credentials: give --creds or set [colonies.{colony}] creds");
        }
        profile.get(key)
    } else {
        config.get("cli").and_then(|cli| cli.get(key))
    };
    Ok(value.and_then(toml::Value::as_str).map(str::to_owned))
}

#[test]
fn selected_colonies_never_fall_back_to_cli_values() {
    let config = toml::from_str::<toml::Table>(
        "[cli]\nserver = 'http://global'\ncreds = 'global.creds'\n[colonies.work]\nnats = 'nats://work'\ncreds = 'work.creds'\n[colonies.partial]\nnats = 'nats://partial'",
    ).unwrap();
    assert_eq!(configured_in(&config, None, "server", false).unwrap().as_deref(), Some("http://global"));
    assert_eq!(configured_in(&config, Some("work"), "creds", false).unwrap().as_deref(), Some("work.creds"));
    assert_eq!(configured_in(&config, Some("work"), "server", false).unwrap(), None);
    assert!(
        configured_in(&config, Some("partial"), "creds", false).unwrap_err().to_string().contains("needs credentials")
    );
    assert!(
        configured_in(&config, Some("missing"), "server", false).unwrap_err().to_string().contains("partial, work")
    );
    assert_eq!(configured_in(&config, Some("missing"), "server", true).unwrap(), None);
}

fn select_profile(colony: Option<&str>, path: &Path, server: &str, use_it: bool) -> Result<()> {
    let Some(file) = config_path() else { return Ok(()) };
    let text = if file.exists() {
        std::fs::read_to_string(&file).with_context(|| format!("configuration: fail reading {}", file.display()))?
    } else {
        String::new()
    };
    atomic_write(&file, &profile_text(&text, colony, path, server, use_it)?, false)
}

fn profile_text(text: &str, colony: Option<&str>, path: &Path, server: &str, use_it: bool) -> Result<String> {
    let mut config: toml_edit::DocumentMut = text.parse()?;
    if let Some(colony) = colony {
        let colonies = profile_table(config.as_table_mut(), "colonies")?;
        let profile = profile_table(colonies, colony)?;
        set_profile(profile, "creds", &path.to_string_lossy(), true)?;
        set_profile(profile, "server", server, true)?;
    }
    let cli = profile_table(config.as_table_mut(), "cli")?;
    if use_it {
        if let Some(colony) = colony {
            set_profile(cli, "colony", colony, true)?;
        }
        set_profile(cli, "creds", &path.to_string_lossy(), true)?;
        set_profile(cli, "server", server, use_it)?;
    } else {
        let creds = cli.get("creds").and_then(toml_edit::Item::as_str).map(str::to_owned);
        let old_server = cli.get("server").and_then(toml_edit::Item::as_str).map(str::to_owned);
        if (creds.is_none() && old_server.is_none()) || (creds.is_none() && old_server.as_deref() == Some(server)) {
            set_profile(cli, "creds", &path.to_string_lossy(), false)?;
        }
        if (creds.is_none() && old_server.is_none())
            || (old_server.is_none() && creds.as_deref() == Some(path.to_string_lossy().as_ref()))
        {
            set_profile(cli, "server", server, false)?;
        }
    }
    Ok(config.to_string())
}

fn profile_table<'a>(table: &'a mut dyn toml_edit::TableLike, key: &str) -> Result<&'a mut dyn toml_edit::TableLike> {
    if !table.contains_key(key) {
        table.insert(key, toml_edit::Item::Table(toml_edit::Table::new()));
    }
    table.get_mut(key).and_then(toml_edit::Item::as_table_like_mut).with_context(|| format!("{key} must be a table"))
}

fn set_profile(table: &mut dyn toml_edit::TableLike, key: &str, value: &str, replace: bool) -> Result<()> {
    if let Some(old) = table.get_mut(key) {
        if !replace {
            return Ok(());
        }
        let old = old.as_value_mut().with_context(|| format!("{key} must be a string"))?;
        let Some(current) = old.as_str() else {
            bail!("{key} must be a string");
        };
        if current == value {
            return Ok(());
        }
        let decor = old.decor().clone();
        let literal = matches!(old, toml_edit::Value::String(text) if text.display_repr().starts_with('\''))
            && !value.contains(['\'', '\r', '\n'])
            && !value.chars().any(char::is_control);
        *old = if literal { format!("'{value}'").parse()? } else { toml_edit::Value::from(value) };
        *old.decor_mut() = decor;
    } else {
        table.insert(key, toml_edit::value(value));
    }
    Ok(())
}

fn store_read(key: &str) -> Result<Option<String>> {
    #[cfg(target_os = "macos")]
    {
        use security_framework::passwords::{PasswordOptions, generic_password};
        match generic_password(PasswordOptions::new_generic_password("ants", key)) {
            Ok(seed) => Ok(Some(String::from_utf8(seed)?)),
            Err(error) if error.code() == -25300 => Ok(None),
            Err(error) => bail!("reading the macOS keychain: {error}; unlock it in Keychain Access"),
        }
    }
    #[cfg(target_os = "linux")]
    {
        let output = std::process::Command::new("secret-tool")
            .args(["lookup", "service", "ants", "account", key])
            .output()
            .context("opening the Linux Secret Service (install secret-tool)")?;
        if !output.status.success() {
            if output.stderr.is_empty() {
                let search = std::process::Command::new("secret-tool")
                    .args(["search", "service", "ants", "account", key])
                    .output()?;
                if search.status.success() && search.stdout.is_empty() {
                    return Ok(None);
                }
            }
            bail!("reading the Linux Secret Service: {}", String::from_utf8_lossy(&output.stderr).trim());
        }
        Ok(Some(String::from_utf8(output.stdout)?.trim().to_owned()).filter(|s| !s.is_empty()))
    }
    #[cfg(target_os = "windows")]
    {
        let output = std::process::Command::new("powershell").args(["-NoProfile", "-NonInteractive", "-Command", r#"Add-Type -TypeDefinition 'using System;using System.Runtime.InteropServices;public class AntsCred { [DllImport("advapi32.dll",SetLastError=true,CharSet=CharSet.Unicode)] public static extern bool CredRead(string target,int type,int flags,out IntPtr cred); [DllImport("advapi32.dll")] public static extern void CredFree(IntPtr cred); [StructLayout(LayoutKind.Sequential,CharSet=CharSet.Unicode)] public struct C { public int Flags,Type; public string TargetName,Comment; public System.Runtime.InteropServices.ComTypes.FILETIME LastWritten; public int CredentialBlobSize; public IntPtr CredentialBlob; public int Persist,AttributeCount; public IntPtr Attributes; public string TargetAlias,UserName; } }'; $p=[IntPtr]::Zero; if([AntsCred]::CredRead('ants:'+ $env:ANTS_CREDENTIAL_KEY,1,0,[ref]$p)){ $c=[Runtime.InteropServices.Marshal]::PtrToStructure($p,[AntsCred+C]); $s=[Runtime.InteropServices.Marshal]::PtrToStringAnsi($c.CredentialBlob,$c.CredentialBlobSize); [AntsCred]::CredFree($p); $s } elseif([Runtime.InteropServices.Marshal]::GetLastWin32Error() -ne 1168){exit 1}"#]).env("ANTS_CREDENTIAL_KEY", key).output().context("opening Windows Credential Manager")?;
        if !output.status.success() {
            bail!("reading Windows Credential Manager");
        }
        Ok(Some(String::from_utf8(output.stdout)?.trim().to_owned()).filter(|s| !s.is_empty()))
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        let _ = key;
        bail!("no OS credential store on this platform")
    }
}

fn store_write(key: &str, seed: &str) -> Result<()> {
    if let Some(stored) = store_read(key)? {
        anyhow::ensure!(stored == seed, "the OS credential store holds another seed for {key}");
        return Ok(());
    }
    #[cfg(target_os = "macos")]
    {
        security_framework::passwords::set_generic_password("ants", key, seed.as_bytes())
            .context("writing the macOS keychain; unlock it in Keychain Access")?;
    }
    #[cfg(target_os = "linux")]
    {
        use std::io::Write as _;
        let mut child = std::process::Command::new("secret-tool")
            .args(["store", "--label", &format!("ants seed {key}"), "service", "ants", "account", key])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .context("writing the Linux Secret Service")?;
        child.stdin.take().context("opening secret-tool stdin")?.write_all(seed.as_bytes())?;
        let output = child.wait_with_output()?;
        if !output.status.success() {
            bail!("writing the Linux Secret Service: {}", String::from_utf8_lossy(&output.stderr).trim());
        }
    }
    #[cfg(target_os = "windows")]
    {
        let output = std::process::Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", r#"Add-Type -TypeDefinition 'using System;using System.Runtime.InteropServices;public class AntsCred { [DllImport("advapi32.dll",SetLastError=true,CharSet=CharSet.Unicode)] public static extern bool CredWrite(ref C credential,int flags); [StructLayout(LayoutKind.Sequential,CharSet=CharSet.Unicode)] public struct C { public int Flags,Type; public string TargetName,Comment; public System.Runtime.InteropServices.ComTypes.FILETIME LastWritten; public int CredentialBlobSize; public IntPtr CredentialBlob; public int Persist,AttributeCount; public IntPtr Attributes; public string TargetAlias,UserName; } }'; $b=[Text.Encoding]::UTF8.GetBytes($env:ANTS_CREDENTIAL_VALUE); $p=[Runtime.InteropServices.Marshal]::AllocHGlobal($b.Length); [Runtime.InteropServices.Marshal]::Copy($b,0,$p,$b.Length); $c=New-Object AntsCred+C; $c.Type=1; $c.TargetName='ants:'+$env:ANTS_CREDENTIAL_KEY; $c.UserName=$env:ANTS_CREDENTIAL_KEY; $c.Persist=2; $c.CredentialBlobSize=$b.Length; $c.CredentialBlob=$p; $ok=[AntsCred]::CredWrite([ref]$c,0); [Runtime.InteropServices.Marshal]::FreeHGlobal($p); if(!$ok){exit 1}"#])
            .env("ANTS_CREDENTIAL_KEY", key)
            .env("ANTS_CREDENTIAL_VALUE", seed)
            .output()
            .context("writing Windows Credential Manager")?;
        if !output.status.success() {
            bail!("writing Windows Credential Manager");
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        let _ = seed;
        bail!("no OS credential store on this platform")
    }
    if store_read(key)?.as_deref() != Some(seed) {
        bail!("the OS credential store did not read back {key}");
    }
    Ok(())
}

fn store_delete(key: &str) -> Result<()> {
    #[cfg(target_os = "macos")]
    {
        use security_framework::passwords::delete_generic_password;
        match delete_generic_password("ants", key) {
            Ok(()) => Ok(()),
            Err(error) if error.code() == -25300 => Ok(()),
            Err(error) => bail!("deleting from the macOS keychain: {error}; unlock it in Keychain Access"),
        }
    }
    #[cfg(target_os = "linux")]
    {
        let output = std::process::Command::new("secret-tool")
            .args(["clear", "service", "ants", "account", key])
            .output()
            .context("opening the Linux Secret Service (install secret-tool)")?;
        anyhow::ensure!(
            output.status.success(),
            "deleting from the Linux Secret Service: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    #[cfg(target_os = "windows")]
    {
        let output = std::process::Command::new("powershell").args(["-NoProfile", "-NonInteractive", "-Command", r#"Add-Type -TypeDefinition 'using System;using System.Runtime.InteropServices;public class AntsCred { [DllImport("advapi32.dll",SetLastError=true,CharSet=CharSet.Unicode)] public static extern bool CredDelete(string target,int type,int flags); }'; if(![AntsCred]::CredDelete('ants:'+$env:ANTS_CREDENTIAL_KEY,1,0)){if([Runtime.InteropServices.Marshal]::GetLastWin32Error() -ne 1168){exit 1}}"#]).env("ANTS_CREDENTIAL_KEY", key).output().context("opening Windows Credential Manager")?;
        anyhow::ensure!(output.status.success(), "deleting from Windows Credential Manager");
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        let _ = key;
        bail!("no OS credential store on this platform");
    }
    #[cfg(any(target_os = "linux", target_os = "windows"))]
    Ok(())
}

fn keys_local(op: &str, path: &Path) -> Result<()> {
    keys_with_store(op, path, store_read, store_write, store_delete)
}

fn keys_with_store(
    op: &str,
    path: &Path,
    read: impl Fn(&str) -> Result<Option<String>>,
    write: impl Fn(&str, &str) -> Result<()>,
    delete: impl Fn(&str) -> Result<()>,
) -> Result<()> {
    anyhow::ensure!(matches!(op, "store" | "unstore" | "remove"), "unsupported keys operation {op}");
    if op == "remove" {
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
                std::fs::remove_file(path).with_context(|| format!("removing {}", path.display()))?;
                eprintln!("warning: {} was unreadable; its stored seeds may remain", path.display());
                return Ok(());
            }
            Err(error) => return Err(error).with_context(|| format!("reading {}", path.display())),
        };
        if block(&text, "NATS USER JWT").is_none() {
            eprintln!("warning: {} could not be parsed; its stored seeds may remain", path.display());
        }
        for name in ["ANTS STORED NKEY", "ANTS STORED XKEY"] {
            if let Some(key) = block(&text, name) {
                delete(&key).with_context(|| format!("deleting the seed of {key}; {} stays", path.display()))?;
            }
        }
        std::fs::remove_file(path).with_context(|| format!("removing {}", path.display()))?;
        println!("removed {}", path.display());
        return Ok(());
    }
    let text = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let jwt = block(&text, "NATS USER JWT").context("no user JWT in credentials")?;
    let (claims, _) = ants_proto::verified_jwt(&jwt)?;
    let nkey = if let Some(stored) = block(&text, "ANTS STORED NKEY") {
        anyhow::ensure!(stored == claims.sub, "stored NKey does not match the credentials");
        (stored, None)
    } else {
        let seed = block(&text, "USER NKEY SEED").context("no NKey seed in credentials")?;
        let key = KeyPair::from_seed(&seed)?;
        anyhow::ensure!(key.public_key() == claims.sub, "NKey does not match the credentials");
        (key.public_key(), Some(seed))
    };
    let xkey_record = if let Some(stored) = block(&text, "ANTS STORED XKEY") {
        (stored, None)
    } else if let Some(seed) = block(&text, "ANTS XKEY SEED") {
        (nkeys::XKey::from_seed(&seed)?.public_key(), Some(seed))
    } else {
        if op == "store" && nkey.1.is_none() {
            let key = read(&nkey.0)?.with_context(|| format!("OS credential store has no {}", nkey.0))?;
            KeyPair::from_seed(&key)?;
            println!("already stored {}", path.display());
            return Ok(());
        }
        if op == "unstore" && nkey.1.is_some() {
            println!("already in the file {}", path.display());
            return Ok(());
        }
        ("".to_owned(), None)
    };
    let mut resolved = Vec::new();
    for (public, seed) in [&nkey, &xkey_record].into_iter().filter(|(public, _)| !public.is_empty()) {
        let found = if let Some(seed) = seed {
            seed.clone()
        } else {
            read(public)?.with_context(|| format!("OS credential store has no {public}"))?
        };
        resolved.push(found);
    }
    let key = KeyPair::from_seed(&resolved[0])?;
    let xkey = resolved.get(1).map(|seed| nkeys::XKey::from_seed(seed)).transpose()?;
    anyhow::ensure!(key.public_key() == nkey.0, "credential key does not match the stored public key");
    if let Some(xkey) = &xkey {
        anyhow::ensure!(xkey.public_key() == xkey_record.0, "encryption key does not match the stored public key");
    }
    if op == "store" {
        if let Some(seed) = &nkey.1 {
            write(&key.public_key(), seed)?;
        }
        if let Some(seed) = &xkey_record.1 {
            write(&xkey_record.0, seed)?;
        }
    }
    let text = credential_text(&jwt, &key, xkey.as_ref(), op == "store", op == "store")?;
    atomic_write(path, &text, true)?;
    if op == "unstore" {
        for (public, seed) in [&nkey, &xkey_record] {
            if seed.is_none()
                && !public.is_empty()
                && let Err(error) = delete(public)
            {
                eprintln!("warning: the seed of {public} stays in the OS credential store: {error:#}");
            }
        }
    }
    println!("{} {}", op, path.display());
    Ok(())
}

pub(crate) fn device(path: Option<&Path>, colony: Option<&str>) -> Result<Device> {
    device_in(path, colony, false)
}

fn device_in(path: Option<&Path>, colony: Option<&str>, completing: bool) -> Result<Device> {
    let path = match path {
        Some(path) => explicit_path(path)?,
        None => {
            if let Some(path) = configured_path(colony, "creds", false)? {
                return device_in(Some(&path), colony, completing);
            }
            let home =
                std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")).context("no home directory")?;
            let base = PathBuf::from(home).join(".config/ants");
            if let Some(colony) = colony {
                let dir = base.join("colonies").join(colony);
                let mut files = std::fs::read_dir(&dir)
                    .with_context(|| format!("no credentials for colony {colony}: run ants login"))?
                    .filter_map(Result::ok)
                    .map(|e| e.path())
                    .filter(|p| p.extension().is_some_and(|e| e == "creds"));
                let file = files.next().context("no credentials: run ants login")?;
                if files.next().is_some() {
                    bail!("several credentials for colony {colony}: give --creds");
                }
                file
            } else {
                let mut files = std::fs::read_dir(base.join("auth"))
                    .context("no credentials: run ants login")?
                    .filter_map(Result::ok)
                    .map(|e| e.path())
                    .filter(|p| p.extension().is_some_and(|e| e == "creds"));
                let file = files.next().context("no credentials: run ants login")?;
                if files.next().is_some() {
                    bail!("several credentials: give --creds or --colony");
                }
                file
            }
        }
    };
    let text = std::fs::read_to_string(&path).with_context(|| format!("reading credentials {}", path.display()))?;
    let jwt = block(&text, "NATS USER JWT").context("no user JWT in credentials")?;
    let seed = if let Some(stored) = block(&text, "ANTS STORED NKEY") {
        anyhow::ensure!(!completing, "completion does not read OS-keystore seeds");
        store_read(&stored)?.with_context(|| {
            format!("{} names a seed missing from the OS credential store ({stored})", path.display())
        })?
    } else {
        block(&text, "USER NKEY SEED").context("no user NKey seed in credentials")?
    };
    let (claims, _) = ants_proto::verified_jwt(&jwt)?;
    let key = KeyPair::from_seed(&seed)?;
    let user =
        ants_proto::verify_user_jwt(&jwt, [claims.iss.as_str()], u64::try_from(chrono::Utc::now().timestamp())?)?;
    if user.public_key != key.public_key() {
        bail!("credentials do not match the device key");
    }
    Ok(Device { human: user.id, account: claims.iss, jwt, key, path })
}

pub(crate) fn completion_config() -> Result<toml::Table> {
    config()
}

pub(crate) fn completion_api(
    server: Option<&str>,
    creds: Option<&Path>,
    colony: Option<&str>,
) -> Result<(HttpApi, String)> {
    let colony_default = configured(None, "colony", false)?;
    let colony = colony.or(colony_default.as_deref());
    let server = server
        .map(str::to_owned)
        .or(configured(colony, "server", false)?)
        .unwrap_or_else(|| "http://127.0.0.1:8425".into());
    let device = device_in(creds, colony, true)?;
    Ok((HttpApi::new(&server)?.with_device(device.jwt, device.key), device.account))
}

pub(crate) fn configured_path(colony: Option<&str>, key: &str, registering: bool) -> Result<Option<PathBuf>> {
    configured(colony, key, registering)?.map(|path| resolve_path(Path::new(&path))).transpose()
}

fn resolve_path(path: &Path) -> Result<PathBuf> {
    let base = config_path().and_then(|path| path.parent().map(Path::to_owned)).unwrap_or_default();
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    resolve_at(path, &base, home.as_deref().map(Path::new))
}

fn explicit_path(path: &Path) -> Result<PathBuf> {
    if let Ok(rest) = path.strip_prefix("~") {
        let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")).context("no home directory")?;
        return Ok(PathBuf::from(home).join(rest));
    }
    Ok(path.to_owned())
}

fn resolve_at(path: &Path, base: &Path, home: Option<&Path>) -> Result<PathBuf> {
    if let Ok(rest) = path.strip_prefix("~") {
        return Ok(home.context("no home directory")?.join(rest));
    }
    if path.is_absolute() { Ok(path.to_owned()) } else { Ok(base.join(path)) }
}

pub(crate) fn value(args: &[String], name: &str) -> Option<String> {
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == name {
            return args.next().cloned();
        }
        if option_value(arg) {
            args.next();
        }
    }
    None
}

pub(crate) fn flag(args: &[String], name: &str) -> bool {
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == name {
            return true;
        }
        if option_value(arg) {
            args.next();
        }
    }
    false
}

pub(crate) fn words(args: &[String]) -> Vec<String> {
    let mut words = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if let Some(literal) = arg.strip_prefix('\0') {
            words.push(literal.to_owned());
        } else if arg.starts_with('-') {
            if option_value(arg)
                || (arg == "--wait"
                    && args.clone().next().is_some_and(|next| !next.starts_with('-') && !next.starts_with('\0')))
            {
                args.next();
            }
        } else {
            words.push(arg.clone());
        }
    }
    words
}

fn option_value(arg: &str) -> bool {
    [
        "--thread",
        "--reply-to",
        "--file",
        "--name",
        "--server",
        "--account",
        "--creds",
        "--colony",
        "--title",
        "--body",
        "--acceptance",
        "--priority",
        "--kind",
        "--board",
        "--parent",
        "--assignee",
        "--reason",
        "--state",
        "--limit",
        "--after",
        "--scope",
        "--stream",
        "--attach",
        "--timeout",
        "--area",
        "--cursor",
        "--grant",
        "--label",
        "--challenge",
        "--fresh-creds",
        "--idempotency-key",
        "--seed",
        "--color",
        "--output",
        "--ant",
        "--owner",
        "--grep",
        "--from",
        "--to",
        "--channel",
        "--type",
        "--since",
        "--until",
        "--config",
        "--team",
        "--trails",
        "--navigator",
        "--member",
        "--messenger",
        "--description",
        "--review",
        "--lead",
        "--days",
        "--for",
        "--note",
        "--machine",
        "--new",
        "--harness",
        "--model",
        "--workdir",
        "--home",
        "--whoami",
        "--sign-in",
        "--callback",
        "--seed",
        "--color",
        "--take",
        "--steps",
        "--at-once",
        "--turns",
        "--wall",
        "--explore",
        "--autopilot",
        "--verdict",
        "--until",
        "--pr",
        "--wait-revision",
        "--on",
        "--action",
        "--task",
        "--args",
        "--goal",
        "--why",
        "--outcome",
        "--place",
        "--edge",
        "--retire",
        "--writer",
        "--tip",
        "--key",
    ]
    .contains(&arg)
        || milestone_option_value(arg)
}

fn milestone_option_value(arg: &str) -> bool {
    matches!(
        arg,
        "--release-version"
            | "--phase"
            | "--tip-as-of"
            | "--as-of"
            | "--preview-digest"
            | "--landing-commit"
            | "--candidate"
            | "--observed-at"
            | "--observed-head"
            | "--removal-seq"
            | "--approve"
            | "--void-candidate"
            | "--void-reason"
            | "--follow-up"
            | "--spillover"
            | "--backlog"
    )
}

pub(crate) fn path(colony: &str, tail: &str) -> String {
    format!("/v1/colonies/{}/{}", ants_proto::api::encode_query(colony), tail)
}

pub(crate) fn request(
    method: &str,
    path: String,
    body: Option<impl Serialize>,
    id: Option<&str>,
) -> Result<HttpRequest> {
    let body = body.map(|value| serde_json::to_vec(&value)).transpose()?.unwrap_or_default();
    let mut request = HttpRequest::new(method, path, body);
    if let Some(id) = id {
        request = request.header("Idempotency-Key", id.to_owned());
    }
    Ok(request)
}

pub(crate) async fn call(api: &HttpApi, request: HttpRequest) -> Result<serde_json::Value> {
    let path = request.path.clone();
    ants_client::api::http_json(api, request).await?.with_context(|| format!("service route not found: {path}"))
}

pub(crate) fn output(value: impl Serialize) -> Result<()> {
    println!("{}", safe_json(value)?);
    Ok(())
}

fn safe_json(value: impl Serialize) -> Result<String> {
    use std::fmt::Write;
    let json = serde_json::to_string(&value)?;
    let mut safe = String::with_capacity(json.len());
    for c in json.chars() {
        if ants_proto::text::shown(c) {
            safe.push(c);
        } else {
            write!(safe, "\\u{:04x}", u32::from(c))?;
        }
    }
    Ok(safe)
}

fn id(value: &str) -> String {
    ants_proto::api::encode_query(value)
}

fn query(args: &[String]) -> String {
    let mut query = Vec::new();
    for (key, field) in [("after", "--after"), ("limit", "--limit"), ("cursor", "--cursor")] {
        if let Some(value) = value(args, field) {
            query.push(format!("{key}={}", id(&value)));
        }
    }
    if query.is_empty() { String::new() } else { format!("?{}", query.join("&")) }
}

fn filtered_query(args: &[String], names: &[&str], flags: &[&str]) -> String {
    let mut params = Vec::new();
    for name in names {
        if let Some(value) = value(args, &format!("--{name}")) {
            params.push(format!("{name}={}", id(&value)));
        }
    }
    for name in flags {
        if flag(args, &format!("--{name}")) {
            params.push(format!("{name}=true"));
        }
    }
    if params.is_empty() { String::new() } else { format!("?{}", params.join("&")) }
}

fn page_query(args: &[String], cursor: &str) -> String {
    let mut args = args.to_vec();
    if let Some(index) = args.iter().position(|value| value == "--cursor") {
        if let Some(value) = args.get_mut(index + 1) {
            *value = cursor.to_owned();
        } else {
            args.push(cursor.to_owned());
        }
    } else {
        args.extend(["--cursor".into(), cursor.to_owned()]);
    }
    query(&args)
}

async fn filtered_page(
    api: &HttpApi,
    base: &str,
    route: &str,
    args: &[String],
    mut keep: impl AsyncFnMut(&serde_json::Value) -> Result<bool>,
) -> Result<ants_proto::api::Page<serde_json::Value>> {
    let limit = value(args, "--limit").map(|v| v.parse::<usize>()).transpose()?.unwrap_or(100);
    anyhow::ensure!((1..=1000).contains(&limit), "limit must be 1..1000");
    let mut service_args = args.to_vec();
    if let Some(index) = service_args.iter().position(|arg| arg == "--limit")
        && let Some(raw) = service_args.get_mut(index + 1)
    {
        *raw = limit.min(100).to_string();
    }
    let mut page = ants_proto::api::Page { items: Vec::new(), next_cursor: None };
    let mut cursor = value(args, "--cursor");
    let mut seen = BTreeSet::new();
    loop {
        let query = cursor.as_deref().map_or_else(|| query(&service_args), |cursor| page_query(&service_args, cursor));
        let mut current: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", format!("{}{query}", path(base, route)), None::<()>, None)?).await?,
        )?;
        if route == "messages" {
            current.items.reverse();
        }
        let mut remaining = current.items.into_iter().peekable();
        while let Some(item) = remaining.next() {
            if keep(&item).await? {
                let item_cursor = item_cursor(route, &item);
                page.items.push(item);
                if page.items.len() == limit {
                    page.next_cursor = if remaining.peek().is_some() {
                        item_cursor.or(current.next_cursor)
                    } else {
                        current.next_cursor
                    };
                    return Ok(page);
                }
            }
        }
        let Some(next) = current.next_cursor.filter(|next| seen.insert(next.clone())) else {
            page.next_cursor = None;
            return Ok(page);
        };
        cursor = Some(next);
        page.next_cursor = cursor.clone();
    }
}

fn item_cursor(route: &str, item: &serde_json::Value) -> Option<String> {
    if route == "messages" {
        item.get("id").and_then(serde_json::Value::as_str).map(str::to_owned)
    } else {
        item.get("seq").and_then(serde_json::Value::as_u64).map(|seq| seq.to_string())
    }
}

fn reaction(
    human: UserId,
    message: ants_proto::Uuid,
    reaction: ants_proto::Reaction,
    remove: bool,
) -> ants_proto::ReactionsRequest {
    ants_proto::ReactionsRequest::change(human, message, ants_proto::ReactionChange::new(reaction, remove))
}

fn renewal(name: String, current: String, old: &KeyPair, new: &KeyPair) -> Result<ants_proto::RenewRequest> {
    let mut req = ants_proto::RenewRequest::new(name, new.public_key(), "cli");
    req.current = current;
    req.signature = data_encoding::BASE64URL_NOPAD.encode(&old.sign(&req.signed())?);
    Ok(req)
}

fn trail_request(ant: &UserId, human: &UserId, action: ants_proto::TrailAction) -> ants_proto::TrailRequest {
    ants_proto::TrailRequest::new(ant.clone(), human.clone(), action)
}

fn question_picks(words: &[String]) -> Vec<ants_proto::Pick> {
    words.iter().map(|word| ants_proto::Pick::parse(word)).collect()
}

pub(crate) fn client(api: &HttpApi, base: &str, human: &UserId) -> ants_client::client::Client {
    ants_client::client::Client::new(
        std::rc::Rc::new(api.clone()),
        ants_client::client::Session {
            human: human.clone(),
            domain: None,
            account: Some(base.to_owned()),
            name: "ants-cli".into(),
            capabilities: ants_client::device::Capabilities::all(),
            web: false,
        },
    )
}

fn credential_text(jwt: &str, key: &KeyPair, xkey: Option<&XKey>, stored: bool, stored_xkey: bool) -> Result<String> {
    let mut text = if stored {
        ants_native::creds::stored_text(jwt, &key.public_key())
    } else {
        ants_native::creds::text(jwt, &key.seed()?)
    };
    if let Some(xkey) = xkey {
        let seed = if stored_xkey {
            ants_native::creds::Seed::Stored(&xkey.public_key())
        } else {
            ants_native::creds::Seed::File(&xkey.seed()?)
        };
        text.push_str(&ants_native::creds::xkey_block(seed));
    }
    Ok(text)
}

fn save_credentials(path: &Path, text: &str, account: &str) -> Result<()> {
    check_account(path, account)?;
    atomic_write(path, text, true)
}

fn check_account(path: &Path, account: &str) -> Result<()> {
    if path.exists() {
        let previous = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let jwt = block(&previous, "NATS USER JWT").context("existing credentials have no user JWT")?;
        let (claims, _) = ants_proto::verified_jwt(&jwt)?;
        if claims.iss != account {
            bail!("{} is signed by another colony account; refusing to replace it", path.display());
        }
    }
    Ok(())
}

fn atomic_write(path: &Path, text: &str, credentials: bool) -> Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    let temp =
        parent.join(format!(".{}.{}", path.file_name().unwrap_or_default().to_string_lossy(), uuid::Uuid::now_v7()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        use std::os::unix::fs::PermissionsExt;
        let mode = if credentials {
            0o600
        } else {
            match path.metadata() {
                Ok(metadata) => metadata.permissions().mode() & 0o777,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0o600,
                Err(error) => return Err(error.into()),
            }
        };
        options.mode(mode);
    }
    #[cfg(not(unix))]
    let _ = credentials;
    let mut file = options.open(&temp)?;
    let result = (|| {
        file.write_all(text.as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&temp, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

async fn renew(api: &HttpApi, existing: &Device, args: &[String]) -> Result<()> {
    let file = words(args).first().map_or_else(|| existing.path.clone(), PathBuf::from);
    let current = device(Some(&file), None)?;
    if current.account != existing.account || current.human != existing.human {
        bail!("renewal names another device or colony");
    }
    let key = KeyPair::new_user();
    let xkey = XKey::new();
    let mut request_body = renewal(current.human.to_string(), current.jwt.clone(), &current.key, &key)?;
    let old = std::fs::read_to_string(&file)?;
    let stored = block(&old, "ANTS STORED NKEY").is_some() || flag(args, "--store-key");
    let stored_xkey = block(&old, "ANTS STORED XKEY").is_some() || flag(args, "--store-key");
    let old_xkey = if let Some(stored) = block(&old, "ANTS STORED XKEY") {
        let seed = store_read(&stored)?.with_context(|| format!("missing stored encryption key {stored}"))?;
        Some(XKey::from_seed(&seed)?)
    } else if let Some(seed) = block(&old, "ANTS XKEY SEED") {
        Some(XKey::from_seed(&seed)?)
    } else {
        None
    };
    if old_xkey.is_none() {
        request_body.xkey = Some(xkey.public_key().parse()?);
    }
    let key_id = uuid::Uuid::now_v7().to_string();
    let reply: ants_proto::RenewReply = serde_json::from_value(
        call(api, request("POST", path(&current.account, "renewals"), Some(request_body), Some(&key_id))?).await?,
    )?;
    if reply.name != current.human.as_str() || reply.public_key != key.public_key() {
        bail!("renewal answer names another device");
    }
    if let Some(reason) = reply.refused {
        bail!("renewal refused: {reason}");
    }
    let user = ants_proto::verify_user_jwt(
        &reply.jwt,
        [current.account.as_str()],
        u64::try_from(chrono::Utc::now().timestamp())?,
    )?;
    if user.id != current.human || user.public_key != key.public_key() {
        bail!("renewed credentials name another device");
    }
    let xkey = old_xkey.unwrap_or(xkey);
    if stored {
        store_write(&key.public_key(), &key.seed()?)?;
    }
    if stored_xkey && block(&old, "ANTS STORED XKEY").is_none() {
        store_write(&xkey.public_key(), &xkey.seed()?)?;
    }
    save_credentials(&file, &credential_text(&reply.jwt, &key, Some(&xkey), stored, stored_xkey)?, &current.account)?;
    println!("{} renewed: {}, key {}", file.display(), current.human, key.public_key());
    Ok(())
}

pub(crate) async fn run(
    command: &str,
    args: Args,
    server: Option<&str>,
    creds: Option<&Path>,
    colony: Option<&str>,
) -> Result<()> {
    if command == "chat" {
        crate::tui::needs_terminal()?;
    }
    let mut args = args.values();
    if matches!(command, "ant" | "team" | "channel") {
        let words = words(&args);
        if let Some(op) = words.first() {
            validate_operation_flags(command, op, &args)?;
        }
    }
    if command == "thread" {
        let words = words(&args);
        let op = words.first().map_or("list", String::as_str);
        anyhow::ensure!(op == "tldr" || !flag(&args, "--new"), "--new only applies to thread tldr");
        anyhow::ensure!(op != "tldr" || words.len() <= 2, "thread tldr takes only a thread");
    }
    if command == "colony" {
        if let Some(server) = server {
            args.extend(["--server".into(), server.to_owned()]);
        }
        if let Some(creds) = creds {
            args.extend(["--creds".into(), creds.to_string_lossy().into_owned()]);
        }
        let words = words(&args);
        if matches!(words.first().map(String::as_str), Some("list" | "use" | "add" | "remove")) {
            return colony_profiles(&args, colony);
        }
    }
    if command == "keys" {
        let words = words(&args);
        if let Some(op) = words.first().filter(|op| matches!(op.as_str(), "store" | "unstore" | "remove")) {
            let paths = if words.len() > 1 {
                words[1..].iter().map(PathBuf::from).collect()
            } else if let Some(path) = creds {
                vec![explicit_path(path)?]
            } else {
                vec![match configured_path(colony, "creds", false)? {
                    Some(path) => path,
                    None => device(None, colony)?.path,
                }]
            };
            for path in paths {
                keys_local(op, &path)?;
            }
            return Ok(());
        }
    }
    let colony_default = configured(None, "colony", false)?;
    let colony = colony.or(colony_default.as_deref());
    let server = server
        .or_else(|| args.windows(2).find(|p| p[0] == "--server").map(|p| p[1].as_str()))
        .map(str::to_owned)
        .or(configured(colony, "server", command == "login")?)
        .unwrap_or_else(|| "http://127.0.0.1:8425".into());
    let api = HttpApi::new(&server)?;
    if command == "login" {
        return login(&api, &args, creds, colony).await;
    }
    if command == "version" {
        return output(api.version().await?);
    }
    if command == "doctor" {
        return doctor(&api, creds, colony, flag(&args, "--json")).await;
    }
    let device = device(creds, colony)?;
    let api = api.with_device(device.jwt.clone(), device.key.clone());
    let base = &device.account;
    let human = &device.human;
    if command == "chat" {
        let since = value(&args, "--since").map(|since| duration(&since)).transpose()?.unwrap_or_default();
        return crate::tui::run(api, device, colony.map(str::to_owned), flag(&args, "--compact"), since).await;
    }
    if command == "assistant" {
        return crate::remaining::assistant(&api, base, human, &device, &args).await;
    }
    if command == "renew" {
        return renew(&api, &device, &args).await;
    }
    if command == "colony" {
        let words = words(&args);
        if words.is_empty() || words[0] == "set" {
            return colony_remote(&api, base, human, &args).await;
        }
        bail!("unsupported colony operation {}", words[0]);
    }
    if command == "ant" {
        let words = words(&args);
        if words.first().is_some_and(|word| {
            !matches!(word.as_str(), "list" | "show" | "memories" | "moves" | "avatar")
                && !(word == "orders" && words.len() < 3)
        }) {
            return ant_order(&api, base, &device, &args, &words).await;
        }
    }
    dispatch(&api, base, &device, &args, command).await
}

async fn ant_order(api: &HttpApi, base: &str, device: &Device, args: &[String], words: &[String]) -> Result<()> {
    use ants_proto::{AdminOp, AdminOrder};
    let op = words[0].as_str();
    if matches!(op, "sense-id" | "export" | "import" | "unseal") {
        bail!("ant {op} has no public route; identity import/export is local and machine-owned");
    }
    if op == "orders" {
        if words.len() == 3 {
            let order = words[2].parse::<uuid::Uuid>()?;
            return output(
                call(api, request("GET", path(base, &format!("admin-orders/{order}")), None::<()>, None)?).await?,
            );
        }
        bail!("give an ant and an order id");
    }
    let ant = words.get(1).context("give an ant")?.parse::<UserId>()?;
    let machine: ants_proto::Machine = if let Some(machine) = value(args, "--machine") {
        machine.parse()?
    } else if op == "add" {
        bail!("ant add needs --machine (or --on)");
    } else {
        let entry: ants_proto::ColonyEntry = serde_json::from_value(
            call(api, request("GET", path(base, &format!("ants/{}", id(ant.as_str()))), None::<()>, None)?).await?,
        )?;
        entry.machine.parse()?
    };
    let operation = match op {
        "pause" => AdminOp::Pause,
        "resume" => AdminOp::Resume,
        "restart" => AdminOp::Restart { now: flag(args, "--now") },
        "retire" => AdminOp::Retire,
        "add" => AdminOp::Add { settings: ant_settings(args, words, op)?, assistant_of: None },
        "clone" => AdminOp::Clone {
            new: value(args, "--new").or_else(|| words.get(2).cloned()).context("give --new or a new ant")?.parse()?,
            settings: ant_settings(args, words, op)?,
        },
        "move" => AdminOp::Move {
            to: value(args, "--to").context("give --to MACHINE")?.parse()?,
            settings: ant_settings(args, words, op)?,
            check: flag(args, "--check"),
            ignore_missing: flag(args, "--ignore-missing"),
        },
        "mcp" => {
            if let Some(server) = value(args, "--sign-in") {
                AdminOp::McpSignIn { server, callback: value(args, "--callback") }
            } else {
                AdminOp::ReadMcp
            }
        }
        "set" => AdminOp::Set { changes: ant_setting_changes(api, base, device, args, words, &machine, &ant).await? },
        "stop-trail" | "resume-trail" => ant_trail_order(api, base, args, words, &ant, op).await?,
        _ => bail!("unsupported ant operation {op}"),
    };
    if let AdminOp::Move { to, .. } = &operation
        && let Some(existing) = active_move(api, base, &ant, &device.human, &machine, &operation).await?
    {
        let answer = repeat_move(api, base, &ant, &existing.id).await?;
        if flag(args, "--no-wait") {
            return admin_output(answer);
        }
        let wait = admin_wait_duration(args, op)?;
        return admin_output(move_wait(api, base, &ant, &existing.id, (&machine, to), answer, wait).await?);
    }
    let mut order = AdminOrder::new(device.human.clone(), machine, ant, operation, device.jwt.clone());
    order.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&order.signed())?);
    let answer = admin_send(api, base, &order).await?;
    if flag(args, "--no-wait") {
        return admin_output(answer);
    }
    let wait = admin_wait_duration(args, op)?;
    if let AdminOp::Move { to, .. } = &order.op {
        return admin_output(move_wait(api, base, &order.ant, &order.id, (&order.machine, to), answer, wait).await?);
    }
    admin_output(admin_wait(api, base, &order.id, answer, wait).await?)
}

async fn ant_trail_order(
    api: &HttpApi,
    base: &str,
    args: &[String],
    words: &[String],
    ant: &UserId,
    op: &str,
) -> Result<ants_proto::AdminOp> {
    let run = words.get(2).context("give a run")?.parse()?;
    if op == "stop-trail" {
        return Ok(ants_proto::AdminOp::StopTrail { run });
    }
    let limits = if admin_limits_given(args) {
        let found: ants_proto::TrailRun = serde_json::from_value(
            call(api, request("GET", path(base, &format!("trail-runs/{}", id(run.as_str()))), None::<()>, None)?)
                .await?,
        )?;
        anyhow::ensure!(found.conductor == *ant, "run {run} is not conducted by {ant}");
        Some(admin_limits(args, found.limits)?)
    } else {
        None
    };
    Ok(ants_proto::AdminOp::ResumeTrail { run, limits })
}

pub(crate) async fn move_history(api: &HttpApi, base: &str, ant: &UserId) -> Result<Vec<ants_proto::AdminOrderItem>> {
    let mut items = Vec::new();
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    loop {
        let suffix = cursor.as_deref().map_or_else(String::new, |cursor| format!("&cursor={}", id(cursor)));
        let page: ants_proto::api::Page<ants_proto::AdminOrderItem> = serde_json::from_value(
            call(
                api,
                request(
                    "GET",
                    format!(
                        "{}?limit={ADMIN_ORDER_PAGE_LIMIT}{suffix}",
                        path(base, &format!("ants/{}/orders", id(ant.as_str())))
                    ),
                    None::<()>,
                    None,
                )?,
            )
            .await?,
        )?;
        items.extend(page.items);
        if let Some(next) = page.next_cursor {
            anyhow::ensure!(seen.insert(next.clone()), "admin order history repeated a cursor");
            cursor = Some(next);
        } else {
            break;
        }
    }
    Ok(items)
}

pub(crate) async fn active_move(
    api: &HttpApi,
    base: &str,
    ant: &UserId,
    admin: &UserId,
    machine: &ants_proto::Machine,
    op: &ants_proto::AdminOp,
) -> Result<Option<ants_proto::AdminOrderItem>> {
    let items = move_history(api, base, ant).await?;
    let mut ids = BTreeSet::new();
    for item in items.iter().rev() {
        if ids.contains(&item.id) || item.admin.as_ref() != Some(admin) || item.op.as_ref() != Some(op) {
            continue;
        }
        ids.insert(item.id);
        let sides: Vec<_> = items.iter().filter(|other| other.id == item.id).collect();
        if sides.iter().any(|side| {
            side.machine != *machine && !matches!(op, ants_proto::AdminOp::Move { to, .. } if side.machine == *to)
        }) {
            continue;
        }
        let ants_proto::AdminOp::Move { to, .. } = op else { continue };
        if sides.iter().any(|side| side.source.as_ref() == Some(machine) || side.machine == *machine)
            && sides.iter().all(|side| side.machine == *machine || side.machine == *to)
        {
            let ended = sides.iter().any(|side| side.state == ants_proto::OrderState::Refused)
                || [machine, to].iter().all(|machine| {
                    sides.iter().any(|side| side.machine == **machine && side.state == ants_proto::OrderState::Applied)
                });
            if !ended {
                return Ok(Some(item.clone()));
            }
        }
    }
    Ok(None)
}

pub(crate) async fn repeat_move(
    api: &HttpApi,
    base: &str,
    ant: &UserId,
    order: &uuid::Uuid,
) -> Result<ants_proto::AdminOutcome> {
    let tail = format!("ants/{}/orders/{order}/repeat", id(ant.as_str()));
    let key = uuid::Uuid::now_v7().to_string();
    serde_json::from_value(call(api, request("POST", path(base, &tail), None::<()>, Some(&key))?).await?)
        .context("reading the repeated move")
}

pub(crate) async fn move_wait(
    api: &HttpApi,
    base: &str,
    ant: &UserId,
    id: &uuid::Uuid,
    machines: (&ants_proto::Machine, &ants_proto::Machine),
    mut answer: ants_proto::AdminOutcome,
    wait: Duration,
) -> Result<ants_proto::AdminOutcome> {
    let (source, target) = machines;
    let deadline = tokio::time::Instant::now() + wait;
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    loop {
        let items = move_history(api, base, ant).await?;
        let items: Vec<_> = items.into_iter().filter(|item| item.id == *id).collect();
        if let Some(item) =
            items.iter().find(|item| item.machine == *source && item.state != ants_proto::OrderState::Pending)
        {
            answer = ants_proto::AdminOutcome {
                id: *id,
                machine: source.clone(),
                ant: ant.clone(),
                admin: item.admin.clone(),
                on_behalf_of: item.on_behalf_of.clone(),
                op: item.op.clone(),
                sent_at: item.sent_at,
                state: item.state,
                reason: item.reason.clone(),
                result: item.result.clone(),
                decided_at: item.decided_at.unwrap_or(answer.decided_at),
            };
        }
        if let Some(refusal) = items.iter().find(|item| item.state == ants_proto::OrderState::Refused) {
            answer.state = ants_proto::OrderState::Refused;
            answer.reason = refusal.reason.clone();
            break;
        }
        if [source, target].iter().all(|machine| {
            items.iter().any(|item| item.machine == **machine && item.state == ants_proto::OrderState::Applied)
        }) {
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        ticker.tick().await;
    }
    Ok(answer)
}

async fn ant_setting_changes(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
    words: &[String],
    machine: &ants_proto::Machine,
    ant: &UserId,
) -> Result<Vec<ants_proto::FieldChange>> {
    use ants_proto::{AdminOp, AdminOrder, OrderState};
    anyhow::ensure!(words.len() > 2, "give KEY=VALUE");
    let mut read =
        AdminOrder::new(device.human.clone(), machine.clone(), ant.clone(), AdminOp::ReadSettings, device.jwt.clone());
    read.signature = data_encoding::BASE64URL_NOPAD.encode(&device.key.sign(&read.signed())?);
    let answer = admin_send(api, base, &read).await?;
    let wait = admin_wait_duration(args, "set")?;
    let answer = admin_wait(api, base, &read.id, answer, wait).await?;
    anyhow::ensure!(
        answer.state == OrderState::Applied,
        "reading settings: {}",
        answer.reason.unwrap_or_else(|| answer.state.as_str().to_owned())
    );
    let current: ants_proto::Settings = serde_json::from_value(answer.result.context("read settings has no result")?)?;
    words[2..]
        .iter()
        .map(|field| {
            let (name, value) = field.split_once('=').context("ant settings use KEY=VALUE")?;
            let keys = name.split('.').map(str::to_owned).collect();
            let value = if value.is_empty() { None } else { Some(setting_value(value)) };
            Ok(current.change(keys, value))
        })
        .collect()
}

fn validate_operation_flags(command: &str, op: &str, args: &[String]) -> Result<()> {
    let common = ["--json"];
    let order = ["--machine", "--wait", "--no-wait"];
    let limits = ["--steps", "--at-once", "--turns", "--wall", "--explore", "--autopilot"];
    let allowed: &[&str] = match (command, op) {
        ("ant", "pause" | "resume" | "retire" | "set") => &order,
        ("ant", "restart") => &["--machine", "--wait", "--no-wait", "--now"],
        ("ant", "add") => {
            &["--machine", "--wait", "--no-wait", "--harness", "--model", "--workdir", "--home", "--whoami"]
        }
        ("ant", "clone") => {
            &["--machine", "--wait", "--no-wait", "--new", "--harness", "--model", "--workdir", "--home", "--whoami"]
        }
        ("ant", "move") => &[
            "--machine",
            "--wait",
            "--no-wait",
            "--to",
            "--check",
            "--ignore-missing",
            "--harness",
            "--model",
            "--workdir",
            "--home",
            "--whoami",
        ],
        ("ant", "mcp") => &["--machine", "--wait", "--no-wait", "--sign-in", "--callback"],
        ("ant", "stop-trail") => &order,
        ("ant", "resume-trail") => &limits,
        ("ant", "show" | "export" | "import" | "sense-id") => &["--config", "--file", "--take"],
        ("ant", "memories") => &["--machine"],
        ("ant", "avatar") => &["--seed", "--reset", "--color", "--auto-color", "--idempotency-key"],
        ("team", "create") => &["--lead", "--member", "--owner", "--no-owner", "--description"],
        ("team", "set") => &["--lead", "--no-lead", "--owner", "--no-owner", "--description", "--no-description"],
        ("team", "add" | "remove") => &["--member"],
        ("team", "repair") => &["--apply"],
        ("channel", "create") => &["--member", "--messenger", "--owner", "--description"],
        ("channel", "set") => &[
            "--member",
            "--messenger",
            "--default-messenger",
            "--owner",
            "--no-owner",
            "--description",
            "--no-description",
        ],
        ("channel", "add" | "remove") => &["--member"],
        ("channel", "list" | "show") => &["--limit", "--cursor"],
        ("team", "delete" | "list" | "show") | ("channel", "delete" | "notify") | ("ant", _) => &[],
        _ => &[],
    };
    let mut names = Vec::from(allowed);
    if command == "ant" && matches!(op, "resume-trail") {
        names.extend(order);
    }
    names.extend(common);
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg.starts_with("--") && !names.contains(&arg.as_str()) {
            bail!("{arg} does not apply to {command} {op} operation");
        }
        if option_value(arg)
            || arg == "--wait"
                && iter.clone().next().is_some_and(|next| !next.starts_with('-') && !next.starts_with('\0'))
        {
            iter.next();
        }
    }
    if command == "ant" && flag(args, "--no-wait") && value(args, "--wait").is_some() {
        bail!("--no-wait and --wait cannot be used together");
    }
    if command == "ant" && op == "mcp" && value(args, "--callback").is_some() && value(args, "--sign-in").is_none() {
        bail!("--callback needs --sign-in for ant mcp");
    }
    if command == "team" || command == "channel" {
        for (set, clear) in [("--lead", "--no-lead"), ("--owner", "--no-owner"), ("--description", "--no-description")]
        {
            anyhow::ensure!(
                value(args, set).is_none() || !flag(args, clear),
                "{set} and {clear} cannot be used together"
            );
        }
    }
    if command == "channel" {
        anyhow::ensure!(
            value(args, "--messenger").is_none() || !flag(args, "--default-messenger"),
            "--messenger and --default-messenger cannot be used together"
        );
    }
    if matches!((command, op), ("team", "set" | "delete") | ("channel", "create" | "set" | "delete"))
        && words(args).len() > 2
    {
        if command == "channel" && matches!(op, "create" | "set") {
            bail!("{command} {op} does not accept positional members; use --member");
        }
        bail!("{command} {op} does not accept extra positional arguments");
    }
    Ok(())
}

fn admin_wait_duration(args: &[String], op: &str) -> Result<Duration> {
    if let Some(wait) = value(args, "--wait") {
        return duration(&wait);
    }
    Ok(match op {
        "add" => Duration::from_mins(3),
        "clone" | "move" => Duration::from_mins(40),
        "retire" => Duration::from_mins(8),
        _ => Duration::from_secs(10),
    })
}

fn admin_output(outcome: ants_proto::AdminOutcome) -> Result<()> {
    if outcome.state == ants_proto::OrderState::Refused {
        output(&outcome)?;
        bail!("order {} refused: {}", outcome.id, outcome.reason.as_deref().unwrap_or("no reason given"));
    }
    output(outcome)
}

fn admin_limits_given(args: &[String]) -> bool {
    let present = ["--steps", "--at-once", "--turns", "--wall", "--explore", "--autopilot"];
    present.iter().any(|name| value(args, name).is_some())
}

fn admin_limits(args: &[String], mut limits: ants_proto::TrailLimits) -> Result<ants_proto::TrailLimits> {
    if let Some(steps) = value(args, "--steps") {
        limits.steps = steps.parse()?;
    }
    if let Some(concurrency) = value(args, "--at-once") {
        limits.concurrency = concurrency.parse()?;
    }
    if let Some(turns) = value(args, "--turns") {
        limits.turns = turns.parse()?;
    }
    if let Some(wall) = value(args, "--wall") {
        limits.wall_secs = duration(&wall)?.as_secs();
    }
    if let Some(explore) = value(args, "--explore") {
        limits.explore = explore.parse()?;
    }
    if let Some(autopilot) = value(args, "--autopilot") {
        limits.autopilot = autopilot.parse()?;
    }
    limits.check()?;
    Ok(limits)
}

fn ant_settings(args: &[String], words: &[String], op: &str) -> Result<serde_json::Map<String, serde_json::Value>> {
    let mut settings = serde_json::Map::new();
    for name in ["harness", "model", "workdir", "home", "whoami"] {
        if let Some(value) = value(args, &format!("--{name}")) {
            settings.insert(name.to_owned(), serde_json::Value::String(value));
        }
    }
    for field in words.iter().skip(if op == "clone" && value(args, "--new").is_none() { 3 } else { 2 }) {
        let (key, value) = field.split_once('=').context("ant settings use KEY=VALUE")?;
        if !value.is_empty() {
            settings.insert(key.to_owned(), setting_value(value));
        }
    }
    Ok(settings)
}

fn setting_value(value: &str) -> serde_json::Value {
    toml::from_str::<toml::Table>(&format!("value = {value}"))
        .ok()
        .and_then(|table| table.get("value").cloned())
        .and_then(|value| serde_json::to_value(value).ok())
        .unwrap_or_else(|| serde_json::Value::String(value.to_owned()))
}

pub(crate) async fn admin_send(
    api: &HttpApi,
    base: &str,
    order: &ants_proto::AdminOrder,
) -> Result<ants_proto::AdminOutcome> {
    let key = order.id.to_string();
    Ok(serde_json::from_value(call(api, request("POST", path(base, "admin-orders"), Some(order), Some(&key))?).await?)?)
}

pub(crate) async fn admin_wait(
    api: &HttpApi,
    base: &str,
    order: &uuid::Uuid,
    mut outcome: ants_proto::AdminOutcome,
    wait: Duration,
) -> Result<ants_proto::AdminOutcome> {
    let deadline = tokio::time::Instant::now() + wait;
    let mut ticker = tokio::time::interval(Duration::from_millis(100));
    while matches!(outcome.state, ants_proto::OrderState::Pending | ants_proto::OrderState::Underway)
        && tokio::time::Instant::now() < deadline
    {
        ticker.tick().await;
        outcome = serde_json::from_value(
            call(api, request("GET", path(base, &format!("admin-orders/{order}")), None::<()>, None)?).await?,
        )?;
    }
    Ok(outcome)
}

async fn colony_remote(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    if words(args).first().is_some_and(|word| word == "set") {
        let trails = value(args, "--trails")
            .map(|trails| trails.parse::<ants_proto::TrailRule>())
            .transpose()
            .map_err(anyhow::Error::msg)?;
        let navigator = value(args, "--navigator");
        anyhow::ensure!(trails.is_some() || navigator.is_some(), "nothing to change: give --trails or --navigator");
        let navigator =
            navigator.map(|value| if value == "none" { Ok(None) } else { value.parse().map(Some) }).transpose()?;
        let read = api.call(request("GET", path(base, "settings"), None::<()>, None)?).await?;
        if read.status >= 400 {
            return Err(read.into_error().into());
        }
        let revision = read.header_value("etag").context("settings response has no ETag")?.to_owned();
        let mut settings: ants_proto::ColonySettings = serde_json::from_slice(&read.body)?;
        if let Some(trails) = trails {
            settings.trails = trails;
        }
        if let Some(navigator) = navigator {
            settings.navigator = navigator;
        }
        let key = uuid::Uuid::now_v7().to_string();
        let request = request("PUT", path(base, "settings"), Some(settings), Some(&key))?.header("If-Match", revision);
        let settings = call(api, request).await?;
        return if flag(args, "--json") {
            output(serde_json::json!({"settings":settings}))
        } else {
            println!("colony settings: {}", safe_json(settings)?);
            Ok(())
        };
    }
    let client = client(api, base, human);
    let mut ants = client.colony().await?;
    if let Some(team) = value(args, "--team") {
        let team = team.trim_start_matches('@').parse()?;
        let directory = client.teams().await?;
        anyhow::ensure!(directory.directory.is_team(&team), "no team {team}");
        let names = directory.directory.ants_under(&team);
        ants.retain(|ant| names.contains(&ant.ant));
    }
    let settings = match call(api, request("GET", path(base, "settings"), None::<()>, None)?).await {
        Ok(settings) => Some(settings),
        Err(error) => {
            eprintln!("colony settings: {error}");
            None
        }
    };
    if flag(args, "--json") {
        if let Some(settings) = settings {
            output(serde_json::json!({"settings":settings}))?;
        }
        for ant in ants {
            output(ant)?;
        }
    } else {
        if let Some(settings) = settings {
            println!("colony settings: {}", safe_json(settings)?);
        }
        for ant in ants {
            println!("{} {}", ant.ant, safe_json(&ant)?);
        }
    }
    Ok(())
}

fn colony_profiles(args: &[String], explicit: Option<&str>) -> Result<()> {
    let words = words(args);
    let operation = words.first().context("give a colony operation")?.as_str();
    let name = words.get(1).map(String::as_str);
    let file = value(args, "--config").map(PathBuf::from).or_else(config_path).context("no config path")?;
    let text = if file.exists() {
        std::fs::read_to_string(&file).with_context(|| format!("reading {}", file.display()))?
    } else {
        String::new()
    };
    let mut config: toml_edit::DocumentMut = text.parse()?;
    let current = explicit.map(str::to_owned).or_else(|| {
        config
            .get("cli")
            .and_then(toml_edit::Item::as_table_like)
            .and_then(|cli| cli.get("colony"))
            .and_then(toml_edit::Item::as_str)
            .map(str::to_owned)
    });
    if operation == "list" {
        return colony_list(&config, &file, current.as_deref(), flag(args, "--json"));
    }
    let name = name.context("give a colony name")?;
    ants_native::profiles::check_name(name)?;
    if operation == "remove" {
        if let Some(colonies) = config.get_mut("colonies").and_then(toml_edit::Item::as_table_like_mut) {
            anyhow::ensure!(colonies.remove(name).is_some(), "colony {name} is not defined");
        } else {
            bail!("colony {name} is not defined");
        }
        let default = config
            .get("cli")
            .and_then(toml_edit::Item::as_table_like)
            .and_then(|cli| cli.get("colony"))
            .and_then(toml_edit::Item::as_str)
            .map(str::to_owned);
        if default.as_deref() == Some(name)
            && let Some(cli) = config.get_mut("cli").and_then(toml_edit::Item::as_table_like_mut)
        {
            cli.remove("colony");
        }
    } else if operation == "use" {
        anyhow::ensure!(
            config
                .get("colonies")
                .and_then(toml_edit::Item::as_table_like)
                .is_some_and(|colonies| colonies.contains_key(name)),
            "colony {name} is not defined"
        );
        set_profile(profile_table(config.as_table_mut(), "cli")?, "colony", name, true)?;
    } else {
        let server = value(args, "--server").context("--server URL is required")?;
        ants_native::profiles::check_http_server(&server)?;
        let creds = value(args, "--creds").context("--creds FILE is required")?;
        let creds = std::path::absolute(&creds)?;
        let text = std::fs::read_to_string(&creds).with_context(|| format!("reading {}", creds.display()))?;
        let jwt = block(&text, "NATS USER JWT").context("credentials have no user JWT")?;
        let (claims, raw) = ants_proto::verified_jwt(&jwt)?;
        let tags = raw["nats"]["tags"].as_array().into_iter().flatten().filter_map(serde_json::Value::as_str);
        anyhow::ensure!(!ants_proto::is_web(tags), "web credentials cannot be a colony profile");
        claims.name.parse::<UserId>()?;
        let colonies = profile_table(config.as_table_mut(), "colonies")?;
        anyhow::ensure!(!colonies.contains_key(name), "colony {name} already exists; remove it first");
        let profile = profile_table(colonies, name)?;
        set_profile(profile, "server", &server, true)?;
        set_profile(profile, "creds", &creds.to_string_lossy(), true)?;
        if flag(args, "--use") {
            set_profile(profile_table(config.as_table_mut(), "cli")?, "colony", name, true)?;
        }
    }
    atomic_write(&file, &config.to_string(), false)
}

fn colony_list(config: &toml_edit::DocumentMut, file: &Path, current: Option<&str>, json: bool) -> Result<()> {
    let mut profiles = Vec::new();
    if let Some(colonies) = config.get("colonies").and_then(toml_edit::Item::as_table_like) {
        for (name, profile) in colonies.iter() {
            let Some(profile) = profile.as_table_like() else { bail!("colony {name} must be a table") };
            let value = |key: &str| profile.get(key).and_then(toml_edit::Item::as_str).map(str::to_owned);
            let creds = value("creds");
            let claims = creds.as_deref().and_then(|creds| {
                let path = resolve_path_at(Path::new(creds), file)?;
                let text = std::fs::read_to_string(path).ok()?;
                let jwt = block(&text, "NATS USER JWT")?;
                ants_proto::verified_jwt(&jwt).ok()
            });
            let role = claims.as_ref().map(|(_, claims)| {
                let publish = claims["nats"]["pub"]["allow"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(serde_json::Value::as_str);
                if ants_proto::writes_human_entries(publish) { "human" } else { "ant" }
            });
            let path_value = |key: &str| value(key).and_then(|value| resolve_path_at(Path::new(&value), file));
            profiles.push(serde_json::json!({
                "name":name,"active":current==Some(name),"nats":value("nats"),"server":value("server"),
                "creds":path_value("creds"),"js_domain":value("js_domain"),"auth_dir":path_value("auth_dir"),
                "config":path_value("config"),"human":claims.as_ref().map(|(claims, _)| &claims.name),
                "account":claims.as_ref().map(|(claims, _)| &claims.iss),"role":role,
            }));
        }
    }
    if json {
        for profile in profiles {
            output(profile)?;
        }
    } else {
        if profiles.is_empty() {
            println!("no colonies defined: `ants colony add` or `ants login --colony` adds one");
        }
        for profile in profiles {
            let name = profile["name"].as_str().unwrap_or_default();
            let mark = if profile["active"] == true { "*" } else { " " };
            let server = profile["server"].as_str().or(profile["nats"].as_str()).unwrap_or("-");
            let human = profile["human"].as_str().map_or_else(
                || "unreadable credentials".to_owned(),
                |human| format!("{human} ({})", profile["role"].as_str().unwrap_or("-")),
            );
            let account = profile["account"]
                .as_str()
                .map_or_else(String::new, |account| format!(" {}", account.chars().take(8).collect::<String>()));
            println!("{mark} {name} {server} {human}{account}");
        }
    }
    Ok(())
}

fn resolve_path_at(path: &Path, file: &Path) -> Option<PathBuf> {
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    resolve_at(path, file.parent().unwrap_or_else(|| Path::new(".")), home.as_deref().map(Path::new)).ok()
}

fn diagnostic(json: bool, check: &str, status: &str, detail: &str, fix: Option<&str>) {
    if json {
        println!(
            "{}",
            serde_json::json!({"check":check,"status":status,"detail":detail,"fix":fix.into_iter().collect::<Vec<_>>()})
        );
    } else if detail.is_empty() {
        println!("{check}: {status}");
    } else if let Some(fix) = fix {
        println!("{check}: {status}; {detail}; {fix}");
    } else {
        println!("{check}: {status} {detail}");
    }
}

async fn doctor(api: &HttpApi, creds: Option<&Path>, colony: Option<&str>, json: bool) -> Result<()> {
    let config = config_path();
    match config {
        Some(path) if path.exists() => {
            let text = std::fs::read_to_string(&path)
                .with_context(|| format!("configuration: fail reading {}", path.display()))?;
            toml::from_str::<toml::Table>(&text)
                .with_context(|| format!("configuration: fail parsing {}", path.display()))?;
            diagnostic(json, "configuration", "ok", &path.display().to_string(), None);
        }
        Some(_) => diagnostic(json, "configuration", "skip", "using the service URL and credential defaults", None),
        None => diagnostic(json, "configuration", "warn", "no home directory", Some("give --creds and --server")),
    }
    let version = api
        .version()
        .await
        .map_err(|error| doctor_failure(json, "service", error, "start ants-server or give --server"))?;
    if !(version.min_protocol..=version.protocol).contains(&ants_proto::api::PROTOCOL) {
        diagnostic(
            json,
            "version",
            "fail",
            &format!(
                "service supports {}..{}, CLI speaks {}",
                version.min_protocol,
                version.protocol,
                ants_proto::api::PROTOCOL
            ),
            Some(if ants_proto::api::PROTOCOL > version.protocol {
                "run ants-server update"
            } else {
                "run ants update"
            }),
        );
        bail!("incompatible API protocol");
    }
    diagnostic(json, "service", "ok", &format!("{} (protocol {})", version.server, version.protocol), None);
    let device = device(creds, colony)
        .map_err(|error| doctor_failure(json, "credentials", error, "run ants login or give --creds"))?;
    let api = api.clone().with_device(device.jwt.clone(), device.key.clone());
    let session = call(&api, request("GET", path(&device.account, "session"), None::<()>, None)?).await;
    let session = session.map_err(|error| {
        if let Some(ApiError::Problem(problem)) = error.downcast_ref::<ApiError>()
            && problem.code == ants_proto::api::ErrorCode::ClockSkew
        {
            diagnostic(
                json,
                "clock",
                "warn",
                "the service rejected the device clock",
                Some("synchronize the device clock"),
            );
        }
        doctor_failure(json, "session", error, "check the device credentials and service clock")
    })?;
    let session: ants_proto::api::Session = serde_json::from_value(session)?;
    let skew = session.server_time.signed_duration_since(chrono::Utc::now()).num_seconds().abs();
    if skew > 120 {
        diagnostic(json, "clock", "warn", &format!("service is {skew}s apart"), Some("synchronize the device clock"));
    } else {
        diagnostic(json, "clock", "ok", &format!("({skew}s)"), None);
    }
    diagnostic(json, "credentials", "ok", &device.human.to_string(), None);
    diagnostic(json, "session", "ok", &device.human.to_string(), None);
    let health = call(&api, request("GET", path(&device.account, "health"), None::<()>, None)?)
        .await
        .map_err(|error| doctor_failure(json, "health", error, "check ants-server and the colony stores"))?;
    let empty = ["stores", "outbox", "ingester", "daemons", "revocations"].iter().all(|key| {
        health.get(key).is_none_or(|value| {
            value.is_null()
                || value.as_object().is_some_and(serde_json::Map::is_empty)
                || value.as_array().is_some_and(Vec::is_empty)
        })
    });
    diagnostic(
        json,
        "health",
        if empty { "skip" } else { "warn" },
        &health.to_string(),
        Some("run ants-server doctor to interpret service checks"),
    );
    Ok(())
}

fn doctor_failure(json: bool, check: &str, error: anyhow::Error, fix: &str) -> anyhow::Error {
    diagnostic(json, check, "fail", &format!("{error:#}"), Some(fix));
    error
}

async fn dispatch(api: &HttpApi, base: &str, device: &Device, args: &[String], command: &str) -> Result<()> {
    let human = &device.human;
    match command {
        "ask" | "reply" => {
            let mut words = words(args);
            if command == "reply" {
                if words.is_empty() {
                    bail!("give the task and reply");
                }
                let task = words.remove(0);
                let task: ants_proto::TaskId = task.parse()?;
                let history = client(api, base, human).task(&task).await?.context("task not found")?;
                let task = history.task;
                let attempt = task.live_attempt().context("task has no live attempt thread")?;
                anyhow::ensure!(
                    task.wait.as_ref().is_some_and(|w| w.is_armed()
                        && w.kind == ants_proto::WaitKind::Person
                        && w.on.as_deref() == Some(human.as_str())),
                    "task is not waiting on this human"
                );
                let target = attempt.thread.as_str();
                let mut args = args.to_vec();
                if !flag(&args, "--thread") {
                    args.extend(["--thread".into(), target.into()]);
                }
                words.insert(0, format!("@{}", attempt.ant));
                return send(api, base, device, &args, &words).await;
            }
            send(api, base, device, args, &words).await
        }
        "post" => {
            let mut words = words(args);
            if words.is_empty() {
                bail!("give a channel and text");
            }
            let channel = words.remove(0);
            let channel = channel.trim_start_matches('#').parse()?;
            let text = words.join(" ");
            let thread = value(args, "--thread").map(|v| v.parse()).transpose()?;
            let mut post = match thread {
                Some(thread) => ChannelPost::on_thread(channel, thread, human.clone(), text),
                None => ChannelPost::new(channel, human.clone(), text),
            };
            let id = post.id;
            let client = client(api, base, human);
            for (attachment, bytes) in attachments(args)? {
                client.http_attachment(&post.attachment_handle(attachment.id), &attachment, bytes).await?;
                post.attachments.push(attachment);
            }
            output(client.http_write_message(WritableMessage::Channel(Box::new(post)), &id).await?)
        }
        _ => dispatch_threads(api, base, device, args, command).await,
    }
}

async fn dispatch_threads(api: &HttpApi, base: &str, device: &Device, args: &[String], command: &str) -> Result<()> {
    let human = &device.human;
    match command {
        "notes" => {
            let mut words = words(args);
            if words.is_empty() {
                bail!("give a thread");
            }
            let thread = words.remove(0);
            if words.is_empty() {
                let page = filtered_page(api, base, &format!("threads/{}/messages", id(&thread)), args, async |item| {
                    Ok(item.get("to").is_none() && item.get("channel").is_none() && item.get("text").is_some())
                })
                .await?;
                return output(page);
            }
            let mut post = NotesPost::new(thread.parse()?, human.clone(), words.join(" "));
            let id = post.id;
            let client = client(api, base, human);
            for (attachment, bytes) in attachments(args)? {
                client.http_attachment(&post.attachment_handle(attachment.id), &attachment, bytes).await?;
                post.attachments.push(attachment);
            }
            output(client.http_write_message(WritableMessage::Notes(post), &id).await?)
        }
        "thread" => {
            let words = words(args);
            let (op, target) = (words.first().map_or("list", String::as_str), words.get(1).map(String::as_str));
            match op {
                "list" => output(list_opened(api, base, device, args).await?),
                "search" => {
                    let mut args = args.to_vec();
                    if value(&args, "--grep").is_none() && words.len() > 1 {
                        args.extend(["--grep".into(), words[1..].join(" ")]);
                    }
                    let grep = value(&args, "--grep");
                    if let Some(grep) = grep {
                        if let Some(index) = args.iter().position(|arg| arg == "--grep") {
                            args.remove(index);
                            if index < args.len() {
                                args.remove(index);
                            }
                        }
                        output(search_opened(api, base, device, &args, &grep).await?)
                    } else {
                        let mut page = call(
                            api,
                            request(
                                "GET",
                                format!(
                                    "{}{}",
                                    path(base, "messages/search"),
                                    filtered_query(
                                        &args,
                                        &["from", "to", "channel", "type", "since", "until", "limit", "cursor"],
                                        &[]
                                    )
                                ),
                                None::<()>,
                                None,
                            )?,
                        )
                        .await?;
                        sealed::read(api, base, device, &mut page).await?;
                        output(page)
                    }
                }
                "show" => {
                    let mut page = call(
                        api,
                        request(
                            "GET",
                            format!(
                                "{}{}",
                                path(base, &format!("threads/{}/messages", id(target.context("give a thread")?))),
                                query(args)
                            ),
                            None::<()>,
                            None,
                        )?,
                    )
                    .await?;
                    sealed::read(api, base, device, &mut page).await?;
                    output(page)
                }
                "title" | "done" | "undone" | "pin" | "unpin" | "archive" | "unarchive" | "mute" | "unmute"
                | "tldr" => {
                    thread_change(api, base, device, args, op, target.context("give a thread")?, &words[2..]).await
                }
                _ => bail!("unsupported thread operation {op}"),
            }
        }
        _ => dispatch_reads(api, base, device, args, command).await,
    }
}

async fn dispatch_reads(api: &HttpApi, base: &str, device: &Device, args: &[String], command: &str) -> Result<()> {
    let human = &device.human;
    match command {
        "questions" => questions(api, base, args).await,
        "inbox" => inbox(api, base, device, args).await,
        "task" => task(api, base, human, args).await,
        "board" => {
            let words = words(args);
            let (op, target) = (words.first().map_or("list", String::as_str), words.get(1).map(String::as_str));
            if matches!(op, "create" | "set" | "pause" | "resume") {
                return crate::remaining::board(api, base, args).await;
            }
            if op == "list" {
                if value(args, "--limit").is_some() || value(args, "--cursor").is_some() {
                    return output(
                        call(
                            api,
                            request("GET", format!("{}{}", path(base, "boards"), query(args)), None::<()>, None)?,
                        )
                        .await?,
                    );
                }
                return output(client(api, base, human).boards().await?);
            }
            if op == "blockers" {
                let board = target.map(str::parse).transpose()?;
                return output(reported_evidence(api, base, human, board.as_ref(), None).await?);
            }
            let tail = match op {
                "list" => "boards".into(),
                "show" => format!("boards/{}", id(target.context("give a board")?)),
                "tasks" => format!("boards/{}/tasks", id(target.context("give a board")?)),
                _ => bail!("unsupported board operation {op}"),
            };
            let board =
                call(api, request("GET", format!("{}{}", path(base, &tail), query(args)), None::<()>, None)?).await?;
            if op == "show" {
                let prefix = target.context("give a board")?.parse()?;
                let evidence = reported_evidence(api, base, human, Some(&prefix), None).await?;
                return output(with_evidence(board, &evidence)?);
            }
            output(board)
        }
        "milestone" => {
            let words = words(args);
            if words.first().is_some_and(|v| !matches!(v.as_str(), "list" | "show")) {
                return crate::remaining::milestone(api, base, human, args).await;
            }
            if words.first().is_some_and(|v| v == "show") {
                let milestone = words.get(1).context("give a milestone")?.parse()?;
                let query = ants_proto::ShowMilestoneQuery {
                    milestone,
                    board: value(args, "--board").map(|v| v.parse()).transpose()?,
                    task_scope: if flag(args, "--all") {
                        ants_proto::MilestoneTaskScope::All
                    } else {
                        Default::default()
                    },
                    cursor: value(args, "--cursor").or_else(|| value(args, "--after")),
                    limit: value(args, "--limit").map(|v| v.parse()).transpose()?,
                };
                return output(client(api, base, human).milestone(query).await?);
            }
            let query = ants_proto::ListMilestonesQuery {
                cursor: value(args, "--cursor").or_else(|| value(args, "--after")).map(|v| v.parse()).transpose()?,
                board: value(args, "--board").map(|v| v.parse()).transpose()?,
                phase: value(args, "--phase")
                    .map(|v| serde_json::from_value(serde_json::Value::String(v)))
                    .transpose()?,
                include_completed: flag(args, "--all"),
                limit: value(args, "--limit").map(|v| v.parse()).transpose()?,
            };
            output(client(api, base, human).milestones(query).await?)
        }
        "team" => {
            let words = words(args);
            if words.first().is_some_and(|v| !matches!(v.as_str(), "list" | "show")) {
                return team_change(api, base, human, args, &words).await;
            }
            if words.first().is_some_and(|v| v == "list") || words.is_empty() {
                return output(client(api, base, human).teams().await?);
            }
            if words.first().is_some_and(|v| v == "show") {
                let name = words.get(1).context("give a team")?;
                let directory = client(api, base, human).teams().await?;
                return output(
                    directory
                        .directory
                        .teams
                        .into_iter()
                        .find(|team| team.team.as_str() == name)
                        .context("team not found")?,
                );
            }
            bail!("unsupported team operation")
        }
        "trail" => trail(api, base, human, args).await,
        _ => dispatch_actions(api, base, device, args, command).await,
    }
}

async fn tool_request(api: &HttpApi, base: &str, target: &str) -> Result<serde_json::Value> {
    let mut cursor: Option<String> = None;
    loop {
        let tail = "messages";
        let query = cursor.as_ref().map_or_else(String::new, |cursor| format!("?cursor={cursor}"));
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", format!("{}{query}", path(base, tail)), None::<()>, None)?).await?,
        )?;
        if let Some(item) = page.items.into_iter().find(|item| {
            item.get("tool").is_some()
                && item.get("options").is_some()
                && item.get("id").and_then(serde_json::Value::as_str) == Some(target)
        }) {
            return Ok(item);
        }
        if page.next_cursor.is_none() || page.next_cursor == cursor {
            bail!("tool request {target} not found");
        }
        cursor = page.next_cursor;
    }
}

async fn closed_tools(api: &HttpApi, base: &str) -> Result<BTreeSet<String>> {
    let mut closed = BTreeSet::new();
    let mut cursor = None;
    loop {
        let tail = "messages";
        let query = cursor.as_ref().map_or_else(String::new, |cursor| format!("?cursor={cursor}"));
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", format!("{}{query}", path(base, tail)), None::<()>, None)?).await?,
        )?;
        for item in page.items {
            if item.get("verdict").is_some()
                && let Some(id) = item.get("request_id").and_then(serde_json::Value::as_str)
            {
                closed.insert(id.to_owned());
            } else if item.get("cancelled_at").is_some()
                && let Some(id) = item.get("id").and_then(serde_json::Value::as_str)
            {
                closed.insert(id.to_owned());
            }
        }
        if page.next_cursor.is_none() || page.next_cursor == cursor {
            return Ok(closed);
        }
        cursor = page.next_cursor;
    }
}

async fn questions(api: &HttpApi, base: &str, args: &[String]) -> Result<()> {
    let page = filtered_page(api, base, "inbox", args, async |item| {
        if item.get("question").is_none() {
            return Ok(false);
        }
        let Some(id) = item.get("id").and_then(serde_json::Value::as_str) else { return Ok(false) };
        let Some(thread) = item.get("thread_id").and_then(serde_json::Value::as_str) else {
            return Ok(false);
        };
        let mut cursor = None;
        loop {
            let route = format!("threads/{}/messages", ants_proto::api::encode_query(thread));
            let query = cursor.as_ref().map_or_else(String::new, |cursor| format!("?cursor={cursor}"));
            let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
                call(api, request("GET", format!("{}{query}", path(base, &route)), None::<()>, None)?).await?,
            )?;
            if page.items.iter().any(|item| {
                item.get("answer").and_then(|answer| answer.get("question")).and_then(serde_json::Value::as_str)
                    == Some(id)
            }) {
                return Ok(false);
            }
            if page.next_cursor.as_ref() == cursor.as_ref() || page.next_cursor.is_none() {
                return Ok(true);
            }
            cursor = page.next_cursor;
        }
    })
    .await?;
    output(page)
}

async fn inbox(api: &HttpApi, base: &str, device: &Device, args: &[String]) -> Result<()> {
    let human = &device.human;
    let thread = value(args, "--thread");
    let current = api.call(request("GET", path(base, &format!("read-marks/{human}")), None::<()>, None)?).await?;
    if current.status >= 400 {
        return Err(current.into_error().into());
    }
    let mut marker: ants_proto::ReadMarker = serde_json::from_slice(&current.body)?;
    let previous = marker.clone();
    let mut page = filtered_page(api, base, "inbox", args, async |item| {
        let Some(seq) = item.get("seq").and_then(serde_json::Value::as_u64) else { return Ok(false) };
        Ok(!marker.is_read(ants_proto::LogSeq::of_stream(seq))
            && thread.as_ref().is_none_or(|thread| {
                item.get("thread_id").and_then(serde_json::Value::as_str) == Some(thread.as_str())
            }))
    })
    .await?;
    for item in &mut page.items {
        sealed::read(api, base, device, item).await?;
    }
    output(&page)?;
    if !flag(args, "--peek") {
        for item in &page.items {
            if let Some(seq) = item.get("seq").and_then(serde_json::Value::as_u64) {
                marker.mark(ants_proto::LogSeq::of_stream(seq));
            }
        }
        if marker != previous {
            let mut inbox = Vec::new();
            let mut cursor = None;
            let mut seen = BTreeSet::new();
            loop {
                let query = cursor.as_ref().map_or_else(String::new, |cursor| format!("?cursor={cursor}"));
                let raw: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
                    call(api, request("GET", format!("{}{query}", path(base, "inbox")), None::<()>, None)?).await?,
                )?;
                inbox.extend(raw.items.iter().filter_map(|item| {
                    item.get("seq").and_then(serde_json::Value::as_u64).map(ants_proto::LogSeq::of_stream)
                }));
                let Some(next) = raw.next_cursor.filter(|next| seen.insert(next.clone())) else { break };
                cursor = Some(next);
            }
            inbox.sort();
            marker.compact(inbox);
            if let Err(error) = put_marker(api, base, human, marker, current.header_value("etag")).await {
                if !error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409))
                {
                    return Err(error);
                }
                for item in &page.items {
                    if let Some(seq) = item.get("seq").and_then(serde_json::Value::as_u64) {
                        mark_reply(api, base, human, seq).await?;
                    }
                }
            }
        }
    }
    Ok(())
}

async fn ant_orders(api: &HttpApi, base: &str, name: &str, json: bool) -> Result<()> {
    let mut items = Vec::new();
    let mut cursor = None;
    let mut seen = BTreeSet::new();
    loop {
        let suffix = cursor.as_deref().map_or_else(String::new, |cursor| format!("&cursor={}", id(cursor)));
        let target =
            format!("{}?limit={ADMIN_ORDER_PAGE_LIMIT}{suffix}", path(base, &format!("ants/{}/orders", id(name))));
        let page: ants_proto::api::Page<ants_proto::AdminOrderItem> =
            serde_json::from_value(call(api, request("GET", target, None::<()>, None)?).await?)?;
        items.extend(page.items);
        if let Some(next) = page.next_cursor {
            anyhow::ensure!(seen.insert(next.clone()), "admin order history repeated a cursor");
            cursor = Some(next);
        } else {
            break;
        }
    }
    if json {
        for item in items {
            output(item)?;
        }
    } else if items.is_empty() {
        println!("no admin orders to {name}");
    } else {
        println!("{}", ants_client::text::admin_order_table(&items, chrono::Utc::now()));
    }
    Ok(())
}

async fn ant_avatar(api: &HttpApi, base: &str, human: &UserId, args: &[String], name: &str) -> Result<()> {
    let name = name.parse()?;
    let client = client(api, base, human);
    let change = ants_proto::AvatarRequest {
        seed: if flag(args, "--reset") { Some(None) } else { value(args, "--seed").map(Some) },
        color: if flag(args, "--auto-color") { Some(None) } else { value(args, "--color").map(Some) },
    };
    if change.changes() {
        let key =
            value(args, "--idempotency-key").map(|key| key.parse()).transpose()?.unwrap_or_else(uuid::Uuid::now_v7);
        return output(client.set_avatar(&name, &change, None, key).await?);
    }
    output(client.avatar(&name).await?.context("ant has no identity record")?)
}

async fn search_opened(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
    grep: &str,
) -> Result<ants_proto::api::Page<serde_json::Value>> {
    let limit = value(args, "--limit").map(|v| v.parse::<usize>()).transpose()?.unwrap_or(50);
    anyhow::ensure!((1..=1000).contains(&limit), "limit must be 1..1000");
    let mut args = args.to_vec();
    if let Some(index) = args.iter().position(|arg| arg == "--limit") {
        if let Some(raw) = args.get_mut(index + 1) {
            *raw = "1".into();
        }
    } else {
        args.extend(["--limit".into(), "1".into()]);
    }
    let mut page = ants_proto::api::Page { items: Vec::new(), next_cursor: None };
    let mut seen = BTreeSet::new();
    loop {
        let query = filtered_query(&args, &["from", "to", "channel", "type", "since", "until", "limit", "cursor"], &[]);
        let current: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", format!("{}{query}", path(base, "messages/search")), None::<()>, None)?).await?,
        )?;
        for mut item in current.items {
            sealed::read(api, base, device, &mut item).await?;
            if sealed::searchable(&item, grep) {
                page.items.push(item);
            }
        }
        page.next_cursor = current.next_cursor.filter(|next| seen.insert(next.clone()));
        if page.items.len() >= limit || page.next_cursor.is_none() {
            page.items.reverse();
            return Ok(page);
        }
        let cursor = page.next_cursor.as_ref().context("search cursor missing")?;
        if let Some(index) = args.iter().position(|arg| arg == "--cursor") {
            if let Some(raw) = args.get_mut(index + 1) {
                *raw = cursor.clone();
            }
        } else {
            args.extend(["--cursor".into(), cursor.clone()]);
        }
    }
}

async fn list_opened(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
) -> Result<ants_proto::api::Page<serde_json::Value>> {
    let grep = value(args, "--grep");
    let limit = value(args, "--limit").map(|v| v.parse::<usize>()).transpose()?.unwrap_or(50);
    anyhow::ensure!((1..=1000).contains(&limit), "limit must be 1..1000");
    let mut args = args.to_vec();
    if grep.is_some() {
        if let Some(index) = args.iter().position(|arg| arg == "--grep") {
            args.remove(index);
            if index < args.len() {
                args.remove(index);
            }
        }
        if let Some(index) = args.iter().position(|arg| arg == "--limit") {
            if let Some(raw) = args.get_mut(index + 1) {
                *raw = "1".into();
            }
        } else {
            args.extend(["--limit".into(), "1".into()]);
        }
    }
    let mut page = ants_proto::api::Page { items: Vec::new(), next_cursor: None };
    let mut seen = BTreeSet::new();
    loop {
        let query =
            filtered_query(&args, &["ant", "owner", "since", "limit", "cursor"], &["escalated", "pinned", "archived"]);
        let current: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", format!("{}{query}", path(base, "threads")), None::<()>, None)?).await?,
        )?;
        for mut item in current.items {
            sealed::read(api, base, device, &mut item).await?;
            let matching = if grep.is_some() || item.get("sealed") == Some(&serde_json::Value::Bool(true)) {
                listing_messages(api, base, device, &mut item, grep.as_deref()).await?
            } else {
                true
            };
            if matching {
                page.items.push(item);
            }
        }
        page.next_cursor = current.next_cursor.filter(|next| seen.insert(next.clone()));
        if grep.is_none() || page.items.len() >= limit || page.next_cursor.is_none() {
            return Ok(page);
        }
        let cursor = page.next_cursor.as_ref().context("thread cursor missing")?;
        if let Some(index) = args.iter().position(|arg| arg == "--cursor") {
            if let Some(raw) = args.get_mut(index + 1) {
                *raw = cursor.clone();
            }
        } else {
            args.extend(["--cursor".into(), cursor.clone()]);
        }
    }
}

async fn listing_messages(
    api: &HttpApi,
    base: &str,
    device: &Device,
    item: &mut serde_json::Value,
    grep: Option<&str>,
) -> Result<bool> {
    let thread = item.get("thread_id").and_then(serde_json::Value::as_str).context("thread item has no id")?;
    let first = listing_start(api, base, item, thread).await?;
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    let mut matched = None;
    let mut opening = None;
    loop {
        let query = cursor.as_ref().map_or_else(String::new, |cursor| format!("?cursor={}", id(cursor)));
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(
                api,
                request("GET", path(base, &format!("threads/{}/messages{query}", id(thread))), None::<()>, None)?,
            )
            .await?,
        )?;
        for mut message in page.items {
            if message.get("seq").and_then(serde_json::Value::as_u64).is_some_and(|seq| seq < first) {
                continue;
            }
            sealed::read(api, base, device, &mut message).await?;
            if let Some(text) = message.get("text").and_then(serde_json::Value::as_str) {
                if message.get("sealed").and_then(serde_json::Value::as_str).is_none_or(|state| state == "opened")
                    && let Some(line) = text.lines().next()
                {
                    opening = Some(line.to_owned());
                }
                if let Some(grep) = grep
                    && sealed::searchable(&message, grep)
                    && let Some(line) = text.lines().find(|line| line.to_lowercase().contains(&grep.to_lowercase()))
                {
                    let from = message.get("from").and_then(serde_json::Value::as_str).unwrap_or("(a human)");
                    matched = Some(format!("{from}: {}", line.trim()));
                }
            }
        }
        let Some(next) = page.next_cursor.filter(|next| seen.insert(next.clone())) else { break };
        if next.parse::<u64>().is_ok_and(|seq| seq <= first) {
            break;
        }
        cursor = Some(next);
    }
    if let Some(opening) = opening
        && item.get("sealed") == Some(&serde_json::Value::Bool(true))
    {
        item["opening"] = opening.into();
    }
    if let Some(matched) = matched {
        item["matched"] = matched.into();
    }
    Ok(grep.is_none() || item.get("matched").is_some())
}

async fn listing_start(api: &HttpApi, base: &str, item: &serde_json::Value, thread: &str) -> Result<u64> {
    let first = item
        .get("first_at")
        .and_then(serde_json::Value::as_str)
        .context("thread item has no first timestamp")?
        .parse::<chrono::DateTime<chrono::Utc>>()?;
    let until = first.checked_add_signed(chrono::Duration::milliseconds(1)).context("thread time is out of range")?;
    let tail =
        format!("messages/search?since={}&until={}&limit=1000", id(&first.to_rfc3339()), id(&until.to_rfc3339()));
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    let mut minimum = None;
    // Thread history has sequence cursors; the list's first timestamp pins its window, including an opaque cursor's.
    loop {
        let tail = if let Some(cursor) = &cursor { format!("{tail}&cursor={}", id(cursor)) } else { tail.clone() };
        let page: ants_proto::api::Page<serde_json::Value> =
            serde_json::from_value(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?)?;
        for message in page.items {
            let on = message
                .get("thread_id")
                .or_else(|| message.get("envelope").and_then(|envelope| envelope.get("thread_id")))
                .and_then(serde_json::Value::as_str);
            if on == Some(thread)
                && let Some(seq) = message.get("seq").and_then(serde_json::Value::as_u64)
            {
                minimum = Some(minimum.map_or(seq, |old: u64| old.min(seq)));
            }
        }
        let Some(next) = page.next_cursor.filter(|next| seen.insert(next.clone())) else { break };
        cursor = Some(next);
    }
    minimum.context("thread listing has no message at its first timestamp")
}

async fn dispatch_actions(api: &HttpApi, base: &str, device: &Device, args: &[String], command: &str) -> Result<()> {
    let human = &device.human;
    match command {
        "ant" | "machines" => ant_or_machines(api, base, human, args, command).await,
        "status" => output(call(api, request("GET", path(base, &format!("home/{human}")), None::<()>, None)?).await?),
        "watch" => stream(api, base, human, args, command).await,
        "answer" => {
            let words = words(args);
            let message = words.first().context("give a question message")?;
            let stored =
                client(api, base, human).http_message(&message.parse()?).await?.context("message not found")?;
            let ants_proto::api::Message::Envelope(question) = stored else { bail!("not a question message") };
            let answer = ants_proto::Envelope::answering(&question, human.clone(), question_picks(&words[1..]))?;
            let key = answer.id;
            output(
                client(api, base, human).http_write_message(WritableMessage::Envelope(Box::new(answer)), &key).await?,
            )
        }
        "react" => {
            let words = words(args);
            if words.len() < 2 {
                bail!("give a message and reaction");
            }
            let body = reaction(human.clone(), words[0].parse()?, words[1].parse()?, flag(args, "--remove"));
            let key = body.id.to_string();
            let reply: ants_proto::ReactionsReply = serde_json::from_value(
                call(api, request("POST", path(base, "reactions"), Some(body), Some(&key))?).await?,
            )?;
            if reply.outcome == ants_proto::ReactionsOutcome::Unknown {
                bail!("reaction message not found");
            }
            output(reply)
        }
        "channel" => {
            let words = words(args);
            if words.first().is_some_and(|v| !matches!(v.as_str(), "list" | "show")) {
                return channel_change(api, base, human, args, &words).await;
            }
            if words.is_empty() || words.first().is_some_and(|v| v == "list") {
                return output(
                    call(api, request("GET", format!("{}{}", path(base, "channels"), query(args)), None::<()>, None)?)
                        .await?,
                );
            }
            if words.first().is_some_and(|v| v == "show") {
                let name = words.get(1).context("give a channel")?;
                return output(
                    call(
                        api,
                        request(
                            "GET",
                            format!(
                                "{}{}",
                                path(base, &format!("channels/{}/messages", id(name.trim_start_matches('#')))),
                                query(args)
                            ),
                            None::<()>,
                            None,
                        )?,
                    )
                    .await?,
                );
            }
            bail!("unsupported channel operation")
        }
        _ => dispatch_misc(api, base, device, args, command).await,
    }
}

async fn ant_or_machines(api: &HttpApi, base: &str, human: &UserId, args: &[String], command: &str) -> Result<()> {
    let words = words(args);
    if command == "ant" && words.first().is_some_and(|word| word == "moves") {
        let items = client(api, base, human).moves().await?;
        return output(ants_proto::api::Page { items, next_cursor: None });
    }
    if command == "ant" && words.first().is_some_and(|word| word == "avatar") {
        let name = words.get(1).context("give an ant for avatar")?;
        return ant_avatar(api, base, human, args, name).await;
    }
    if command == "ant" && (words.is_empty() || words.first().is_some_and(|word| word == "list")) {
        let items = client(api, base, human).colony().await?;
        return output(ants_proto::api::Page { items, next_cursor: None });
    }
    if command == "ant" && words.first().is_some_and(|word| word == "orders") {
        let name = words.get(1).context("give an ant")?;
        return ant_orders(api, base, name, flag(args, "--json")).await;
    }
    let tail = if command == "machines" {
        "machines".into()
    } else if command == "ant" && words.get(1).is_some() {
        let name = id(&words[1]);
        if words.first().is_some_and(|v| v == "memories") {
            format!("ants/{name}/memories")
        } else if name == "moves" {
            "ants/moves?name=moves".into()
        } else {
            format!("ants/{name}")
        }
    } else {
        "ants".into()
    };
    output(call(api, request("GET", format!("{}{}", path(base, &tail), query(args)), None::<()>, None)?).await?)
}

async fn dispatch_misc(api: &HttpApi, base: &str, device: &Device, args: &[String], command: &str) -> Result<()> {
    let human = &device.human;
    match command {
        "dead" => {
            let words = words(args);
            let op = words.first().map_or("list", String::as_str);
            if op == "list" {
                anyhow::ensure!(words.len() <= 1, "dead list takes no sequence");
                return output(
                    call(api, request("GET", format!("{}{}", path(base, "dead"), query(args)), None::<()>, None)?)
                        .await?,
                );
            }
            anyhow::ensure!(matches!(op, "replay" | "drop"), "unsupported dead operation {op}");
            let target = words.get(1).context("give a dead message")?;
            let key = uuid::Uuid::now_v7().to_string();
            output(
                call(api, request("POST", path(base, &format!("dead/{}/{op}", id(target))), None::<()>, Some(&key))?)
                    .await?,
            )
        }
        "tools" => {
            let words = words(args);
            if words.first().is_none_or(|s| s == "list") {
                anyhow::ensure!(words.len() <= 1, "tools list takes no request");
                return tools_list(api, base, args).await;
            }
            let op = words[0].as_str();
            anyhow::ensure!(matches!(op, "show" | "decide" | "approve" | "reject"), "unsupported tools operation {op}");
            let target = words.get(1).context("give a tool request")?;
            let target = target.parse::<uuid::Uuid>()?.to_string();
            if op == "show" {
                anyhow::ensure!(words.len() == 2, "tools show takes only a request");
                return output(tool_request(api, base, &target).await?);
            }
            anyhow::ensure!(
                !flag(args, "--rule") && value(args, "--config").is_none(),
                "tools --rule needs local config and daemon reload; no public route exists"
            );
            if let Some(note) = value(args, "--note") {
                anyhow::ensure!(
                    op == "reject" && !note.trim().is_empty(),
                    "--note takes nonempty text on tools reject"
                );
            }
            let verdict = match op {
                "decide" => {
                    anyhow::ensure!(words.len() == 3, "tools decide takes a request and verdict");
                    let verdict = words.get(2).context("give allow-once, allow-always or reject")?.replace('-', "_");
                    serde_json::from_value(serde_json::Value::String(verdict))?
                }
                "approve" => {
                    anyhow::ensure!(
                        words.len() == 2,
                        "tools approve takes only a request; use --always to allow it for the session"
                    );
                    if flag(args, "--always") {
                        ants_proto::Verdict::AllowAlways
                    } else {
                        ants_proto::Verdict::AllowOnce
                    }
                }
                "reject" => {
                    anyhow::ensure!(words.len() == 2 && !flag(args, "--always"), "tools reject takes only a request");
                    ants_proto::Verdict::Reject
                }
                _ => unreachable!(),
            };
            let key = uuid::Uuid::now_v7().to_string();
            let body = ants_proto::api::Decision {
                id: target.clone(),
                decision: serde_json::json!({"request_id":target,"verdict":verdict}),
            };
            let result = call(
                api,
                request(
                    "POST",
                    path(base, &format!("tool-requests/{}/decision", id(&target))),
                    Some(body),
                    Some(&key),
                )?,
            )
            .await?;
            if let Some(note) = value(args, "--note")
                && let Err(error) = tool_note(api, base, device, &target, note).await
            {
                return Err(error.context("tool rejection succeeded, but sending its note failed"));
            }
            output(result)
        }
        "queue" | "cancel" | "withdraw" => queue(api, base, human, args, command).await,
        "remind" => reminders(api, base, human, args).await,
        "notify" => notify(api, base, human, args).await,
        "spend" => spend(api, base, args).await,
        "digest" => digest(api, base, device, args).await,
        "keys" => keys(api, base, human, args).await,
        "attachment" => attachment(api, base, device, args).await,
        _ => bail!("unknown command {command}"),
    }
}

async fn tool_note(api: &HttpApi, base: &str, device: &Device, target: &str, note: String) -> Result<()> {
    let human = &device.human;
    let request = tool_request(api, base, target).await?;
    let ant = request.get("ant").and_then(serde_json::Value::as_str).context("tool request has no ant")?;
    let thread = request.get("thread_id").and_then(serde_json::Value::as_str).context("tool request has no thread")?;
    let envelope = ants_proto::Envelope::on_thread(thread.parse()?, human.clone(), ant.parse()?, note);
    client(api, base, human)
        .http_write_message(WritableMessage::Envelope(Box::new(envelope.clone())), &envelope.id)
        .await?;
    Ok(())
}

async fn keys(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().map_or("list", String::as_str);
    anyhow::ensure!(op == "list", "unsupported keys operation {op}");
    let tail = format!("device-keys?human={human}");
    output(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?)
}

async fn spend(api: &HttpApi, base: &str, args: &[String]) -> Result<()> {
    let words = words(args);
    let tail = words.first().map_or_else(|| "spend".to_owned(), |ant| format!("spend/{}", id(ant)));
    let mut params = Vec::new();
    for (key, flag) in [("days", "--days"), ("thread", "--thread")] {
        if let Some(value) = value(args, flag) {
            params.push(format!("{key}={}", id(&value)));
        }
    }
    let suffix = if params.is_empty() { String::new() } else { format!("?{}", params.join("&")) };
    output(call(api, request("GET", path(base, &format!("{tail}{suffix}")), None::<()>, None)?).await?)
}

async fn digest(api: &HttpApi, base: &str, device: &Device, args: &[String]) -> Result<()> {
    let since = value(args, "--since").unwrap_or_else(|| "24h".to_owned());
    let hold = ants_proto::duration::parse(&since)?;
    let from = if hold.is_zero() {
        chrono::DateTime::<chrono::Utc>::UNIX_EPOCH
    } else {
        chrono::Utc::now().checked_sub_signed(chrono::Duration::from_std(hold)?).context("invalid digest time")?
    };
    let Some(reply) = digest_value(api, base, device, from, &since).await? else {
        println!("no entries since {} UTC", from.format("%Y-%m-%d %H:%M"));
        return Ok(());
    };
    if flag(args, "--json") {
        return output(reply);
    }
    let tokens = reply.summary.as_ref().and_then(|summary| summary.tokens).unwrap_or_default();
    println!(
        "digest of the threads with entries since {} UTC by {}, {tokens} tokens:\n{}",
        from.format("%Y-%m-%d %H:%M"),
        reply.from,
        ants_proto::lines(&reply.text)
    );
    Ok(())
}

pub(crate) async fn digest_value(
    api: &HttpApi,
    base: &str,
    device: &Device,
    from: chrono::DateTime<chrono::Utc>,
    since: &str,
) -> Result<Option<ants_proto::Envelope>> {
    let human = &device.human;
    let mut entries = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    loop {
        let mut params = vec!["limit=1000".to_owned(), format!("since={}", id(since))];
        if let Some(cursor) = &cursor {
            params.push(format!("cursor={}", id(cursor)));
        }
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(api, request("GET", path(base, &format!("messages/search?{}", params.join("&"))), None::<()>, None)?)
                .await?,
        )?;
        for entry in page.items {
            anyhow::ensure!(
                entry.get("seq").and_then(serde_json::Value::as_u64).is_some(),
                "digest entry has no stream sequence"
            );
            entries.push(entry);
        }
        let Some(next) = page.next_cursor else {
            break;
        };
        anyhow::ensure!(seen.insert(next.clone()), "digest history repeated a cursor");
        cursor = Some(next);
    }
    entries.sort_by_key(|entry| entry.get("seq").and_then(serde_json::Value::as_u64));
    let catch_up = entries
        .iter()
        .filter(|entry| entry.get("summary").is_some())
        .filter_map(|entry| entry.get("thread_id").and_then(serde_json::Value::as_str))
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    entries.retain(|entry| {
        entry.get("thread_id").and_then(serde_json::Value::as_str).is_some_and(|thread| !catch_up.contains(thread))
    });
    let Some(last) = entries.last() else {
        return Ok(None);
    };
    let upto = last.get("seq").and_then(serde_json::Value::as_u64).context("digest entry has no stream sequence")?;
    let mut text = Vec::new();
    let mut size = 0;
    for entry in entries.iter().rev() {
        let thread = entry.get("thread_id").and_then(serde_json::Value::as_str).unwrap_or_default();
        let from = entry.get("from").and_then(serde_json::Value::as_str).unwrap_or_default();
        let to = entry.get("to").and_then(serde_json::Value::as_str).unwrap_or_default();
        let at = entry.get("sent_at").and_then(serde_json::Value::as_str).unwrap_or_default();
        let kind = if entry.get("channel").is_some() {
            "post"
        } else if to.is_empty() {
            "note"
        } else {
            "message"
        };
        let value = entry.get("text").and_then(serde_json::Value::as_str).unwrap_or_default();
        let mut end = 1024.min(value.len());
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        let line = format!("{at} {kind} {from} on thread {thread}: {}\n", &value[..end]);
        if size + line.len() > 16 * 1024 {
            break;
        }
        size += line.len();
        text.push(line);
    }
    text.reverse();
    let ant = configured(None, "summary_ant", false)?.unwrap_or_else(|| "system-messenger".to_owned());
    let envelope = ants_proto::Envelope {
        summary: Some(ants_proto::SummaryRequest::since(from, ants_proto::LogSeq::of_stream(upto))),
        ..ants_proto::Envelope::new(human.clone(), ant.parse()?, text.concat()).with_owner(Some(human.clone()))
    };
    client(api, base, human)
        .http_write_message(WritableMessage::Envelope(Box::new(envelope.clone())), &envelope.id)
        .await?;
    let reply = wait_digest(api, base, device, &envelope).await?;
    Ok(Some(reply))
}

async fn wait_digest(
    api: &HttpApi,
    base: &str,
    device: &Device,
    envelope: &ants_proto::Envelope,
) -> Result<ants_proto::Envelope> {
    wait_for_reply_inner(api, base, device, &[], envelope, Some(envelope)).await?.context("digest has no reply")
}

async fn queue(api: &HttpApi, base: &str, human: &UserId, args: &[String], command: &str) -> Result<()> {
    let words = words(args);
    let ant = words.first().context("give an ant")?.parse()?;
    let op = if command == "queue" {
        let req = ants_proto::QueueRequest::new(ant, human.clone());
        (req.id.to_string(), ants_proto::api::QueueOperation::Queue(req))
    } else {
        let target = words.get(1).context("give a thread or message")?;
        let (thread, message) = if command == "withdraw" {
            if let Some(message) = words.get(2) {
                (target.parse()?, Some(message.parse()?))
            } else {
                let message = target.parse()?;
                let thread = if let Some(thread) = value(args, "--thread") {
                    thread.parse()?
                } else {
                    let stored = client(api, base, human).http_message(&message).await?.context("message not found")?;
                    match stored {
                        ants_proto::api::Message::Envelope(message) => message.thread_id,
                        ants_proto::api::Message::Channel(message) => message.thread_id,
                        ants_proto::api::Message::Notes(message) => message.thread_id,
                        _ => bail!("message has no thread; give --thread"),
                    }
                };
                (thread, Some(message))
            }
        } else {
            (target.parse()?, None)
        };
        let mut req = ants_proto::CancelRequest::new(ant, thread, human.clone());
        if let Some(message) = message {
            req = req.withdrawing(message);
        }
        (req.id.to_string(), ants_proto::api::QueueOperation::Cancel(req))
    };
    let answer = call(api, request("POST", path(base, "queue"), Some(op.1), Some(&op.0))?).await?;
    if command == "cancel" && answer.get("cancelled").and_then(serde_json::Value::as_bool) == Some(false) {
        bail!("no running prompt was cancelled");
    }
    if command == "withdraw" && answer.get("cancelled").and_then(serde_json::Value::as_bool) == Some(false) {
        bail!("message was not withdrawn: {}", safe_json(answer)?);
    }
    output(answer)
}

async fn attachment(api: &HttpApi, base: &str, device: &Device, args: &[String]) -> Result<()> {
    let words = words(args);
    anyhow::ensure!(words.first().is_some_and(|word| word == "get"), "attachment get HANDLE is required");
    let handle = words.get(1).context("give an attachment handle")?.parse::<ants_proto::AttachmentHandle>()?;
    let (reference, bytes) = attachment_value(api, base, device, &handle).await?;
    let output = value(args, "--output").map_or_else(|| PathBuf::from(&reference.name), PathBuf::from);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&output)
        .with_context(|| format!("opening {}", output.display()))?;
    file.write_all(&bytes)?;
    println!("{}", output.display());
    Ok(())
}

pub(crate) async fn attachment_value(
    api: &HttpApi,
    base: &str,
    device: &Device,
    handle: &ants_proto::AttachmentHandle,
) -> Result<(ants_proto::Attachment, Vec<u8>)> {
    use sha2::Digest as _;
    let tail = format!("attachments/{}?message={}", handle.id, id(&handle.message_subject()));
    let metadata = request("GET", path(base, &tail), None::<()>, None)?.header("Accept", "application/json");
    let reference: ants_proto::Attachment = serde_json::from_value(call(api, metadata).await?)?;
    reference.check()?;
    let download = request("GET", path(base, &tail), None::<()>, None)?.header("Accept", "application/octet-stream");
    let answer = api.call(download).await?;
    if answer.status >= 400 {
        return Err(answer.into_error().into());
    }
    anyhow::ensure!(u64::try_from(answer.body.len())? == reference.size, "attachment size does not match");
    anyhow::ensure!(
        data_encoding::HEXLOWER.encode(&sha2::Sha256::digest(&answer.body)) == reference.sha256,
        "attachment SHA-256 does not match"
    );
    let (reference, bytes) = if reference.name == ants_proto::SealedAttachment::STORED_NAME
        && reference.mime == ants_proto::Attachment::UNKNOWN_MIME
    {
        let (key, reference) = sealed::carrier(api, base, device, handle)
            .await?
            .context("no opened message carries this sealed attachment")?;
        let bytes = ants_client::sealed::open_attachment(&key, &reference, &answer.body).map_err(anyhow::Error::msg)?;
        (reference, bytes)
    } else {
        (reference, answer.body)
    };
    Ok((reference, bytes))
}

fn attachments(args: &[String]) -> Result<Vec<(ants_proto::Attachment, Vec<u8>)>> {
    use sha2::Digest as _;
    let mut attachments = Vec::new();
    for path in args.windows(2).filter(|pair| pair[0] == "--attach").map(|pair| Path::new(&pair[1])) {
        let bytes = std::fs::read(path)?;
        let name = path.file_name().and_then(|n| n.to_str()).context("attachment needs a UTF-8 file name")?;
        let digest = data_encoding::HEXLOWER.encode(&sha2::Sha256::digest(&bytes));
        let size = u64::try_from(bytes.len())?;
        attachments.push((ants_proto::Attachment::new(name, ants_proto::guess_mime(name), size, digest)?, bytes));
    }
    ants_proto::check_attachments(&attachments.iter().map(|(attachment, _)| attachment.clone()).collect::<Vec<_>>())?;
    Ok(attachments)
}

pub(crate) async fn revision_read<T: serde::de::DeserializeOwned>(
    api: &HttpApi,
    tail: &str,
) -> Result<(T, Option<String>)> {
    let answer = api.call(request("GET", tail.to_owned(), None::<()>, None)?).await?;
    if answer.status >= 400 {
        return Err(answer.into_error().into());
    }
    let rev = answer.header_value("etag").map(str::to_owned);
    Ok((serde_json::from_slice(&answer.body)?, rev))
}

pub(crate) async fn revision_write<T: Serialize>(
    api: &HttpApi,
    tail: &str,
    body: &T,
    revision: Option<String>,
) -> Result<serde_json::Value> {
    let key = uuid::Uuid::now_v7().to_string();
    let mut request = request("PUT", tail.to_owned(), Some(body), Some(&key))?;
    if let Some(rev) = revision {
        request = request.header("If-Match", rev);
    }
    call(api, request).await
}

async fn thread_change(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
    op: &str,
    target: &str,
    text: &[String],
) -> Result<()> {
    let human = &device.human;
    let thread: ants_proto::ThreadId = target.parse()?;
    if op == "tldr" {
        anyhow::ensure!(text.is_empty(), "thread tldr takes only a thread");
        return tldr(api, base, device, &thread, flag(args, "--new")).await;
    }
    if op == "title" {
        return thread_title(api, base, device, args, &thread, text).await;
    }
    if matches!(op, "mute" | "unmute") {
        return notify_thread(api, base, human, args, &thread, op).await;
    }
    if matches!(op, "done" | "undone") {
        let tail = path(base, &format!("thread-states/{human}/done?thread={}", id(target)));
        if op == "undone" {
            let answer = api.call(request("GET", tail.clone(), None::<()>, None)?).await?;
            if answer.status == 404 {
                return Ok(());
            }
            if answer.status >= 400 {
                return Err(answer.into_error().into());
            }
            let rev = answer.header_value("etag").map(str::to_owned);
            let mut req = request("DELETE", tail, None::<()>, Some(&uuid::Uuid::now_v7().to_string()))?;
            if let Some(rev) = rev {
                req = req.header("If-Match", rev);
            }
            let answer = api.call(req).await?;
            if answer.status >= 400 {
                return Err(answer.into_error().into());
            }
            return Ok(());
        }
        let after = latest_thread_seq(api, base, target).await?;
        let rev = match revision_read::<serde_json::Value>(api, &tail).await {
            Ok((_, rev)) => rev,
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 404)) =>
            {
                None
            }
            Err(error) => return Err(error),
        };
        return output(
            revision_write(api, &tail, &ants_proto::ThreadDone::new(thread, human.clone(), after), rev).await?,
        );
    }
    let tail = path(base, &format!("thread-states/{human}/marks"));
    for _ in 0..3 {
        let (mut marks, rev): (ants_proto::ThreadMarks, _) = revision_read(api, &tail).await?;
        let after =
            if op == "archive" { latest_thread_seq(api, base, target).await? } else { ants_proto::LogSeq::ZERO };
        match op {
            "pin" => {
                marks.pin(&thread);
            }
            "unpin" => {
                marks.unpin(&thread);
            }
            "archive" => {
                marks.archive(&thread, after);
            }
            "unarchive" => {
                marks.unarchive(&thread);
            }
            _ => unreachable!(),
        }
        match revision_write(api, &tail, &marks, rev).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return output(result?),
        }
    }
    bail!("thread marks changed repeatedly; try again")
}

const SUMMARY_ENTRIES_MAX: usize = 16 * 1024;
const SUMMARY_ENTRY_MAX: usize = 1024;
const SUMMARY_HISTORY_LIMIT: usize = 1000;

async fn tldr(api: &HttpApi, base: &str, device: &Device, thread: &ants_proto::ThreadId, new: bool) -> Result<()> {
    output(tldr_value(api, base, device, thread, new).await?)
}

pub(crate) async fn tldr_value(
    api: &HttpApi,
    base: &str,
    device: &Device,
    thread: &ants_proto::ThreadId,
    new: bool,
) -> Result<ants_proto::ThreadSummary> {
    let human = &device.human;
    let tail = path(base, &format!("threads/{}/summary", id(thread.as_str())));
    let entries = summary_history(api, base, thread).await?;
    let latest = entries.last().context(format!("no messages on thread {thread} to summarise"))?.seq;
    let (kept, mut rev) = read_summary(api, &tail).await?;
    if !new && let Some(kept) = kept.filter(|kept| kept.is_current(ants_proto::LogSeq::of_stream(latest))) {
        return Ok(kept);
    }
    let ant = configured(None, "summary_ant", false)?.unwrap_or_else(|| "system-messenger".to_owned()).parse()?;
    let summary = ants_proto::SummaryRequest::thread(thread.clone(), ants_proto::LogSeq::of_stream(latest));
    let envelope = ants_proto::Envelope {
        summary: Some(summary.clone()),
        ..ants_proto::Envelope::new(human.clone(), ant, summary_text(&entries)).with_owner(Some(human.clone()))
    };
    client(api, base, human)
        .http_write_message(WritableMessage::Envelope(Box::new(envelope.clone())), &envelope.id)
        .await?;
    let reply = wait_for_reply_inner(api, base, device, &[], &envelope, Some(&envelope))
        .await?
        .context("summary has no reply")?;
    let kept = ants_proto::ThreadSummary {
        thread_id: thread.clone(),
        text: reply.text.trim().to_owned(),
        by: reply.from,
        asker: human.clone(),
        at: reply.sent_at,
        upto: summary.upto,
        tokens: reply.summary.and_then(|summary| summary.tokens).unwrap_or_default(),
    };
    for _ in 0..3 {
        match revision_write(api, &tail, &kept, Some(rev.clone())).await {
            Ok(_) => return Ok(kept),
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                let (current, next) = read_summary(api, &tail).await?;
                if !new && let Some(current) = current.filter(|current| current.is_current(summary.upto)) {
                    return Ok(current);
                }
                if next == rev {
                    bail!("thread summary changed; try again: {error:#}");
                }
                rev = next;
            }
            Err(error) => return Err(error).context("storing the thread summary"),
        }
    }
    bail!("thread summary changed repeatedly; try again")
}

async fn read_summary(api: &HttpApi, tail: &str) -> Result<(Option<ants_proto::ThreadSummary>, String)> {
    let answer = api.call(request("GET", tail.to_owned(), None::<()>, None)?).await?;
    if answer.status >= 400 && answer.status != 404 {
        return Err(answer.into_error()).context("reading the thread summary");
    }
    let rev = summary_revision(&answer)?;
    if answer.status == 404 {
        return Ok((None, rev));
    }
    let summary: ants_proto::ThreadSummary = serde_json::from_slice(&answer.body)?;
    Ok((Some(summary), rev))
}

fn summary_revision(answer: &ants_client::api::HttpAnswer) -> Result<String> {
    answer.header_value("etag").context("thread summary response has no ETag").map(str::to_owned)
}

async fn summary_history(
    api: &HttpApi,
    base: &str,
    thread: &ants_proto::ThreadId,
) -> Result<Vec<ants_client::entry::Entry>> {
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    let mut entries = Vec::new();
    loop {
        let mut tail = format!("threads/{}/messages?limit={SUMMARY_HISTORY_LIMIT}", id(thread.as_str()));
        if let Some(cursor) = &cursor {
            tail.push_str("&after=");
            tail.push_str(&id(cursor));
        }
        let page: ants_proto::api::Page<serde_json::Value> =
            serde_json::from_value(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?)?;
        if page.items.is_empty() {
            break;
        }
        let count = page.items.len();
        for item in page.items {
            if let Some(entry) = summary_entry(item)? {
                entries.push(entry);
            }
        }
        if count < SUMMARY_HISTORY_LIMIT {
            break;
        }
        let Some(next) = page.next_cursor else { break };
        anyhow::ensure!(seen.insert(next.clone()), "thread summary history repeated a cursor");
        cursor = Some(next);
    }
    entries.sort_by_key(|entry| entry.seq);
    Ok(entries)
}

fn summary_entry(value: serde_json::Value) -> Result<Option<ants_client::entry::Entry>> {
    let seq =
        value.get("seq").and_then(serde_json::Value::as_u64).context("thread summary entry has no stream sequence")?;
    let stored_at = serde_json::from_value::<chrono::DateTime<chrono::Utc>>(
        value.get("stored_at").cloned().context("thread summary entry has no storage time")?,
    )?;
    let message: ants_proto::api::Message = serde_json::from_value(value)?;
    let subject = match &message {
        ants_proto::api::Message::Envelope(envelope) => envelope.subject(),
        ants_proto::api::Message::Channel(post) => post.subject(),
        ants_proto::api::Message::Notes(post) => post.subject(),
        ants_proto::api::Message::ApprovalRequest(request) => request.subject(),
        ants_proto::api::Message::Dead(dead) => ants_proto::subject::dead(&dead.ant),
        ants_proto::api::Message::Timeline(_)
        | ants_proto::api::Message::ApprovalDecision(_)
        | ants_proto::api::Message::Admin(_) => return Ok(None),
    };
    let entry = ants_client::parser::Parser::default().entry(seq, stored_at, &subject, &serde_json::to_vec(&message)?);
    Ok(entry.filter(|entry| entry.summary.is_none()))
}

fn summary_text(entries: &[ants_client::entry::Entry]) -> String {
    let mut lines = Vec::new();
    let mut size = 0;
    for entry in entries.iter().rev() {
        let line = format!(
            "{} {} {}: {}\n",
            entry.stored_at.format("%Y-%m-%d %H:%M:%S"),
            entry.kind.as_str(),
            entry.route(),
            summary_cut(&entry.text, SUMMARY_ENTRY_MAX)
        );
        if size + line.len() > SUMMARY_ENTRIES_MAX {
            break;
        }
        size += line.len();
        lines.push(line);
    }
    lines.reverse();
    lines.concat()
}

fn summary_cut(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_owned();
    }
    let mut end = max.saturating_sub('…'.len_utf8());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

async fn latest_thread_seq(api: &HttpApi, base: &str, target: &str) -> Result<ants_proto::LogSeq> {
    let tail = path(base, &format!("threads/{}/messages?limit=1", id(target)));
    let page: ants_proto::api::Page<serde_json::Value> =
        serde_json::from_value(call(api, request("GET", tail, None::<()>, None)?).await?)?;
    Ok(ants_proto::LogSeq::of_stream(
        page.items.iter().filter_map(|item| item.get("seq").and_then(serde_json::Value::as_u64)).max().unwrap_or(0),
    ))
}

async fn thread_title(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
    thread: &ants_proto::ThreadId,
    text: &[String],
) -> Result<()> {
    let human = &device.human;
    let tail = path(base, &format!("threads/{}/title", id(thread.as_str())));
    if text.is_empty() {
        if flag(args, "--remove") {
            let (_, rev) = revision_read::<serde_json::Value>(api, &tail).await?;
            let mut req = request("DELETE", tail, None::<()>, Some(&uuid::Uuid::now_v7().to_string()))?;
            if let Some(rev) = rev {
                req = req.header("If-Match", rev);
            }
            let answer = api.call(req).await?;
            if answer.status >= 400 {
                return Err(answer.into_error().into());
            }
            return Ok(());
        }
        let mut title = call(api, request("GET", tail, None::<()>, None)?).await?;
        sealed::read(api, base, device, &mut title).await?;
        return output(title);
    }
    let mut title = ants_proto::ThreadTitle::new(thread.clone(), &text.join(" "), human.clone())?;
    let mut cursor: Option<String> = None;
    let mut seen = BTreeSet::new();
    'messages: loop {
        let query = cursor.as_ref().map_or_else(String::new, |cursor| format!("?cursor={}", id(cursor)));
        let page: ants_proto::api::Page<serde_json::Value> = serde_json::from_value(
            call(
                api,
                request(
                    "GET",
                    path(base, &format!("threads/{}/messages{query}", id(thread.as_str()))),
                    None::<()>,
                    None,
                )?,
            )
            .await?,
        )?;
        for value in page.items {
            let Ok(envelope) = serde_json::from_value::<ants_proto::Envelope>(value) else { continue };
            if let Some((from, to)) = sealed::parties(api, base, &envelope).await? {
                let to = if from == *human {
                    &to
                } else if to == *human {
                    &from
                } else {
                    bail!("sealed thread title: not a party to this thread")
                };
                sealed::title(api, base, device, &mut title, to).await?;
                break 'messages;
            }
        }
        let Some(next) = page.next_cursor.filter(|next| seen.insert(next.clone())) else { break };
        cursor = Some(next);
    }
    let rev = match revision_read::<serde_json::Value>(api, &tail).await {
        Ok((_, rev)) => rev,
        Err(error)
            if error
                .downcast_ref::<ApiError>()
                .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 404)) =>
        {
            None
        }
        Err(error) => return Err(error),
    };
    output(revision_write(api, &tail, &title, rev).await?)
}

async fn team_change(api: &HttpApi, base: &str, human: &UserId, args: &[String], words: &[String]) -> Result<()> {
    let op = words[0].as_str();
    if op == "repair" {
        anyhow::ensure!(words.len() == 1, "team repair takes no team");
        return output(client(api, base, human).team_repair(flag(args, "--apply")).await?);
    }
    let name = words.get(1).context("give a team")?.parse::<UserId>()?;
    let mut ops = Vec::new();
    match op {
        "create" => {
            ops.push(ants_proto::TeamOp::CreateTeam {
                team: name.clone(),
                lead: value(args, "--lead").map(|v| v.parse()).transpose()?,
                description: value(args, "--description"),
                owner: value(args, "--owner").map(|v| v.parse()).transpose()?,
            });
            let mut members: Vec<UserId> =
                args.windows(2).filter(|p| p[0] == "--member").map(|p| p[1].parse()).collect::<Result<_, _>>()?;
            members.extend(words[2..].iter().map(|word| word.parse()).collect::<Result<Vec<_>, _>>()?);
            anyhow::ensure!(
                members.len() < ants_proto::MAX_TEAM_OPS,
                "team creation allows at most {} members",
                ants_proto::MAX_TEAM_OPS - 1
            );
            ops.extend(members.into_iter().map(|member| ants_proto::TeamOp::AddMember { member }));
        }
        "delete" => ops.push(ants_proto::TeamOp::DeleteTeam { team: name.clone() }),
        "set" => {
            if let Some(lead) = value(args, "--lead") {
                ops.push(ants_proto::TeamOp::SetLead { ant: lead.parse()? });
            }
            if flag(args, "--no-lead") {
                ops.push(ants_proto::TeamOp::ClearLead);
            }
            if let Some(description) = value(args, "--description") {
                ops.push(ants_proto::TeamOp::SetDescription { description });
            }
            if flag(args, "--no-description") {
                ops.push(ants_proto::TeamOp::ClearDescription);
            }
            if let Some(owner) = value(args, "--owner") {
                ops.push(ants_proto::TeamOp::SetOwner { owner: owner.parse()? });
            }
            if flag(args, "--no-owner") {
                ops.push(ants_proto::TeamOp::ClearOwner);
            }
        }
        "add" | "remove" => {
            let mut members = words[2..].to_vec();
            members.extend(args.windows(2).filter(|p| p[0] == "--member").map(|p| p[1].clone()));
            anyhow::ensure!(!members.is_empty(), "give a member");
            for member in members {
                let member = member.parse()?;
                ops.push(if op == "add" {
                    ants_proto::TeamOp::AddMember { member }
                } else {
                    ants_proto::TeamOp::RemoveMember { member }
                });
            }
        }
        _ => bail!("unsupported team operation {op}"),
    }
    anyhow::ensure!(!ops.is_empty(), "give a team change");
    let tail = path(base, "teams");
    for _ in 0..3 {
        let (directory, rev): (ants_proto::TeamDirectory, _) = revision_read(api, &tail).await?;
        let last = rev.and_then(|rev| rev.trim_matches('"').parse().ok()).context("team directory has no revision")?;
        let parent = if op == "delete" {
            directory.holder(&name).map_or_else(|| name.clone(), |team| team.team.clone())
        } else {
            name.clone()
        };
        let req = ants_proto::TeamAdminRequest::new(human.clone(), parent, ops.clone(), last);
        let key = req.id.to_string();
        let answer = api.call(request("POST", tail.clone(), Some(req), Some(&key))?).await?;
        if answer.status >= 400 {
            let problem = answer.problem()?;
            if let Some(ants_proto::api::Refusal::Team { reason }) =
                problem.as_ref().and_then(|problem| problem.refusal.as_ref())
            {
                bail!("{reason}");
            }
            return Err(answer.into_error().into());
        }
        let result: ants_proto::TeamAdminReply = serde_json::from_slice(&answer.body)?;
        match result.outcome {
            ants_proto::TeamAdminOutcome::Changed => continue,
            ants_proto::TeamAdminOutcome::Refused { refusal } => return Err(anyhow::Error::msg(refusal.to_string())),
            ants_proto::TeamAdminOutcome::Repair { .. } => bail!("unexpected team repair outcome"),
            ants_proto::TeamAdminOutcome::Applied { .. } => return output(result),
        }
    }
    bail!("team directory changed repeatedly; try again")
}

async fn channel_change(api: &HttpApi, base: &str, human: &UserId, args: &[String], words: &[String]) -> Result<()> {
    let op = words[0].as_str();
    let name: ants_proto::ChannelId = words.get(1).context("give a channel")?.trim_start_matches('#').parse()?;
    if op == "notify" {
        let level = words.get(2).map(|v| v.parse()).transpose().map_err(anyhow::Error::msg)?;
        return notify_channel(api, base, human, &name, level).await;
    }
    if !matches!(op, "create" | "set" | "add" | "remove" | "delete") {
        bail!("unsupported channel operation {op}");
    }
    let mut write = ants_proto::ChannelWrite::default();
    if matches!(op, "create" | "set") {
        if op == "create" {
            write.channel = Some(name.clone());
        }
        let members = args.windows(2).filter(|pair| pair[0] == "--member").map(|pair| pair[1].as_str());
        if op == "create" || members.clone().next().is_some() {
            write.members = Some(members.map(channel_user).collect::<Result<_>>()?);
        }
        if let Some(messenger) = value(args, "--messenger") {
            write.messenger = Some(Some(channel_user(&messenger)?));
        } else if flag(args, "--default-messenger") {
            write.messenger = Some(None);
        }
        if let Some(owner) = value(args, "--owner") {
            write.owner = Some(Some(channel_user(&owner)?));
        } else if flag(args, "--no-owner") {
            write.owner = Some(None);
        }
        if let Some(description) = value(args, "--description") {
            write.description = Some(Some(description));
        } else if flag(args, "--no-description") {
            write.description = Some(None);
        }
    } else if matches!(op, "add" | "remove") {
        let members = words[2..]
            .iter()
            .map(String::as_str)
            .chain(args.windows(2).filter(|pair| pair[0] == "--member").map(|pair| pair[1].as_str()))
            .map(channel_user)
            .collect::<Result<Vec<_>>>()?;
        anyhow::ensure!(!members.is_empty(), "give a channel member");
        if op == "add" {
            write.add = members;
        } else {
            write.remove = members;
        }
    }
    if op == "set" {
        anyhow::ensure!(!write.is_empty(), "give a channel change");
    }
    let tail =
        if op == "create" { path(base, "channels") } else { path(base, &format!("channels/{}", id(name.as_str()))) };
    let key = uuid::Uuid::now_v7().to_string();
    if op == "delete" {
        let answer = api.call(request("DELETE", tail, None::<()>, Some(&key))?).await?;
        if answer.status >= 400 {
            return Err(answer.into_error().into());
        }
        return Ok(());
    }
    let body = Some(write);
    let method = if op == "create" { "POST" } else { "PUT" };
    let mut request = request(method, tail, body, Some(&key))?;
    if op == "set" || op == "add" || op == "remove" {
        let (_, rev) = revision_read::<ants_proto::ChannelEntry>(api, &request.path).await?;
        if let Some(rev) = rev {
            request = request.header("If-Match", rev);
        }
    }
    output(call(api, request).await?)
}

fn channel_user(value: &str) -> Result<UserId> {
    let user: UserId = value.trim_start_matches('@').parse()?;
    anyhow::ensure!(user != UserId::channel_manager(), "{user} is the channel manager, not an ant");
    Ok(user)
}

async fn notify(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().map_or("status", String::as_str);
    let tail = path(base, &format!("notifications/{human}"));
    if matches!(op, "show" | "status") {
        return output(call(api, request("GET", tail, None::<()>, None)?).await?);
    }
    anyhow::ensure!(matches!(op, "snooze" | "resume"), "unsupported notify operation {op}");
    for _ in 0..3 {
        let (mut prefs, rev): (ants_proto::NotifyPrefs, _) = revision_read(api, &tail).await?;
        prefs.snoozed_until = if op == "snooze" {
            Some(notification_until(chrono::Utc::now(), words.get(1).context("give a duration")?)?)
        } else {
            None
        };
        match revision_write(api, &tail, &prefs, rev).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return output(result?),
        }
    }
    bail!("notification preferences changed repeatedly; try again")
}

async fn notify_channel(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    channel: &ants_proto::ChannelId,
    level: Option<ants_proto::ChannelNotify>,
) -> Result<()> {
    let tail = path(base, &format!("notifications/{human}"));
    for _ in 0..3 {
        let (mut prefs, rev): (ants_proto::NotifyPrefs, _) = revision_read(api, &tail).await?;
        if let Some(level) = level {
            prefs.set_channel(channel, level);
        } else {
            return output(serde_json::json!({"channel":channel,"human":human,"level":prefs.channel(channel)}));
        }
        match revision_write(api, &tail, &prefs, rev).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return output(result?),
        }
    }
    bail!("notification preferences changed repeatedly; try again")
}

async fn notify_thread(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    args: &[String],
    thread: &ants_proto::ThreadId,
    op: &str,
) -> Result<()> {
    let tail = path(base, &format!("notifications/{human}"));
    for _ in 0..3 {
        let (mut prefs, rev): (ants_proto::NotifyPrefs, _) = revision_read(api, &tail).await?;
        if op == "mute" {
            let words = words(args);
            let until = value(args, "--for").or_else(|| words.get(2).cloned()).unwrap_or_else(|| "30d".to_owned());
            prefs.muted.insert(thread.clone(), notification_until(chrono::Utc::now(), &until)?);
        } else {
            prefs.muted.remove(thread);
        }
        match revision_write(api, &tail, &prefs, rev).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return output(result?),
        }
    }
    bail!("notification preferences changed repeatedly; try again")
}

async fn reminders(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let tail = format!("thread-states/{human}/reminders");
    let words = words(args);
    if words.first().is_none_or(|w| w == "list") {
        return output(call(api, request("GET", path(base, &tail), None::<()>, None)?).await?);
    }
    let changes = if let Some(file) = value(args, "--file") {
        let changes: ants_proto::Reminders = serde_json::from_reader(std::fs::File::open(file)?)?;
        if words[0] == "clear" {
            for _ in 0..3 {
                let (mut current, rev): (ants_proto::Reminders, _) = revision_read(api, &path(base, &tail)).await?;
                for thread in changes.remind.keys() {
                    current.clear(thread);
                }
                match revision_write(api, &path(base, &tail), &current, rev).await {
                    Err(error)
                        if error
                            .downcast_ref::<ApiError>()
                            .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
                    {
                        continue;
                    }
                    result => return output(result?),
                }
            }
            bail!("reminders changed repeatedly; try again");
        }
        changes
    } else {
        let thread = words.get(1).context("give a thread or message")?;
        let (thread, message) = if let Ok(message) = thread.parse::<uuid::Uuid>()
            && let Some(stored) = client(api, base, human).http_message(&message).await?
        {
            let thread = match stored {
                ants_proto::api::Message::Envelope(value) => value.thread_id,
                ants_proto::api::Message::Channel(value) => value.thread_id,
                ants_proto::api::Message::Notes(value) => value.thread_id,
                _ => bail!("message has no thread"),
            };
            (thread, Some(message))
        } else {
            (thread.parse::<ants_proto::ThreadId>()?, None)
        };
        let mut changes = ants_proto::Reminders::default();
        if words[0] == "clear" {
            return clear_reminder(api, base, human, &thread).await;
        }
        let when = words.get(2).context("give when to remind")?;
        let at = chrono::Utc::now();
        let due = reminder_due(at, when)?;
        changes.remind(&thread, ants_proto::Reminder { at, due, message, note: words[3..].join(" "), pushed: false });
        changes
    };
    for _ in 0..3 {
        let answer = api.call(request("GET", path(base, &tail), None::<()>, None)?).await?;
        if answer.status >= 400 {
            return Err(answer.into_error().into());
        }
        let mut current: ants_proto::Reminders = serde_json::from_slice(&answer.body)?;
        for (thread, reminder) in &changes.remind {
            current.remind(thread, reminder.clone());
        }
        let key = uuid::Uuid::now_v7().to_string();
        let mut request = request("PUT", path(base, &tail), Some(current), Some(&key))?;
        if let Some(rev) = answer.header_value("etag") {
            request = request.header("If-Match", rev.to_owned());
        }
        match call(api, request).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return output(result?),
        }
    }
    bail!("reminders changed repeatedly; try again")
}

fn reminder_due(at: chrono::DateTime<chrono::Utc>, when: &str) -> Result<chrono::DateTime<chrono::Utc>> {
    use chrono::{Local, NaiveDateTime, NaiveTime};
    if when == "tomorrow" {
        let local = at.with_timezone(&Local);
        Ok((local.date_naive() + chrono::Duration::days(1))
            .and_hms_opt(9, 0, 0)
            .context("invalid time")?
            .and_local_timezone(Local)
            .earliest()
            .context("invalid local time")?
            .with_timezone(&chrono::Utc))
    } else if let Ok(date) = chrono::DateTime::parse_from_rfc3339(when) {
        Ok(date.with_timezone(&chrono::Utc))
    } else if let Ok(time) = NaiveTime::parse_from_str(when, "%H:%M") {
        let local = at.with_timezone(&Local);
        let today =
            local.date_naive().and_time(time).and_local_timezone(Local).earliest().context("invalid local time")?;
        let due = if today <= local {
            (local.date_naive() + chrono::Duration::days(1))
                .and_time(time)
                .and_local_timezone(Local)
                .earliest()
                .context("invalid local time")?
        } else {
            today
        };
        Ok(due.with_timezone(&chrono::Utc))
    } else if let Ok(date) = NaiveDateTime::parse_from_str(when, "%Y-%m-%dT%H:%M") {
        Ok(date.and_local_timezone(Local).earliest().context("invalid local time")?.with_timezone(&chrono::Utc))
    } else {
        Ok(at + chrono::Duration::from_std(duration(when)?)?)
    }
}

async fn clear_reminder(api: &HttpApi, base: &str, human: &UserId, thread: &ants_proto::ThreadId) -> Result<()> {
    let tail = path(base, &format!("thread-states/{human}/reminders"));
    for _ in 0..3 {
        let (mut reminders, rev): (ants_proto::Reminders, _) = revision_read(api, &tail).await?;
        reminders.clear(thread);
        match revision_write(api, &tail, &reminders, rev).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return output(result?),
        }
    }
    bail!("reminders changed repeatedly; try again")
}

async fn send(api: &HttpApi, base: &str, device: &Device, args: &[String], words: &[String]) -> Result<()> {
    let human = &device.human;
    let mut words = words.to_vec();
    let mut to =
        if words.first().is_some_and(|w| w.starts_with('@')) { Some(words.remove(0)[1..].parse()?) } else { None };
    let text = if let Some(file) = value(args, "--file") {
        if file == "-" {
            use std::io::Read as _;
            let mut text = String::new();
            std::io::stdin().read_to_string(&mut text)?;
            text
        } else {
            std::fs::read_to_string(file)?
        }
    } else {
        words.join(" ")
    };
    if text.trim().is_empty() {
        bail!("a message needs text");
    }
    if let Some(who) = &to {
        ants_client::sending::one_recipient(human, who, &text)?;
    }
    let mut thread = value(args, "--thread").map(|v| v.parse()).transpose()?;
    let mut reply_to = None;
    let mut sealed_reply = false;
    if let Some(message) = value(args, "--reply-to") {
        let (message_id, on, from, text, sealed) = reply_source(api, base, device, &message).await?;
        if thread.as_ref().is_some_and(|thread| thread != &on) {
            bail!("--thread must match --reply-to");
        }
        thread = Some(on);
        if to.is_none() && from != *human {
            to = Some(from.clone());
        }
        reply_to = Some(ants_client::sending::ReplyTo { id: message_id, quote: ants_proto::Quote::new(from, &text) });
        sealed_reply = sealed;
    }
    if flag(args, "--queue") && thread.is_none() {
        bail!("--queue requires --thread");
    }
    if to.as_ref() == Some(human) {
        bail!("sending to the same human is not supported");
    }
    let direct_human = if let Some(who) = &to { sealed::human(api, base, who).await? } else { false };
    if let Some(who) = &to
        && !direct_human
        && !flag(args, "--plaintext")
        && sealed::keyed(api, base, who).await?
    {
        bail!("{who} has device encryption keys but no human entry; `--plaintext` explicitly sends it in the clear");
    }
    let team = if let Some(who) = &mut to {
        if direct_human { None } else { check_recipient(api, base, who).await? }
    } else {
        None
    };
    if sealed_reply
        && (!direct_human || flag(args, "--plaintext"))
        && let Some(reply) = &mut reply_to
    {
        reply.quote = reply.quote.clone().withheld();
    }
    let mut attachments = attachments(args)?;
    let attachment_ids = attachments.iter().map(|(attachment, _)| attachment.id).collect::<Vec<_>>();
    let id = uuid::Uuid::now_v7();
    let thread = thread.unwrap_or_else(ants_proto::ThreadId::generate);
    let send = ants_client::sending::Send {
        id: Some(id),
        to,
        team,
        thread: Some(thread.clone()),
        text,
        reply_to,
        queue: flag(args, "--queue"),
    };
    let client = client(api, base, human);
    let sent = if direct_human && !flag(args, "--plaintext") {
        let to = send.to.clone().context("human recipient missing")?;
        let mut envelope = ants_client::sending::compose(human, to, send.clone())?;
        sealed::prepare(api, base, device, &mut envelope, &mut attachments).await?;
        send_prepared(&client, envelope, attachments, flag(args, "--json")).await?
    } else {
        send_envelope(&client, send, attachments, flag(args, "--json")).await?
    };
    if direct_human && flag(args, "--plaintext") && verified_device(base, human, &device.jwt)?.is_some() {
        sealed::publish(api, base, device).await?;
    }
    let envelope = sent.envelope;
    sent_output(&envelope, &attachment_ids, flag(args, "--json"))?;
    if flag(args, "--wait") || flag(args, "--follow") {
        return wait_for_reply(api, base, device, args, &envelope).await;
    }
    Ok(())
}

fn sent_output(envelope: &ants_proto::Envelope, attachments: &[uuid::Uuid], json: bool) -> Result<()> {
    if json {
        if envelope.sealed.is_some() && !attachments.is_empty() {
            let mut shown = serde_json::to_value(envelope)?;
            shown["attachment_handles"] = serde_json::to_value(
                attachments.iter().map(|id| envelope.attachment_handle(*id).to_string()).collect::<Vec<_>>(),
            )?;
            output(shown)
        } else {
            output(envelope)
        }
    } else {
        println!("thread {}", envelope.thread_id);
        println!("message {}", envelope.id);
        println!("to {}", envelope.to);
        for id in attachments {
            println!("attachment {}", envelope.attachment_handle(*id));
        }
        Ok(())
    }
}

async fn reply_source(
    api: &HttpApi,
    base: &str,
    device: &Device,
    message: &str,
) -> Result<(uuid::Uuid, ants_proto::ThreadId, UserId, String, bool)> {
    let message =
        client(api, base, &device.human).http_message(&message.parse()?).await?.context("message not found")?;
    Ok(match message {
        ants_proto::api::Message::Envelope(mut message) => {
            let sealed = message.sealed.is_some();
            if let Some(sealed) = &message.sealed {
                let opening = sealed::open(api, base, device, &message).await?;
                if let ants_client::sealed::Opening::Opened((_, body)) = &opening {
                    message.text = body.text.clone();
                } else {
                    bail!(
                        "cannot quote an unopened sealed message: {} ({})",
                        sealed::state_text(opening.state()),
                        sealed.device
                    );
                }
            }
            (message.id, message.thread_id, message.from, message.text, sealed)
        }
        ants_proto::api::Message::Channel(message) => {
            (message.id, message.thread_id, message.from, message.text, false)
        }
        ants_proto::api::Message::Notes(message) => (message.id, message.thread_id, message.from, message.text, false),
        _ => bail!("cannot reply to that kind of message"),
    })
}

async fn check_recipient(api: &HttpApi, base: &str, who: &mut UserId) -> Result<Option<UserId>> {
    let teams = api.call(request("GET", path(base, "teams"), None::<&()>, None)?).await?;
    if teams.status >= 400 {
        let problem = teams.problem()?;
        if !matches!(
            problem.as_ref().and_then(|problem| problem.refusal.as_ref()),
            Some(ants_proto::api::Refusal::Team { reason: ants_proto::TeamRefusal::NoDirectory })
        ) {
            return Err(teams.into_error().into());
        }
    } else {
        let directory: ants_proto::TeamDirectory = serde_json::from_slice(&teams.body)?;
        if directory.is_team(who) {
            let addressed = ants_client::sending::addressed(&directory, |_| false, who.clone())?;
            *who = addressed.to;
            return Ok(addressed.team);
        }
    }
    Ok(None)
}

async fn send_prepared(
    client: &ants_client::client::Client,
    envelope: ants_proto::Envelope,
    attachments: Vec<(ants_proto::Attachment, Vec<u8>)>,
    json: bool,
) -> Result<ants_client::client::Sent> {
    match client.http_send_envelope(envelope.clone(), attachments.clone()).await {
        Ok(envelope) => Ok(ants_client::client::Sent {
            envelope,
            unaddressed: None,
            ack: ants_client::requests::Ack { seq: 0, stream: String::new(), domain: None, duplicate: false },
            owner_unrecorded: None,
        }),
        Err(error) if matches!(&error.kind, ants_client::error::ErrorKind::Api(api) if retryable(api)) => {
            match client.http_send_envelope(envelope.clone(), attachments).await {
                Ok(envelope) => Ok(ants_client::client::Sent {
                    envelope,
                    unaddressed: None,
                    ack: ants_client::requests::Ack { seq: 0, stream: String::new(), domain: None, duplicate: false },
                    owner_unrecorded: None,
                }),
                Err(error) => {
                    if json {
                        output(
                            serde_json::json!({"thread":envelope.thread_id,"message":envelope.id,"outcome":"unknown"}),
                        )?;
                    } else {
                        println!("thread {}\nmessage {}", envelope.thread_id, envelope.id);
                    }
                    eprintln!(
                        "send outcome unknown; check thread {} for message {} before sending again",
                        envelope.thread_id, envelope.id
                    );
                    Err(error.into())
                }
            }
        }
        Err(error) => Err(error.into()),
    }
}

async fn send_envelope(
    client: &ants_client::client::Client,
    send: ants_client::sending::Send,
    attachments: Vec<(ants_proto::Attachment, Vec<u8>)>,
    json: bool,
) -> Result<ants_client::client::Sent> {
    match client.send_with_attachments(send.clone(), attachments.clone()).await {
        Ok(sent) => Ok(sent),
        Err(error) if matches!(&error.kind, ants_client::error::ErrorKind::Api(api) if retryable(api)) => {
            match client.send_with_attachments(send.clone(), attachments).await {
                Ok(sent) => Ok(sent),
                Err(error) => {
                    if json {
                        output(serde_json::json!({"thread":send.thread,"message":send.id,"outcome":"unknown"}))?;
                    } else {
                        println!(
                            "thread {}\nmessage {}",
                            send.thread.as_ref().context("send has no thread")?,
                            send.id.context("send has no id")?
                        );
                    }
                    eprintln!(
                        "send outcome unknown; check thread {} for message {} before sending again",
                        send.thread.context("send has no thread")?,
                        send.id.context("send has no id")?
                    );
                    Err(error.into())
                }
            }
        }
        Err(error) => Err(error.into()),
    }
}

async fn wait_for_reply(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
    envelope: &ants_proto::Envelope,
) -> Result<()> {
    wait_for_reply_inner(api, base, device, args, envelope, None).await?;
    Ok(())
}

async fn wait_for_reply_inner(
    api: &HttpApi,
    base: &str,
    device: &Device,
    args: &[String],
    envelope: &ants_proto::Envelope,
    summary: Option<&ants_proto::Envelope>,
) -> Result<Option<ants_proto::Envelope>> {
    let duration = value(args, "--timeout").as_deref().map(duration).transpose()?;
    let end = duration.map(|duration| tokio::time::Instant::now() + duration);
    let revision = reply_revision(api, base, envelope).await?;
    let scope = format!("thread:{}", envelope.thread_id);
    let stream = uuid::Uuid::new_v4().to_string();
    let mut cursor: Option<String> = None;
    let mut backoff = Duration::from_secs(1);
    let mut seen = BTreeSet::from([envelope.id.to_string()]);
    let mut summary_reply = None;
    loop {
        if end.is_some_and(|end| tokio::time::Instant::now() >= end) {
            wait_expired(args, &envelope.thread_id, &seen)?;
            return Ok(None);
        }
        let mut req = request(
            "GET",
            path(base, &format!("events?stream={}&scope={}", id(&stream), id(&scope))),
            None::<()>,
            None,
        )?;
        if let Some(token) = &cursor {
            req = req.header("Last-Event-ID", token.clone());
        }
        let mut events = match api.stream(req).await {
            Ok(events) => {
                backoff = Duration::from_secs(1);
                events
            }
            Err(ApiError::Problem(problem)) if problem.code == ants_proto::api::ErrorCode::InvalidCursor => {
                cursor = None;
                continue;
            }
            Err(ApiError::Problem(problem)) if problem.code == ants_proto::api::ErrorCode::Revoked => {
                bail!("access revoked: {}", problem.title)
            }
            Err(error) => {
                if !retryable(&error) {
                    return Err(error.into());
                }
                eprintln!("service offline; cached reads stale: {error}");
                let delay = retry_after(&error, jitter(backoff));
                let delay =
                    end.map_or(delay, |end| delay.min(end.saturating_duration_since(tokio::time::Instant::now())));
                tokio::time::sleep(delay).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        loop {
            let wait = end.map_or(Duration::from_secs(1), |end| {
                Duration::from_secs(1).min(end.saturating_duration_since(tokio::time::Instant::now()))
            });
            if wait.is_zero() {
                wait_expired(args, &envelope.thread_id, &seen)?;
                return Ok(None);
            }
            match events.next(Some(wait)).await {
                Ok(event) => {
                    if matches!(&event, Event::Api(event) if event.carries_id())
                        && let Some(token) = events.cursor()
                    {
                        cursor = Some(token.to_owned());
                    }
                    let entities = wait_entities(event, &mut cursor)?;
                    let mut wait =
                        ReplyWait { args, revision, seen: &mut seen, summary, summary_reply: &mut summary_reply };
                    if wait_replies(api, base, device, &mut wait, entities).await? {
                        return Ok(summary_reply);
                    }
                }
                Err(ApiError::TimedOut) => {
                    if end.is_some_and(|end| tokio::time::Instant::now() >= end) {
                        wait_expired(args, &envelope.thread_id, &seen)?;
                        return Ok(None);
                    }
                    if events.since_activity().is_some_and(|since| since >= Duration::from_secs(45)) {
                        break;
                    }
                }
                Err(ApiError::Closed) => break,
                Err(ApiError::Problem(problem)) if problem.code == ants_proto::api::ErrorCode::Revoked => {
                    bail!("access revoked: {}", problem.title)
                }
                Err(error) => {
                    if !retryable(&error) {
                        return Err(error.into());
                    }
                    eprintln!("service offline; cached reads stale: {error}");
                    break;
                }
            }
        }
        let delay = jitter(backoff);
        let delay = end.map_or(delay, |end| delay.min(end.saturating_duration_since(tokio::time::Instant::now())));
        tokio::time::sleep(delay).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

async fn reply_revision(api: &HttpApi, base: &str, envelope: &ants_proto::Envelope) -> Result<u64> {
    let answer = api
        .call(request("GET", path(base, &format!("messages/{}", id(&envelope.id.to_string()))), None::<()>, None)?)
        .await?;
    if answer.status >= 400 {
        return Err(answer.into_error().into());
    }
    Ok(answer.header_value("etag").context("sent message has no stream revision")?.parse()?)
}

fn wait_entities(event: Event, cursor: &mut Option<String>) -> Result<Vec<ants_proto::api::Entity>> {
    Ok(match event {
        Event::Api(ants_proto::api::Event::Snapshot(snapshot)) => snapshot.entities,
        Event::Api(ants_proto::api::Event::Change(change)) if change.op == ChangeOp::Put => {
            vec![ants_proto::api::Entity { kind: change.kind, key: change.key, rev: change.rev, body: change.body }]
        }
        Event::Api(ants_proto::api::Event::ResyncRequired(_)) => {
            *cursor = None;
            Vec::new()
        }
        Event::Api(ants_proto::api::Event::Revoked(revoked)) => bail!("access revoked: {}", revoked.reason),
        _ => Vec::new(),
    })
}

struct ReplyWait<'a> {
    args: &'a [String],
    revision: u64,
    seen: &'a mut BTreeSet<String>,
    summary: Option<&'a ants_proto::Envelope>,
    summary_reply: &'a mut Option<ants_proto::Envelope>,
}

async fn wait_replies(
    api: &HttpApi,
    base: &str,
    device: &Device,
    wait: &mut ReplyWait<'_>,
    entities: Vec<ants_proto::api::Entity>,
) -> Result<bool> {
    let human = &device.human;
    for entity in entities {
        if entity.kind != EntityKind::Message || entity.rev <= wait.revision || !wait.seen.insert(entity.key.clone()) {
            continue;
        }
        let Some(body) = &entity.body else { continue };
        if let Some(summary) = wait.summary {
            let Ok(reply) = ants_proto::Envelope::deserialize(body) else { continue };
            if reply.thread_id != summary.thread_id
                || reply.from != summary.to
                || reply.to != *human
                || reply.in_reply_to.is_some_and(|id| id != summary.id)
            {
                continue;
            }
            if verified_summary_reply(api, base, &entity, &reply).await?.is_none() {
                continue;
            }
            if reply.summary.is_none() {
                if let Err(error) = mark_reply(api, base, human, entity.rev).await {
                    eprintln!("reply received; marking it read failed: {error:#}");
                }
                bail!("{} answered with no summary: {}", reply.from, reply.text);
            }
            if matches!(summary.summary.as_ref().map(|summary| &summary.of), Some(ants_proto::SummaryOf::Thread(_)))
                && !matches!((&reply.summary, &summary.summary), (Some(reply), Some(request)) if reply.of == request.of && reply.upto == request.upto)
            {
                continue;
            }
            if let Err(error) = mark_reply(api, base, human, entity.rev).await {
                eprintln!("reply printed; marking it read failed: {error:#}");
            }
            *wait.summary_reply = Some(reply);
            return Ok(true);
        }
        if !reply_to_human(body, human) {
            continue;
        }
        let mut body = body.clone();
        sealed::read(api, base, device, &mut body).await?;
        output(&body)?;
        if let Err(error) = mark_reply(api, base, human, entity.rev).await {
            eprintln!("reply printed; marking it read failed: {error:#}");
        }
        if !flag(wait.args, "--follow") {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn verified_summary_reply(
    api: &HttpApi,
    base: &str,
    entity: &ants_proto::api::Entity,
    reply: &ants_proto::Envelope,
) -> Result<Option<ants_proto::Envelope>> {
    if entity.key != reply.id.to_string() {
        return Ok(None);
    }
    let answer = api
        .call(request("GET", path(base, &format!("messages/{}", id(&reply.id.to_string()))), None::<()>, None)?)
        .await?;
    if answer.status == 404 {
        return Ok(None);
    }
    if answer.status >= 400 {
        return Err(answer.into_error()).context("verifying the summary reply");
    }
    let revision = answer.header_value("etag").context("summary reply has no stream revision")?.parse::<u64>()?;
    if revision != entity.rev {
        return Ok(None);
    }
    let stored: ants_proto::Envelope = serde_json::from_slice(&answer.body)?;
    // The public message route checks the stored inbox subject; the SSE body alone can claim any sender.
    Ok((stored == *reply).then_some(stored))
}

fn reply_to_human(body: &serde_json::Value, human: &UserId) -> bool {
    body.get("from").and_then(serde_json::Value::as_str).is_some_and(|from| from != human.as_str())
        && body.get("to").and_then(serde_json::Value::as_str) == Some(human.as_str())
}

fn wait_expired(args: &[String], thread: &ants_proto::ThreadId, seen: &BTreeSet<String>) -> Result<()> {
    if flag(args, "--follow") && seen.len() > 1 {
        return Ok(());
    }
    bail!("no reply on thread {thread}")
}

pub(crate) async fn mark_reply(api: &HttpApi, base: &str, human: &UserId, seq: u64) -> Result<()> {
    let tail = format!("read-marks/{human}");
    for _ in 0..3 {
        let current = api.call(request("GET", path(base, &tail), None::<()>, None)?).await?;
        if current.status >= 400 {
            return Err(current.into_error().into());
        }
        let mut marker: ants_proto::ReadMarker = serde_json::from_slice(&current.body)?;
        let seq = ants_proto::LogSeq::of_stream(seq);
        if marker.is_read(seq) {
            return Ok(());
        }
        marker.mark(seq);
        match put_marker(api, base, human, marker, current.header_value("etag")).await {
            Err(error)
                if error
                    .downcast_ref::<ApiError>()
                    .is_some_and(|error| error.http_answer().is_some_and(|answer| answer.status == 409)) =>
            {
                continue;
            }
            result => return result,
        }
    }
    bail!("read marker changed repeatedly; try again")
}

async fn put_marker(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    marker: ants_proto::ReadMarker,
    revision: Option<&str>,
) -> Result<()> {
    let tail = format!("read-marks/{human}");
    let mut req = request("PUT", path(base, &tail), Some(marker), Some(&uuid::Uuid::now_v7().to_string()))?;
    if let Some(rev) = revision {
        req = req.header("If-Match", rev.to_owned());
    }
    call(api, req).await?;
    Ok(())
}

fn duration(value: &str) -> Result<Duration> {
    let mut remaining = value.trim();
    let mut seconds = 0u64;
    while !remaining.is_empty() {
        let at = remaining.find(|c: char| !c.is_ascii_digit()).unwrap_or(remaining.len());
        anyhow::ensure!(at > 0, "invalid duration");
        let number: u64 = remaining[..at].parse().context("invalid duration")?;
        remaining = &remaining[at..];
        let (factor, size) = match remaining.chars().next() {
            Some('s') => (1, 1),
            Some('m') => (60, 1),
            Some('h') => (3600, 1),
            Some('d') => (86400, 1),
            Some(unit) => bail!("invalid duration unit {unit}"),
            None => (1, 0),
        };
        seconds = seconds
            .checked_add(number.checked_mul(factor).context("duration too large")?)
            .context("duration too large")?;
        remaining = &remaining[size..];
    }
    anyhow::ensure!(!value.trim().is_empty(), "invalid duration");
    Ok(Duration::from_secs(seconds))
}

async fn task(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let op = words.first().map_or("list", String::as_str);
    match op {
        "show" => {
            let task = words.get(1).context("give a task")?.parse()?;
            let history = client(api, base, human).task(&task).await?.context("task not found")?;
            let evidence = reported_evidence(api, base, human, None, Some(&task)).await?;
            output(with_evidence(history, &evidence)?)
        }
        "history" => task_history(api, base, human, args).await,
        "why" => {
            let task = words.get(1).context("give a task")?.parse()?;
            let why = client(api, base, human).task_why(&task).await?;
            let evidence = reported_evidence(api, base, human, None, Some(&task)).await?;
            output(with_evidence(why, &evidence)?)
        }
        "list" | "ready" => task_list(api, base, human, args, op == "ready").await,
        "add-reference" | "remove-reference" | "add-dependency" | "remove-dependency" | "defer" | "undefer"
        | "accept" | "reopen" | "note" | "supply-input" | "handoff" | "hold" | "resume" | "abandon" => {
            crate::remaining::task(api, base, human, args).await
        }
        "create" => {
            let board = value(args, "--board").context("--board is required")?;
            let title = value(args, "--title")
                .or_else(|| (!words[1..].is_empty()).then(|| words[1..].join(" ")))
                .context("--title is required")?;
            let mut draft =
                TaskDraft::new(title, value(args, "--priority").map(|v| v.parse()).transpose()?.unwrap_or(2));
            draft.body = value(args, "--body").unwrap_or_default();
            draft.acceptance = value(args, "--acceptance").unwrap_or_default();
            if let Some(kind) = value(args, "--kind") {
                draft.kind = serde_json::from_value(serde_json::Value::String(kind))?;
            }
            if let Some(area) = value(args, "--area") {
                draft.area = Some(area);
            }
            if let Some(who) = value(args, "--assignee") {
                draft.assignee = Some(assignee(&who)?);
            }
            let parent = value(args, "--parent").map(|v| v.parse()).transpose()?;
            let req = TaskRequest::new(
                &ants_proto::Requester::Human(human.clone()),
                TaskOp::Create { board: board.parse()?, parent, draft },
            );
            return task_outcome(client(api, base, human).ask_task(&req).await?);
        }
        "close" | "update" | "assign" => {
            let task = words.get(1).context("give a task")?.parse()?;
            let change = match op {
                "close" => ants_proto::TaskChange::Closed {
                    resolution: if flag(args, "--failed") {
                        ants_proto::Resolution::Failed
                    } else {
                        ants_proto::Resolution::Done
                    },
                    reason: value(args, "--reason").context("--reason is required")?,
                    verdict: value(args, "--verdict")
                        .map(|v| serde_json::from_value(serde_json::Value::String(v)))
                        .transpose()?,
                    duplicate: Default::default(),
                },
                "assign" => ants_proto::TaskChange::Assigned {
                    to: if flag(args, "--no-assignee") {
                        None
                    } else {
                        value(args, "--assignee").or_else(|| words.get(2).cloned()).map(|v| assignee(&v)).transpose()?
                    },
                    recoverable: flag(args, "--recoverable"),
                },
                _ => {
                    if ["--priority", "--area", "--assignee"].iter().any(|name| value(args, name).is_some()) {
                        return crate::remaining::task(api, base, human, args).await;
                    }
                    let (title, body, acceptance) =
                        (value(args, "--title"), value(args, "--body"), value(args, "--acceptance"));
                    let kind = value(args, "--kind")
                        .map(|v| serde_json::from_value(serde_json::Value::String(v)))
                        .transpose()?;
                    let no_trail = if flag(args, "--no-trail") {
                        Some(true)
                    } else if flag(args, "--trail") {
                        Some(false)
                    } else {
                        None
                    };
                    if title.is_none() && body.is_none() && acceptance.is_none() && kind.is_none() && no_trail.is_none()
                    {
                        bail!("give --title, --body, --acceptance, --kind or --no-trail");
                    }
                    ants_proto::TaskChange::Edited { title, body, acceptance, kind, no_trail }
                }
            };
            let req = TaskRequest::new(&ants_proto::Requester::Human(human.clone()), TaskOp::Change { task, change });
            return task_outcome(client(api, base, human).ask_task(&req).await?);
        }
        _ => bail!("unsupported task operation {op}"),
    }
}

async fn task_history(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let task = words(args).get(1).context("give a task")?.parse()?;
    let Some(history) = client(api, base, human).task(&task).await? else {
        bail!("no task {task}: `ants task list` lists the tasks");
    };
    for line in ants_client::tasks::history_lines(&history, flag(args, "--json"))? {
        println!("{line}");
    }
    Ok(())
}

#[derive(Serialize)]
pub(crate) struct ReviewEvidence {
    reviews: Option<Vec<ants_proto::ReviewBlocker>>,
    #[serde(flatten)]
    pub(crate) blockers: ants_client::blockers::Blockers,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) review_error: Option<String>,
}

async fn reported_evidence(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    board: Option<&ants_proto::BoardPrefix>,
    task: Option<&ants_proto::TaskId>,
) -> Result<ReviewEvidence> {
    let evidence = review_evidence(api, base, human, board, task).await?;
    if let Some(error) = &evidence.review_error {
        eprintln!("missing-review evidence could not be read: {error}");
    }
    Ok(evidence)
}

pub(crate) fn with_evidence(value: impl Serialize, evidence: &ReviewEvidence) -> Result<serde_json::Value> {
    let mut value = serde_json::to_value(value)?;
    let fields = value.as_object_mut().context("expected an object for review evidence")?;
    fields.extend(serde_json::to_value(evidence)?.as_object().context("expected review evidence fields")?.clone());
    Ok(value)
}

pub(crate) async fn review_evidence(
    api: &HttpApi,
    base: &str,
    human: &UserId,
    board: Option<&ants_proto::BoardPrefix>,
    task: Option<&ants_proto::TaskId>,
) -> Result<ReviewEvidence> {
    use ants_client::blockers::{BlockerKind, Blockers, UnknownDetector, UnknownReason};
    use ants_client::client::milestones::ReadOutcome;
    let client = client(api, base, human);
    let mut blockers = Blockers::default();
    let (reviews, error) = match client.review_blockers(board, task).await {
        Ok(ReadOutcome::Ok(reviews)) => (Some(reviews), None),
        Ok(ReadOutcome::Denied(denial)) => (None, Some(denial.to_string())),
        Err(error) => (None, Some(format!("{error:#}"))),
    };
    if let Some(error) = &error {
        blockers.unknown_detectors.push(UnknownDetector {
            kind: BlockerKind::MissingReview,
            reason: UnknownReason::SourceReadFailed,
            board: board.cloned().or_else(|| task.map(ants_proto::TaskId::board)),
            detail: format!("missing-review evidence could not be read: {error}"),
        });
    }
    if let Some(reviews) = &reviews
        && !reviews.is_empty()
    {
        let mut boards = Vec::new();
        let mut tasks = Vec::new();
        let mut failures = BTreeSet::new();
        for board in reviews.iter().map(|review| review.task.board()).collect::<BTreeSet<_>>() {
            let board_route = path(base, &format!("boards/{}", id(board.as_str())));
            match call(api, request("GET", board_route, None::<()>, None)?).await {
                Ok(value) => match serde_json::from_value::<ants_proto::Board>(value) {
                    Ok(board) => boards.push(board),
                    Err(error) => {
                        failures.insert(format!("board {board}: {error}"));
                    }
                },
                Err(error) => {
                    failures.insert(format!("board {board}: {error:#}"));
                }
            }
            for review in reviews.iter().filter(|review| review.task.board() == board) {
                match client.task(&review.task).await {
                    Ok(Some(history)) => tasks.push(history.task),
                    Ok(None) => {
                        failures.insert(format!("task {}: not found", review.task));
                    }
                    Err(error) => {
                        failures.insert(format!("task {}: {error:#}", review.task));
                    }
                }
            }
        }
        let set = ants_proto::TaskSet::new(tasks);
        let (directory, directory_error) = match client.teams().await {
            Ok(directory) => (Some(directory.directory), None),
            Err(error) => (None, Some(format!("{error:#}"))),
        };
        let sources = ants_client::blockers::Sources {
            boards: &boards,
            set: &set,
            unreadable_boards: &[],
            histories: &BTreeMap::new(),
            directory: directory.as_ref(),
            colony: None,
            queue: &[],
            failed_holders: &BTreeSet::new(),
            policy: None,
            policy_error: None,
            forge: ants_client::blockers::Forge::None,
            reviews: Some(reviews),
            now: chrono::Utc::now(),
            clock: ants_client::blockers::Clock::Server,
        };
        let found = ants_client::blockers::derive(&sources);
        blockers.blockers = found.blockers.into_iter().filter(|b| b.kind == BlockerKind::MissingReview).collect();
        blockers.unknown_detectors.extend(
            found
                .unknown_detectors
                .into_iter()
                .filter(|u| {
                    matches!(u.kind, BlockerKind::MissingReview | BlockerKind::WaitCycle | BlockerKind::UnservedWorker)
                })
                .map(|mut unknown| {
                    if let Some(error) = &directory_error
                        && matches!(unknown.kind, BlockerKind::WaitCycle | BlockerKind::UnservedWorker)
                    {
                        let _ = write!(unknown.detail, ": {error}");
                    }
                    unknown
                }),
        );
        for failure in failures {
            blockers.unknown_detectors.push(UnknownDetector {
                kind: BlockerKind::MissingReview,
                reason: UnknownReason::SourceReadFailed,
                board: board.cloned().or_else(|| task.map(ants_proto::TaskId::board)),
                detail: format!("missing-review blocker context could not be read: {failure}"),
            });
        }
    }
    Ok(ReviewEvidence { reviews, blockers, review_error: error })
}

pub(crate) fn task_outcome(outcome: Option<ants_proto::TaskOutcome>) -> Result<()> {
    use ants_proto::TaskOutcome;
    match outcome {
        Some(TaskOutcome::Refused { refusal }) => bail!("{refusal}"),
        Some(TaskOutcome::Changed { task }) => bail!("task {task} changed; read it again"),
        Some(TaskOutcome::MilestoneChanged { milestone }) => bail!("milestone {milestone} changed; read it again"),
        Some(TaskOutcome::FocusChanged { board }) => bail!("board {board} focus changed; read it again"),
        Some(outcome) => output(outcome),
        None => bail!("no task keeper answer: run ants doctor"),
    }
}

async fn task_list(api: &HttpApi, base: &str, human: &UserId, args: &[String], ready: bool) -> Result<()> {
    let client = client(api, base, human);
    let board = value(args, "--board");
    let mut page = if let Some(board) = &board {
        client.board_tasks(&board.parse()?).await?
    } else {
        let mut page = ants_client::tasks::BoardTasks::default();
        for board in client.boards().await? {
            let mut tasks = client.board_tasks(&board.prefix).await?;
            page.tasks.append(&mut tasks.tasks);
            page.unreadable.append(&mut tasks.unreadable);
        }
        page
    };
    if ready || !flag(args, "--all") {
        let mut tasks = page.tasks.iter().map(|stored| stored.task.clone()).collect::<Vec<_>>();
        if ready && board.is_some() {
            for other in client.boards().await? {
                if board.as_deref() == Some(other.prefix.as_str()) {
                    continue;
                }
                tasks.extend(client.board_tasks(&other.prefix).await?.tasks.into_iter().map(|stored| stored.task));
            }
        }
        let set = ants_proto::TaskSet::new(tasks);
        let now = chrono::Utc::now();
        let selected = if ready {
            set.ready(now).into_iter().map(|task| task.id.clone()).collect::<Vec<_>>()
        } else {
            let state = value(args, "--state");
            set.tasks()
                .filter(|task| state.as_ref().map_or(!task.state.is_closed(), |state| task.state.as_str() == state))
                .map(|task| task.id.clone())
                .collect()
        };
        page.tasks.retain(|stored| selected.contains(&stored.task.id));
        if ready {
            page.tasks.sort_by_key(|stored| selected.iter().position(|id| id == &stored.task.id));
        }
    }
    output(page)
}

pub(crate) fn assignee(value: &str) -> Result<ants_proto::Assignee> {
    if let Some(value) = value.strip_prefix("team:") {
        return Ok(ants_proto::Assignee::Team { team: value.parse()? });
    }
    if let Some(value) = value.strip_prefix("human:") {
        return Ok(ants_proto::Assignee::Human { human: value.parse()? });
    }
    Ok(ants_proto::Assignee::Ant { ant: value.strip_prefix("ant:").unwrap_or(value).parse()? })
}

async fn trail(api: &HttpApi, base: &str, human: &UserId, args: &[String]) -> Result<()> {
    let words = words(args);
    let (op, target) = (words.first().map_or("list", String::as_str), words.get(1).map(String::as_str));
    if matches!(op, "save" | "start" | "rm" | "map" | "credit" | "place" | "rate" | "ratings")
        || op == "tips" && (value(args, "--retire").is_some() || value(args, "--tip").is_some())
        || op == "run"
            && (target.is_none()
                || value(args, "--file").is_some()
                || value(args, "--goal").is_some()
                || target.is_some_and(|v| uuid::Uuid::try_parse(v).is_err() && !crate::remaining::trail_run_prefix(v)))
    {
        return crate::remaining::trail(api, base, human, args).await;
    }
    if op == "show" || op == "run" && target.is_some_and(crate::remaining::trail_run_prefix) {
        if !crate::remaining::trail_read(api, base, target.context("give a trail or run")?, op == "run").await? {
            return Ok(());
        }
        return crate::remaining::trail(api, base, human, args).await;
    }
    let (method, tail) = match op {
        "list" => ("GET", "trails".into()),
        "tips" => ("GET", format!("trails/{}/tips", id(target.context("give a trail")?))),
        "runs" => ("GET", "trail-runs".into()),
        "stop" | "resume" => ("POST", format!("trail-runs/{}/{op}", id(target.context("give a run")?))),
        "run" => {
            crate::remaining::trail_read(api, base, target.context("give a run")?, false).await?;
            return Ok(());
        }
        _ => bail!("unsupported trail operation {op}"),
    };
    let body = if method == "POST" {
        let run = target.context("give a run")?.parse()?;
        let ant = {
            let result = call(
                api,
                request(
                    "GET",
                    path(base, &format!("trail-runs/{}", id(target.context("give a run")?))),
                    None::<()>,
                    None,
                )?,
            )
            .await?;
            result.get("conductor").and_then(serde_json::Value::as_str).context("run has no conductor")?.parse()?
        };
        let action = if op == "stop" {
            ants_proto::TrailAction::Stop { run }
        } else {
            ants_proto::TrailAction::Resume { run, limits: None }
        };
        Some(trail_request(&ant, human, action))
    } else {
        None
    };
    let key = body.as_ref().map(|v| v.id.to_string());
    let selectors = if op == "tips" {
        let mut selectors = query(args);
        if let Some(value) = value(args, "--key") {
            selectors.push_str(if selectors.is_empty() { "?" } else { "&" });
            selectors.push_str("key=");
            selectors.push_str(&id(&value));
        }
        if flag(args, "--all") {
            selectors.push_str(if selectors.is_empty() { "?" } else { "&" });
            selectors.push_str("all=true");
        }
        selectors
    } else {
        query(args)
    };
    output(call(api, request(method, format!("{}{}", path(base, &tail), selectors), body, key.as_deref())?).await?)
}

#[derive(Default)]
struct StreamState {
    seen: BTreeSet<(String, String, u64)>,
    revisions: BTreeMap<(String, String), u64>,
    state: BTreeMap<(String, String), serde_json::Value>,
    scopes: BTreeMap<String, BTreeSet<(String, String)>>,
    cursor: Option<String>,
    stale: bool,
    changed: Vec<serde_json::Value>,
}

pub(crate) fn retry_after(error: &ApiError, fallback: Duration) -> Duration {
    let Some(value) = error.http_answer().and_then(|answer| answer.header_value("retry-after")) else {
        return fallback;
    };
    stream_retry_header(value, chrono::Utc::now()).unwrap_or(fallback)
}

fn retryable(error: &ApiError) -> bool {
    match error {
        ApiError::Problem(problem) => {
            matches!(problem.code, ants_proto::api::ErrorCode::RateLimited | ants_proto::api::ErrorCode::Unavailable)
        }

        ApiError::Http(answer) => answer.status == 429 || answer.status >= 500,
        ApiError::NotPermitted(_) => false,
        ApiError::Other(message) => message.starts_with("transport: "),
        ApiError::NoResponders | ApiError::TimedOut | ApiError::Closed => true,
    }
}

fn jitter(backoff: Duration) -> Duration {
    let millis = u64::try_from(backoff.as_millis().div_ceil(2)).unwrap_or(u64::MAX);
    let extra = uuid::Uuid::new_v4().as_u128() % u128::from(millis.max(1));
    Duration::from_millis(millis.saturating_add(u64::try_from(extra).unwrap_or_default()))
}

fn stream_retry_header(value: &str, now: chrono::DateTime<chrono::Utc>) -> Option<Duration> {
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    chrono::DateTime::parse_from_rfc2822(value)
        .ok()
        .map(|date| date.signed_duration_since(now).to_std().unwrap_or_default())
}

impl StreamState {
    fn reset(&mut self) {
        *self = Self::default();
    }

    fn clear(&mut self, scope: &str) {
        if let Some(keys) = self.scopes.remove(scope) {
            for key in keys {
                if !self.scopes.values().any(|keys| keys.contains(&key)) {
                    self.state.remove(&key);
                    self.seen.retain(|(kind, id, _)| (kind.clone(), id.clone()) != key);
                    self.revisions.remove(&key);
                }
            }
        }
    }

    fn take(&mut self, event: Event) -> bool {
        self.changed.clear();
        let Event::Api(event) = event else { return false };
        match event {
            ants_proto::api::Event::Snapshot(snapshot) => {
                if snapshot.part == 0 {
                    self.clear(snapshot.scope.as_str());
                }
                for entity in snapshot.entities {
                    let kind = kind(entity.kind);
                    self.scopes
                        .entry(snapshot.scope.to_string())
                        .or_default()
                        .insert((kind.clone(), entity.key.clone()));
                    if self.seen.insert((kind.clone(), entity.key.clone(), entity.rev))
                        && self.revisions.get(&(kind.clone(), entity.key.clone())).is_none_or(|old| *old < entity.rev)
                        && let Some(body) = entity.body
                    {
                        self.revisions.insert((kind.clone(), entity.key.clone()), entity.rev);
                        self.state.insert((kind, entity.key), body.clone());
                        self.changed.push(body);
                    }
                }
            }
            ants_proto::api::Event::Change(change) => {
                let kind = kind(change.kind);
                self.scopes.entry(change.scope.to_string()).or_default().insert((kind.clone(), change.key.clone()));
                if self.seen.insert((kind.clone(), change.key.clone(), change.rev))
                    && self.revisions.get(&(kind.clone(), change.key.clone())).is_none_or(|old| *old < change.rev)
                {
                    self.revisions.insert((kind.clone(), change.key.clone()), change.rev);
                    if change.op == ChangeOp::Delete {
                        let key = (kind.clone(), change.key.clone());
                        if self.state.remove(&key).is_some() {
                            self.changed.push(serde_json::json!({"kind":kind,"key":change.key,"op":"delete"}));
                        }
                    } else if let Some(body) = change.body {
                        self.state.insert((kind, change.key), body.clone());
                        self.changed.push(body);
                    }
                }
            }
            ants_proto::api::Event::ResyncRequired(reset) => {
                self.clear(reset.scope.as_str());
                self.cursor = None;
                eprintln!("resync required: {} ({:?})", reset.scope, reset.reason);
            }
            ants_proto::api::Event::Revoked(revoked) => {
                eprintln!("access revoked: {}", revoked.reason);
                return true;
            }
            ants_proto::api::Event::Status(status) => {
                self.changed.push(serde_json::to_value(status).expect("status event serializes"));
            }
            ants_proto::api::Event::Presence(presence) => {
                self.changed.push(serde_json::to_value(presence).expect("presence event serializes"));
            }
        }
        false
    }
}

fn kind(kind: EntityKind) -> String {
    serde_json::to_value(kind).unwrap().as_str().unwrap().to_owned()
}

fn scopes(args: &[String], human: &UserId, command: &str) -> Vec<String> {
    let mut scopes = args
        .iter()
        .enumerate()
        .filter_map(|(index, v)| {
            v.strip_prefix("--scope=")
                .map(str::to_owned)
                .or_else(|| (v == "--scope").then(|| args.get(index + 1).cloned()).flatten())
        })
        .collect::<Vec<_>>();
    if scopes.is_empty() {
        if command == "watch" {
            if let Some(thread) = words(args).first() {
                scopes.push(format!("thread:{thread}"));
            }
            scopes.push("status".into());
        } else {
            scopes.push(format!("home:{human}"));
            scopes.push(format!("inbox:{human}"));
            if command == "chat" {
                scopes.push("messages".into());
            }
        }
    }
    scopes
}

async fn stream(api: &HttpApi, base: &str, human: &UserId, args: &[String], command: &str) -> Result<()> {
    stream_with(api, base, human, args, command, &mut |value| output(value)).await
}

pub(crate) async fn stream_with(
    api: &dyn Api,
    base: &str,
    human: &UserId,
    args: &[String],
    command: &str,
    emit: &mut impl FnMut(&serde_json::Value) -> Result<()>,
) -> Result<()> {
    let scopes = scopes(args, human, command);
    let stream = value(args, "--stream").unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let mut state = StreamState::default();
    let (mut backoff, mut completed) = (Duration::from_secs(1), BTreeSet::new());
    loop {
        let mut retry = jitter(backoff);
        let req = stream_request(base, &stream, &scopes, state.cursor.as_deref())?;
        let mut events: Box<dyn Events> = match api.stream(req).await {
            Ok(events) => events,
            Err(ApiError::Problem(problem)) if problem.code == ants_proto::api::ErrorCode::InvalidCursor => {
                state.reset();
                completed.clear();
                continue;
            }
            Err(ApiError::Problem(problem)) if problem.code == ants_proto::api::ErrorCode::Revoked => {
                bail!("access revoked: {}", problem.title)
            }
            Err(error) => {
                if !retryable(&error) {
                    return Err(error.into());
                }
                state.stale = true;
                eprintln!("service offline; cached reads stale: {error}");
                retry = retry_after(&error, jitter(backoff));
                tokio::time::sleep(retry).await;
                backoff = (backoff * 2).min(Duration::from_secs(60));
                continue;
            }
        };
        state.stale = false;
        backoff = Duration::from_secs(1);
        loop {
            match events.next(Some(Duration::from_secs(1))).await {
                Ok(event) => {
                    let finished = stream_snapshot(&event, &mut completed);
                    if matches!(&event, Event::Api(event) if event.carries_id())
                        && let Some(cursor) = events.cursor()
                    {
                        state.cursor = Some(cursor.to_owned());
                    }
                    if state.take(event) {
                        bail!("access revoked");
                    }
                    if command == "status" {
                        if finished && scopes.iter().all(|scope| completed.contains(scope)) {
                            emit(&serde_json::to_value(&state.state)?)?;
                            return Ok(());
                        }
                    } else {
                        for value in &state.changed {
                            emit(value)?;
                        }
                    }
                }
                Err(ApiError::TimedOut) => {
                    if events.since_activity().is_some_and(|since| since >= Duration::from_secs(45)) {
                        break;
                    }
                }
                Err(ApiError::Closed) => break,
                Err(ApiError::Problem(problem)) if problem.code == ants_proto::api::ErrorCode::Revoked => {
                    bail!("access revoked: {}", problem.title)
                }
                Err(error) => {
                    if !retryable(&error) {
                        return Err(error.into());
                    }
                    state.stale = true;
                    eprintln!("service offline; cached reads stale: {error}");
                    retry = retry_after(&error, jitter(backoff));
                    break;
                }
            }
        }
        if command == "status" && !state.stale {
            return Ok(());
        }
        if !state.stale {
            state.stale = true;
            eprintln!("service offline; cached reads stale");
        }
        tokio::time::sleep(retry).await;
        backoff = (backoff * 2).min(Duration::from_secs(60));
    }
}

fn stream_request(base: &str, stream: &str, scopes: &[String], cursor: Option<&str>) -> Result<HttpRequest> {
    let mut query = format!("stream={}", id(stream));
    for scope in scopes {
        query = format!("{query}&scope={}", id(scope));
    }
    let mut req = request("GET", format!("{}?{query}", path(base, "events")), None::<()>, None)?;
    if let Some(cursor) = cursor {
        req = req.header("Last-Event-ID", cursor.to_owned());
    }
    Ok(req)
}

fn stream_snapshot(event: &Event, completed: &mut BTreeSet<String>) -> bool {
    if let Event::Api(ants_proto::api::Event::Snapshot(snapshot)) = event {
        if snapshot.last {
            completed.insert(snapshot.scope.to_string());
        }
        snapshot.last
    } else {
        false
    }
}

async fn login(api: &HttpApi, args: &[String], creds: Option<&Path>, colony: Option<&str>) -> Result<()> {
    let words = words(args);
    if words.first().is_some_and(|v| v == "list" || v == "approve" || v == "reject") {
        return login_registration(api, args, creds, colony, &words).await;
    }
    if value(args, "--idempotency-key").is_some() {
        bail!("--idempotency-key is not supported for a new login; use it only for a registration decision");
    }
    let name = value(args, "--name").context("--name is required")?.parse()?;
    let account = if let Some(account) = value(args, "--account") {
        account
    } else {
        api.version().await?.colony.context("give --account when the service serves several colonies")?
    };
    if let Some(colony) = colony
        && let Some(path) = configured_path(Some(colony), "creds", true)?
    {
        check_account(&path, &account)?;
    }
    if let Some(path) = creds {
        check_account(&explicit_path(path)?, &account)?;
    }
    let target = login_target(creds, colony, &name)?;
    check_account(&target, &account)?;
    let key = KeyPair::new_user();
    let xkey = XKey::new();
    let reply = XKey::new();
    let mut req = ants_proto::LoginRequest::new(name, key.public_key(), reply.public_key());
    req.xkey = Some(xkey.public_key().parse()?);
    req.label = value(args, "--label");
    let native = ants_proto::api::NativeRegistration { request: req, admin: flag(args, "--admin") };
    let mut native = native;
    native.request.signature = data_encoding::BASE64URL_NOPAD.encode(&key.sign(&native.signed())?);
    let body = ants_proto::api::RegistrationRequest::Native(native.clone());
    let registration_key = uuid::Uuid::now_v7().to_string();
    let created: ants_proto::api::RegistrationCreated = serde_json::from_value(
        login_call(api, request("POST", path(&account, "registrations"), Some(body), Some(&registration_key))?).await?,
    )?;
    println!("registration {}: approval needed", created.id);
    loop {
        let poll: ants_proto::api::RegistrationPoll = serde_json::from_value(
            login_call(
                api,
                request("GET", path(&account, &format!("registrations/{}", id(&created.id))), None::<()>, None)?,
            )
            .await?,
        )?;
        match poll.state {
            ants_proto::api::RegistrationState::Pending => tokio::time::sleep(Duration::from_secs(5)).await,
            ants_proto::api::RegistrationState::Refused { reason } => bail!("registration refused: {reason}"),
            ants_proto::api::RegistrationState::Native { reply: response } => {
                if response.name != native.request.name || response.public_key != native.request.public_key {
                    bail!("registration answer names another device");
                }
                let sender = XKey::from_public_key(&response.sender)?;
                let sealed = data_encoding::BASE64URL_NOPAD.decode(response.sealed.as_bytes())?;
                let answer: ants_proto::LoginAnswer = serde_json::from_slice(&reply.open(&sealed, &sender)?)?;
                match answer {
                    ants_proto::LoginAnswer::Verify { url, user_code, .. } => {
                        println!("open {url} and enter {user_code}");
                    }
                    ants_proto::LoginAnswer::Waiting { login, reason } => println!("waiting for {login}: {reason}"),
                    ants_proto::LoginAnswer::Refused { reason } => bail!("registration refused: {reason}"),
                    ants_proto::LoginAnswer::Signed { jwt } => {
                        let user = ants_proto::verify_user_jwt(
                            &jwt,
                            [account.as_str()],
                            u64::try_from(chrono::Utc::now().timestamp())?,
                        )?;
                        if user.id != native.request.name || user.public_key != key.public_key() {
                            bail!("registration returned credentials for another device");
                        }
                        let stored = flag(args, "--store-key");
                        check_account(&target, &account)?;
                        if stored {
                            store_write(&key.public_key(), &key.seed()?)?;
                            store_write(&xkey.public_key(), &xkey.seed()?)?;
                        }
                        save_credentials(
                            &target,
                            &credential_text(&jwt, &key, Some(&xkey), stored, stored)?,
                            &account,
                        )?;
                        select_profile(colony, &target, api.url(), flag(args, "--use"))?;
                        println!("credentials: {}", target.display());
                        return Ok(());
                    }
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            ants_proto::api::RegistrationState::Approved { .. } => {
                bail!("native registration returned web redemption state")
            }
        }
    }
}

fn login_target(creds: Option<&Path>, colony: Option<&str>, name: &UserId) -> Result<PathBuf> {
    if let Some(creds) = creds {
        return Ok(std::path::absolute(explicit_path(creds)?)?);
    }
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE")).context("no home directory")?;
    let base = PathBuf::from(home).join(".config/ants");
    if let Some(colony) = colony {
        Ok(base.join("colonies").join(colony).join(format!("{name}.creds")))
    } else {
        Ok(base.join("auth").join(format!("{name}.creds")))
    }
}

async fn login_call(api: &HttpApi, request: HttpRequest) -> Result<serde_json::Value> {
    let mut backoff = Duration::from_secs(1);
    loop {
        match call(api, request.clone()).await {
            Err(error) if error.downcast_ref::<ApiError>().is_some_and(retryable) => {
                let delay = jitter(backoff);
                eprintln!("registration request interrupted; retrying: {error:#}");
                tokio::time::sleep(delay).await;
                backoff = (backoff * 2).min(Duration::from_secs(15));
            }
            result => return result,
        }
    }
}

async fn login_registration(
    api: &HttpApi,
    args: &[String],
    creds: Option<&Path>,
    colony: Option<&str>,
    words: &[String],
) -> Result<()> {
    let member = device(creds, colony)?;
    let account = value(args, "--account").unwrap_or_else(|| member.account.clone());
    let api = api.clone().with_device(member.jwt.clone(), member.key.clone());
    let tail = if words[0] == "list" {
        "registrations".into()
    } else {
        format!("registrations/{}/decision", id(words.get(1).context("give registration id")?))
    };
    let body = if words[0] == "list" {
        None
    } else {
        let decision = if words[0] == "approve" {
            let grant = value(args, "--grant").context("--grant device, web or admin is required")?;
            match grant.as_str() {
                "admin" if value(args, "--challenge").is_none() => {
                    ants_proto::api::RegistrationDecisionKind::RequestAdmin {
                        grant: ants_proto::api::AdminGrant::Admin,
                    }
                }
                "admin" => {
                    let challenge = value(args, "--challenge").context("--challenge is required")?;
                    let fresh = value(args, "--fresh-creds").context("--fresh-creds is required")?;
                    let fresh = device(Some(Path::new(&fresh)), None)?;
                    if fresh.key.public_key() == member.key.public_key() {
                        bail!("--fresh-creds must name a distinct device");
                    }
                    let signature = data_encoding::BASE64URL_NOPAD.encode(
                        &fresh
                            .key
                            .sign(&[b"ants-registration-fresh-v1\n".as_slice(), challenge.as_bytes()].concat())?,
                    );
                    ants_proto::api::RegistrationDecisionKind::ConfirmAdmin {
                        grant: ants_proto::api::AdminGrant::Admin,
                        challenge,
                        proof: serde_json::json!({"credentials":fresh.jwt,"signature":signature}),
                    }
                }
                "device" | "web" => ants_proto::api::RegistrationDecisionKind::Approve {
                    grant: serde_json::from_value(serde_json::json!(grant))?,
                },
                _ => bail!("unknown grant {grant}"),
            }
        } else {
            ants_proto::api::RegistrationDecisionKind::Refuse {
                reason: value(args, "--reason").context("--reason is required")?,
            }
        };
        Some(ants_proto::api::RegistrationDecision { id: words[1].clone(), decision })
    };
    let key =
        (body.is_some()).then(|| value(args, "--idempotency-key").unwrap_or_else(|| uuid::Uuid::now_v7().to_string()));
    output(
        call(&api, request(if body.is_some() { "POST" } else { "GET" }, path(&account, &tail), body, key.as_deref())?)
            .await?,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_entries_bound_the_newest_text_and_keep_their_routes() {
        let human: UserId = "alice".parse().unwrap();
        let ant: UserId = "dev-a".parse().unwrap();
        let stored_at = chrono::DateTime::parse_from_rfc3339("2021-01-01T00:00:00Z").unwrap().to_utc();
        let mut entries = Vec::new();
        for i in 0..40 {
            let message = ants_proto::Envelope::new(human.clone(), ant.clone(), format!("{i:02}{}", "é".repeat(1000)));
            let mut value = serde_json::to_value(&message).unwrap();
            value["seq"] = (i + 1).into();
            value["stored_at"] = serde_json::json!(stored_at);
            let entry = summary_entry(value).unwrap().unwrap();
            assert_eq!(entry.stored_at, stored_at);
            entries.push(entry);
        }
        let text = summary_text(&entries);
        assert!(text.len() <= SUMMARY_ENTRIES_MAX);
        let lines = text.lines().collect::<Vec<_>>();
        assert!(lines.len() < 40 && lines.len() >= 15);
        assert!(lines.first().unwrap().contains("alice -> dev-a:"));
        assert!(lines.last().unwrap().contains("alice -> dev-a: 39é"));
        assert!(lines.first().unwrap().starts_with("2021-01-01 00:00:00 "));
        let cut = lines[0].split_once(": ").unwrap().1;
        assert!(cut.len() <= SUMMARY_ENTRY_MAX && cut.ends_with('…'));
        assert_eq!(summary_cut("éé", 3), "…");
        assert_eq!(summary_cut("éé", 4), "éé");
        let mut missing =
            serde_json::to_value(ants_proto::Envelope::new(human.clone(), ant.clone(), "no storage time")).unwrap();
        missing["seq"] = 43.into();
        assert!(summary_entry(missing).unwrap_err().to_string().contains("no storage time"));
        let mut request = ants_proto::Envelope::new(human, ant, "summary request");
        request.summary =
            Some(ants_proto::SummaryRequest::thread(ants_proto::ThreadId::generate(), ants_proto::LogSeq::ZERO));
        let mut value = serde_json::to_value(request).unwrap();
        value["seq"] = 41.into();
        value["stored_at"] = serde_json::json!(stored_at);
        assert!(summary_entry(value).unwrap().is_none());
        let mut value = serde_json::to_value(ants_proto::Timeline {
            thread_id: ants_proto::ThreadId::generate(),
            ant: "dev-a".parse().unwrap(),
            at: chrono::Utc::now(),
            message: uuid::Uuid::now_v7(),
            omitted: 0,
            entries: vec![ants_proto::TimelineEntry::NoReply {
                why: ants_proto::NoReplyWhy::Completed,
                reason: None,
                text: String::new(),
            }],
        })
        .unwrap();
        value["seq"] = 42.into();
        value["stored_at"] = serde_json::json!(stored_at);
        assert!(summary_entry(value).unwrap().is_none());
    }

    #[test]
    fn summary_revisions_are_required_for_existing_and_missing_values() {
        for status in [200, 404] {
            let answer = ants_client::api::HttpAnswer::new(status, Vec::new());
            assert!(summary_revision(&answer).unwrap_err().to_string().contains("no ETag"));
            for revision in ["\"0\"", "\"17\""] {
                let answer = answer.clone().header("etag", revision);
                assert_eq!(summary_revision(&answer).unwrap(), revision);
            }
        }
    }

    #[test]
    fn admin_wait_defaults_match_the_operations_and_explicit_wait_wins() {
        for (op, seconds) in [("add", 180), ("clone", 2400), ("move", 2400), ("retire", 480), ("pause", 10)] {
            assert_eq!(admin_wait_duration(&[], op).unwrap(), Duration::from_secs(seconds));
        }
        assert_eq!(admin_wait_duration(&["--wait".into(), "2s".into()], "move").unwrap(), Duration::from_secs(2));
    }

    #[test]
    fn credential_paths_resolve_against_the_config_and_home() {
        let base = Path::new("/profiles");
        let home = Path::new("/home/alice");
        assert_eq!(resolve_at(Path::new("dev.creds"), base, Some(home)).unwrap(), Path::new("/profiles/dev.creds"));
        assert_eq!(resolve_at(Path::new("~/dev.creds"), base, Some(home)).unwrap(), Path::new("/home/alice/dev.creds"));
        assert_eq!(resolve_at(Path::new("/explicit.creds"), base, Some(home)).unwrap(), Path::new("/explicit.creds"));
        assert!(resolve_at(Path::new("~/dev.creds"), base, None).is_err());
    }

    #[test]
    fn selected_profile_only_fills_a_missing_global_pair() {
        let original = "[cli]\ncreds = 'other'\n";
        let text = profile_text(original, Some("work"), Path::new("work"), "http://work", false).unwrap();
        let table: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(table["cli"].get("server"), None);
        assert_eq!(table["cli"]["creds"].as_str(), Some("other"));
        assert_eq!(table["colonies"]["work"]["server"].as_str(), Some("http://work"));
        let original = "[cli]\nserver = 'http://other'\n";
        let text = profile_text(original, Some("work"), Path::new("work"), "http://work", false).unwrap();
        let table: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(table["cli"].get("creds"), None);
        assert_eq!(table["cli"]["server"].as_str(), Some("http://other"));
        let text = profile_text("", Some("work"), Path::new("work"), "http://work", false).unwrap();
        let table: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(table["cli"]["creds"].as_str(), Some("work"));
        assert_eq!(table["cli"]["server"].as_str(), Some("http://work"));
        for colony in [None, Some("work")] {
            let text =
                profile_text("[cli]\ncreds = 'other'\n", colony, Path::new("work"), "http://work", false).unwrap();
            let table: toml::Table = toml::from_str(&text).unwrap();
            assert_eq!(table["cli"].get("server"), None);
            let text =
                profile_text("[cli]\nserver = 'http://other'\n", colony, Path::new("work"), "http://work", false)
                    .unwrap();
            let table: toml::Table = toml::from_str(&text).unwrap();
            assert_eq!(table["cli"].get("creds"), None);
        }
        let text =
            profile_text("[cli]\nserver = 'http://work'\n", None, Path::new("work"), "http://work", false).unwrap();
        let table: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(table["cli"]["creds"].as_str(), Some("work"));
        let text = profile_text("[cli]\ncreds = 'work'\n", None, Path::new("work"), "http://work", false).unwrap();
        let table: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(table["cli"]["server"].as_str(), Some("http://work"));
    }

    #[test]
    fn login_records_a_relative_explicit_target_as_an_absolute_path() {
        let human = "alice".parse().unwrap();
        let target = login_target(Some(Path::new("alice.creds")), None, &human).unwrap();
        assert!(target.is_absolute());
        assert_eq!(target, std::path::absolute("alice.creds").unwrap());
        let text = profile_text("", None, &target, "http://work", true).unwrap();
        let table: toml::Table = toml::from_str(&text).unwrap();
        assert_eq!(table["cli"]["creds"].as_str(), target.to_str());
    }

    #[test]
    fn wait_only_takes_messages_addressed_to_the_human() {
        let human = "alice".parse().unwrap();
        assert!(reply_to_human(&serde_json::json!({"from":"dev-a","to":"alice"}), &human));
        assert!(!reply_to_human(&serde_json::json!({"from":"dev-a","to":"dev-b"}), &human));
        assert!(!reply_to_human(&serde_json::json!({"from":"alice","to":"alice"}), &human));
        assert!(!reply_to_human(&serde_json::json!({"from":"dev-a"}), &human));
    }

    #[test]
    fn filtered_cursors_use_message_ids_only_for_the_general_route() {
        let item = serde_json::json!({"id":"message","seq":42});
        assert_eq!(item_cursor("messages", &item).as_deref(), Some("message"));
        assert_eq!(item_cursor("inbox", &item).as_deref(), Some("42"));
        assert_eq!(item_cursor("threads/t/messages", &item).as_deref(), Some("42"));
    }

    #[test]
    fn json_escapes_unsafe_characters_in_every_field_without_changing_stored_text() {
        let text = "  keep\u{7f}\u{9b}\u{202e}  ";
        let value = serde_json::json!({
            "tool": {"input": text},
            "options": [{"label": text, "description": text}],
            "acceptance": text,
            "error": text,
            text: text
        });
        let output = safe_json(&value).unwrap();
        for escape in ["\\u007f", "\\u009b", "\\u202e"] {
            assert!(output.contains(escape), "{output}");
        }
        assert!(!output.chars().any(|c| !ants_proto::text::shown(c)));
        assert_eq!(serde_json::from_str::<serde_json::Value>(&output).unwrap(), value);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&safe_json("literal \\u202e").unwrap()).unwrap(),
            "literal \\u202e"
        );
    }

    #[test]
    fn only_transport_errors_are_retried() {
        assert!(retryable(&ApiError::Other("transport: closed".into())));
        assert!(!retryable(&ApiError::Other("invalid certificate".into())));
        assert!(!retryable(&ApiError::Other("decode: invalid JSON".into())));
    }

    #[test]
    fn standard_credentials_blocks_do_not_include_the_end_marker() {
        let text = "-----BEGIN NATS USER JWT-----\nhead.body.sig\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\nseed\n------END USER NKEY SEED------\n";
        assert_eq!(block(text, "NATS USER JWT").as_deref(), Some("head.body.sig"));
        assert_eq!(block(text, "USER NKEY SEED").as_deref(), Some("seed"));
        assert_eq!(
            block("-----BEGIN ANTS STORED NKEY-----\nUKEY\n------END ANTS STORED NKEY------", "USER NKEY SEED"),
            None
        );
    }

    #[test]
    fn writes_use_wire_types_and_question_answers_are_messages() {
        let human: UserId = "alice".parse().unwrap();
        let message = uuid::Uuid::now_v7();
        let react = reaction(human.clone(), message, "eyes".parse().unwrap(), false);
        assert_eq!(serde_json::to_value(&react).unwrap()["ant"], "alice");
        assert_eq!(react.id.to_string(), react.id.to_string());
        let renewal = renewal(human.to_string(), "current".into(), &KeyPair::new_user(), &KeyPair::new_user()).unwrap();
        assert_eq!(renewal.current, "current");
        assert!(!renewal.signature.is_empty());
        let stop = trail_request(&human, &human, ants_proto::TrailAction::Stop { run: ants_proto::RunId::generate() });
        assert_eq!(serde_json::to_value(&stop).unwrap()["action"], "stop");
        assert_eq!(
            question_picks(&["2".into(), "yes".into()]),
            vec![ants_proto::Pick::option(2), ants_proto::Pick::Typed("yes".into())]
        );
    }

    #[test]
    fn explicit_scopes_support_both_cli_forms_and_do_not_add_defaults() {
        let human = "alice".parse().unwrap();
        let args = ["--scope".into(), "status".into(), "--scope=home:alice".into()];
        assert_eq!(scopes(&args, &human, "chat"), ["status", "home:alice"]);
        assert_eq!(scopes(&[], &human, "chat"), ["home:alice", "inbox:alice", "messages"]);
    }

    #[test]
    fn snapshots_dedupe_and_resync_reset_the_scope() {
        let mut state = StreamState::default();
        let change = |rev| ants_proto::api::Change {
            scope: ants_proto::api::Scope::new("home:alice").unwrap(),
            kind: EntityKind::Home,
            key: "alice".into(),
            rev,
            op: ChangeOp::Put,
            body: Some(serde_json::json!({"revision":rev})),
        };
        assert!(!state.take(Event::Api(ants_proto::api::Event::Change(change(2)))));
        assert!(!state.take(Event::Api(ants_proto::api::Event::Change(change(2)))));
        assert_eq!(state.state.len(), 1);
        assert!(!state.take(Event::Api(ants_proto::api::Event::ResyncRequired(ants_proto::api::ResyncRequired {
            scope: ants_proto::api::Scope::new("home:alice").unwrap(),
            reason: ants_proto::api::ResyncReason::Gap
        }))));
        assert!(state.state.is_empty() && state.seen.is_empty());
        assert!(!state.take(Event::Api(ants_proto::api::Event::Change(change(1)))));
        assert_eq!(state.state.len(), 1);
        assert!(!state.take(Event::Api(ants_proto::api::Event::Change(change(0)))));
        assert_eq!(state.state.values().next().unwrap()["revision"], 1);
        assert!(
            state.take(Event::Api(ants_proto::api::Event::Revoked(ants_proto::api::Revoked {
                reason: "revoked".into()
            })))
        );
    }

    #[test]
    fn resync_clears_revisions_for_entities_shared_by_overlapping_scopes() {
        let mut state = StreamState::default();
        let snapshot = |scope: &str| ants_proto::api::Snapshot {
            scope: ants_proto::api::Scope::new(scope).unwrap(),
            part: 0,
            last: true,
            watermark: 9,
            entities: vec![ants_proto::api::Entity {
                kind: EntityKind::Message,
                key: "shared".into(),
                rev: 9,
                body: Some(serde_json::json!({"text":"shared"})),
            }],
            history: None,
        };
        state.take(Event::Api(ants_proto::api::Event::Snapshot(snapshot("inbox:alice"))));
        assert_eq!(state.changed.len(), 1);
        state.take(Event::Api(ants_proto::api::Event::Snapshot(snapshot("messages"))));
        assert!(state.changed.is_empty());
        state.take(Event::Api(ants_proto::api::Event::ResyncRequired(ants_proto::api::ResyncRequired {
            scope: ants_proto::api::Scope::new("inbox:alice").unwrap(),
            reason: ants_proto::api::ResyncReason::Gap,
        })));
        state.take(Event::Api(ants_proto::api::Event::Snapshot(snapshot("inbox:alice"))));
        assert_eq!(state.state.len(), 1);
        assert_eq!(state.revisions.get(&("message".into(), "shared".into())), Some(&9));
        assert!(state.changed.is_empty());
        state.take(Event::Api(ants_proto::api::Event::Snapshot(snapshot("messages"))));
        state.reset();
        state.take(Event::Api(ants_proto::api::Event::Snapshot(snapshot("inbox:alice"))));
        state.take(Event::Api(ants_proto::api::Event::Snapshot(snapshot("messages"))));
        assert_eq!(state.state.len(), 1);
        assert_eq!(state.revisions.get(&("message".into(), "shared".into())), Some(&9));
        assert!(state.scopes.len() == 2 && state.changed.is_empty());
    }

    #[test]
    fn only_changed_entities_are_printed_across_scopes() {
        let mut state = StreamState::default();
        let change = |scope: &str, rev, text| ants_proto::api::Change {
            scope: ants_proto::api::Scope::new(scope).unwrap(),
            kind: EntityKind::Message,
            key: "same".into(),
            rev,
            op: ChangeOp::Put,
            body: Some(serde_json::json!({"text":text})),
        };
        state.take(Event::Api(ants_proto::api::Event::Change(change("inbox:alice", 2, "first"))));
        assert_eq!(state.changed, vec![serde_json::json!({"text":"first"})]);
        state.take(Event::Api(ants_proto::api::Event::Change(change("messages", 2, "first"))));
        assert!(state.changed.is_empty());
        state.take(Event::Api(ants_proto::api::Event::Change(change("inbox:alice", 3, "next"))));
        assert_eq!(state.changed, vec![serde_json::json!({"text":"next"})]);
    }

    #[test]
    fn live_status_is_printed_once_without_repeating_cached_entities() {
        let mut state = StreamState::default();
        state.state.insert(("message".into(), "cached".into()), serde_json::json!({"text":"cached"}));
        let status = ants_proto::StatusEvent::new(
            "dev-a".parse().unwrap(),
            ants_proto::ThreadId::generate(),
            ants_proto::StatusUpdate::Phase { run: ants_proto::RunId::generate(), phase: "working".into() },
        );
        state.take(Event::Api(ants_proto::api::Event::Status(Box::new(status.clone()))));
        assert_eq!(state.changed, vec![serde_json::to_value(status).unwrap()]);
        state.take(Event::Api(ants_proto::api::Event::Snapshot(ants_proto::api::Snapshot {
            scope: ants_proto::api::Scope::new("status").unwrap(),
            part: 0,
            last: true,
            watermark: 0,
            entities: Vec::new(),
            history: None,
        })));
        assert!(state.changed.is_empty());
    }

    #[test]
    fn reconnect_retry_after_honours_seconds_and_http_dates() {
        let now = chrono::DateTime::parse_from_rfc2822("Tue, 22 Dec 2026 14:00:00 GMT").unwrap().to_utc();
        assert_eq!(stream_retry_header("7", now), Some(Duration::from_secs(7)));
        assert_eq!(stream_retry_header("Tue, 22 Dec 2026 14:00:09 GMT", now), Some(Duration::from_secs(9)));
        assert_eq!(stream_retry_header("invalid", now), None);
    }

    #[test]
    fn option_values_are_never_flags_and_permanent_stream_errors_do_not_retry() {
        let args = ["--reason".into(), "--failed".into(), "--title=--json".into()];
        assert!(!flag(&args, "--failed"));
        assert!(!flag(&args, "--json"));
        assert_eq!(words(&args), Vec::<String>::new());
        assert!(flag(&["--failed".into()], "--failed"));
        let answer = |status| ants_client::api::HttpAnswer::new(status, Vec::new());
        assert!(!retryable(&ApiError::Http(Box::new(answer(400)))));
        assert!(retryable(&ApiError::Http(Box::new(answer(429)))));
        assert!(retryable(&ApiError::Http(Box::new(answer(503)))));
    }

    #[test]
    fn timeout_accepts_compound_durations_and_zero() {
        assert_eq!(duration("1h30m").unwrap(), Duration::from_mins(90));
        assert_eq!(duration("2d3h").unwrap(), Duration::from_hours(51));
        assert_eq!(duration("0s").unwrap(), Duration::ZERO);
        assert!(duration("").is_err());
        assert!(duration("1mno").is_err());
    }
}
