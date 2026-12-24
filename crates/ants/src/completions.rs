//! Dynamic candidates for the independent CLI's own parser, without bus access or OS seed prompts.

use std::collections::BTreeSet;
use std::ffi::OsStr;
use std::path::Path;
use std::time::Duration;

use ants_client::api::http_json;
use ants_native::completions::VAR;
use clap::CommandFactory as _;
use clap_complete::engine::CompletionCandidate;
use clap_complete::env::CompleteEnv;
use serde_json::Value;

use crate::{http::HttpApi, remote};

pub(crate) fn answer() {
    CompleteEnv::with_factory(crate::Cli::command).var(VAR).complete();
}

fn matching(current: &OsStr, candidates: impl IntoIterator<Item = String>) -> Vec<CompletionCandidate> {
    let current = current.to_string_lossy();
    candidates
        .into_iter()
        .filter(|candidate| candidate.starts_with(current.as_ref()))
        .map(CompletionCandidate::new)
        .collect()
}

pub(crate) fn colonies(current: &OsStr) -> Vec<CompletionCandidate> {
    let Ok(config) = remote::completion_config() else { return Vec::new() };
    let names =
        config.get("colonies").and_then(toml::Value::as_table).into_iter().flat_map(|table| table.keys().cloned());
    matching(current, names)
}

pub(crate) fn reactions(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(current, ants_proto::SUGGESTED_REACTIONS.map(str::to_owned))
}

pub(crate) fn thread_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(
        current,
        [
            "list",
            "search",
            "show",
            "title",
            "done",
            "undone",
            "pin",
            "unpin",
            "archive",
            "unarchive",
            "mute",
            "unmute",
            "tldr",
        ]
        .map(str::to_owned),
    )
}

pub(crate) fn thread_target(current: &OsStr) -> Vec<CompletionCandidate> {
    let words = words();
    if words.windows(2).any(|pair| pair[0] == "thread" && pair[1] == "search") { Vec::new() } else { threads(current) }
}

pub(crate) fn task_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(
        current,
        [
            "list",
            "ready",
            "show",
            "why",
            "history",
            "create",
            "close",
            "update",
            "assign",
            "add-reference",
            "remove-reference",
            "add-dependency",
            "remove-dependency",
            "defer",
            "undefer",
            "accept",
            "reopen",
            "note",
            "supply-input",
            "handoff",
            "hold",
            "resume",
            "abandon",
        ]
        .map(str::to_owned),
    )
}

pub(crate) fn board_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(current, ["list", "show", "tasks", "blockers", "create", "set", "pause", "resume"].map(str::to_owned))
}

pub(crate) fn channel_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(current, ["list", "show", "create", "set", "add", "remove", "delete", "notify"].map(str::to_owned))
}

pub(crate) fn team_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(current, ["list", "show", "create", "set", "add", "remove", "delete", "repair"].map(str::to_owned))
}

pub(crate) fn milestone_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(
        current,
        [
            "list",
            "show",
            "create",
            "invite",
            "accept",
            "decline",
            "leave",
            "remove",
            "scope-add",
            "blocker",
            "target",
            "attest-containment",
            "resolve-disarm",
            "activate",
            "freeze",
            "complete",
            "focus",
            "policy",
            "exception",
            "candidate",
            "carryover",
            "resolve-late-merge",
        ]
        .map(str::to_owned),
    )
}

pub(crate) fn assistant_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(
        current,
        ["show", "set", "clear", "allow", "confirm", "seal", "enable", "disable", "key"].map(str::to_owned),
    )
}

pub(crate) fn trail_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(
        current,
        [
            "list", "show", "tips", "runs", "run", "stop", "resume", "save", "start", "rm", "map", "credit", "place",
            "rate", "ratings",
        ]
        .map(str::to_owned),
    )
}

pub(crate) fn login_operations(current: &OsStr) -> Vec<CompletionCandidate> {
    matching(current, ["list", "approve", "reject"].map(str::to_owned))
}

pub(crate) fn ants(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Ants)
}

pub(crate) fn mentions(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Mentions)
}

pub(crate) fn channels(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Channels)
}

pub(crate) fn teams(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Teams)
}

pub(crate) fn boards(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Boards)
}

pub(crate) fn threads(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Threads)
}

pub(crate) fn messages(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::Messages)
}

pub(crate) fn withdraw_targets(current: &OsStr) -> Vec<CompletionCandidate> {
    values(current, Kind::WithdrawTargets)
}

#[derive(Clone, Copy)]
enum Kind {
    Ants,
    Mentions,
    Channels,
    Teams,
    Boards,
    Threads,
    Messages,
    WithdrawTargets,
}

fn words() -> Vec<String> {
    std::env::args_os()
        .skip_while(|word| word != "--")
        .skip(1)
        .map(|word| word.to_string_lossy().into_owned())
        .collect()
}

fn option(words: &[String], name: &str, env: &str) -> Option<String> {
    let mut found = None;
    let mut words = words.iter();
    while let Some(word) = words.next() {
        if word == "--" {
            break;
        }
        if word == name {
            found = words.next().filter(|value| !value.starts_with('-')).cloned().or(found);
        } else if let Some(value) = word.strip_prefix(&format!("{name}=")) {
            found = Some(value.to_owned());
        }
    }
    found.or_else(|| std::env::var(env).ok().filter(|value| !value.is_empty()))
}

fn values(current: &OsStr, kind: Kind) -> Vec<CompletionCandidate> {
    let mut candidates = BTreeSet::new();
    if matches!(kind, Kind::Ants | Kind::Mentions) {
        let config = remote::completion_config().ok();
        let names = config
            .as_ref()
            .and_then(|config| config.get("ant"))
            .and_then(toml::Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|ant| ant.get("name").and_then(toml::Value::as_str).map(str::to_owned));
        candidates.extend(names);
        candidates.insert("system-messenger".to_owned());
    }
    let words = words();
    let server = option(&words, "--server", "ANTS_SERVER");
    let creds = option(&words, "--creds", "ANTS_CREDS");
    let colony = option(&words, "--colony", "ANTS_COLONY");
    if let Ok(found) = lookup(server.as_deref(), creds.as_deref().map(Path::new), colony.as_deref(), kind) {
        candidates.extend(found);
    }
    if matches!(kind, Kind::Mentions) {
        candidates = candidates.into_iter().map(|ant| format!("@{ant}")).collect();
    }
    matching(current, candidates)
}

fn lookup(server: Option<&str>, creds: Option<&Path>, colony: Option<&str>, kind: Kind) -> anyhow::Result<Vec<String>> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), async {
            let (api, account) = remote::completion_api(server, creds, colony)?;
            let (route, key) = match kind {
                Kind::Ants | Kind::Mentions => ("ants", "ant"),
                Kind::Channels => ("messages", "channel"),
                Kind::Teams => ("teams", "team"),
                Kind::Boards => ("boards", "prefix"),
                Kind::Threads | Kind::WithdrawTargets => ("messages", "thread_id"),
                Kind::Messages => ("messages", "id"),
            };
            let value = get(&api, &account, route).await?;
            let mut found = Vec::new();
            if matches!(kind, Kind::Teams) {
                if let Some(teams) = value.get("directory").and_then(|value| value.get("teams")) {
                    collect(teams, key, &mut found);
                } else if let Some(teams) = value.get("teams") {
                    collect(teams, key, &mut found);
                }
            } else {
                collect(&value, key, &mut found);
            }
            if matches!(kind, Kind::WithdrawTargets) {
                collect(&value, "id", &mut found);
            }
            Ok(found)
        })
        .await?
    })
}

async fn get(api: &HttpApi, account: &str, route: &str) -> anyhow::Result<Value> {
    let path = format!("/v1/colonies/{}/{route}", ants_proto::api::encode_query(account));
    let request = ants_client::api::HttpRequest::new("GET", path, Vec::new());
    http_json(api, request).await?.ok_or_else(|| anyhow::anyhow!("completion route not found"))
}

fn collect(value: &Value, key: &str, found: &mut Vec<String>) {
    if let Some(items) = value.get("items") {
        return collect(items, key, found);
    }
    if let Some(items) = value.as_array() {
        for item in items {
            collect(item, key, found);
        }
    } else if let Some(value) = value.get(key).and_then(Value::as_str) {
        found.push(value.to_owned());
    }
}
