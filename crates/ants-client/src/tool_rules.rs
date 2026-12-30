//! Tool summaries matched by the human's pre-allow rules, shared by clients and daemons.

use std::path::{Component, Path, PathBuf};

use ants_proto::{ToolCall, tool_kind};
use serde_json::Value;

/// Whether `rule` covers `tool` as shown to a human. It is stricter than an ant's workdir allowlist: paths must be
/// absolute and normalised, and an execute pattern never matches an input not safely readable as a command.
pub fn covers(rule: &str, tool: &ToolCall) -> bool {
    let rule = rule.trim();
    let (kind, pattern) = if rule == "*" {
        (None, None)
    } else {
        let (kind, pattern) = match rule.split_once(':') {
            Some((kind, pattern)) if !pattern.is_empty() => (kind, Some(pattern)),
            Some(_) => return false,
            None => (rule, None),
        };
        if !tool_kind::ALL.contains(&kind) {
            return false;
        }
        (Some(kind), pattern)
    };
    if kind.is_some_and(|kind| kind != tool.kind) {
        return false;
    }
    let Some(pattern) = pattern else { return true };
    let input = tool.input.as_deref().and_then(|i| serde_json::from_str::<Value>(i).ok());
    match tool.kind.as_str() {
        tool_kind::EXECUTE => {
            input.as_ref().and_then(command_in).is_some_and(|c| !has_shell_control(&c) && glob(pattern, &c))
        }
        tool_kind::READ | tool_kind::EDIT | tool_kind::DELETE | tool_kind::MOVE => {
            pattern.starts_with('/')
                && !tool.locations.is_empty()
                && tool.locations.iter().all(|l| {
                    let path = Path::new(l);
                    path.is_absolute() && normalize(path) == path && glob(pattern, l)
                })
        }
        tool_kind::FETCH => {
            let url = input.as_ref().and_then(|i| i.get("url")).and_then(Value::as_str);
            glob(pattern, url.unwrap_or(&tool.title))
        }
        _ => {
            let mcp = mcp_title(&tool.title).map(|(_, tool)| tool);
            glob(pattern, &tool.title) || mcp.is_some_and(|t| !t.is_empty() && glob(pattern, t))
        }
    }
}

/// The command of an execute request: a string or an array of words.
pub fn command_in(input: &Value) -> Option<String> {
    match input.get("command")? {
        Value::String(s) => Some(s.clone()),
        Value::Array(parts) => {
            parts.iter().map(|p| p.as_str().map(str::to_owned)).collect::<Option<Vec<_>>>().map(|p| p.join(" "))
        }
        _ => None,
    }
}

/// Whether a command contains shell control that a pattern must not allow.
pub fn has_shell_control(command: &str) -> bool {
    command.contains([';', '&', '|', '<', '>', '`', '\n', '\r']) || command.contains("$(")
}

/// A lexically normalised path, without I/O.
pub fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            c => out.push(c),
        }
    }
    out
}

/// Whether `text` matches `pattern`, where `*` stands for any run of characters.
pub fn glob(pattern: &str, text: &str) -> bool {
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut pi, mut ti) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && p[pi] == '*' {
            star = Some((pi, ti));
            pi += 1;
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|c| *c == '*')
}

/// The server and tool in Claude Code's `mcp__<server>__<tool>` title.
pub fn mcp_title(title: &str) -> Option<(&str, &str)> {
    title.strip_prefix("mcp__")?.split_once("__")
}
