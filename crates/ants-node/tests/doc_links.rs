//! Every relative link of the repo's markdown files, and every `docs/….md#anchor` named in its code, reaches a file
//! that exists and, with an anchor, a heading of that file.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if name.starts_with('.') && name != ".github" && name != ".anthub" || name == "target" || name == "node_modules"
        {
            continue;
        }
        if path.is_dir() {
            walk(&path, out);
        } else {
            out.push(path);
        }
    }
}

/// GitHub's anchor for a heading: lowercased, punctuation dropped, spaces turned into hyphens.
fn slug(heading: &str) -> String {
    let mut text = String::new();
    let mut rest = heading;
    // A link in a heading counts by its text.
    while let Some(open) = rest.find("](") {
        text.push_str(&rest[..open]);
        rest = &rest[open + 2..];
        rest = rest.find(')').map_or("", |close| &rest[close + 1..]);
    }
    text.push_str(rest);
    text.trim()
        .to_lowercase()
        .chars()
        .filter(|c| c.is_alphanumeric() || matches!(c, ' ' | '-' | '_'))
        .map(|c| if c == ' ' { '-' } else { c })
        .collect()
}

/// The lines of a markdown file outside fenced code blocks.
fn prose(text: &str) -> impl Iterator<Item = (usize, &str)> {
    let mut fence: Option<&str> = None;
    text.lines().enumerate().filter_map(move |(n, line)| {
        let trimmed = line.trim_start();
        for marker in ["```", "~~~"] {
            if trimmed.starts_with(marker) {
                match fence {
                    None => fence = Some(marker),
                    Some(open) if open == marker => fence = None,
                    Some(_) => {}
                }
                return None;
            }
        }
        fence.is_none().then_some((n + 1, line))
    })
}

fn anchors(text: &str) -> HashSet<String> {
    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut out = HashSet::new();
    for (_, line) in prose(text) {
        let hashes = line.chars().take_while(|&c| c == '#').count();
        if (1..=6).contains(&hashes) && line[hashes..].starts_with(' ') {
            let base = slug(&line[hashes..]);
            let count = seen.entry(base.clone()).or_default();
            let anchor = if *count == 0 { base } else { format!("{base}-{count}") };
            *count += 1;
            out.insert(anchor);
        }
        let mut rest = line;
        while let Some(at) = rest.find("<a ") {
            rest = &rest[at + 3..];
            for attr in ["id=\"", "name=\""] {
                if let Some(start) = rest.find(attr) {
                    let value = &rest[start + attr.len()..];
                    if let Some(end) = value.find('"') {
                        out.insert(value[..end].to_string());
                    }
                }
            }
        }
    }
    out
}

/// The link targets of a line, skipping inline code spans.
fn link_targets(line: &str) -> Vec<String> {
    let mut plain = String::new();
    let mut in_code = false;
    for c in line.chars() {
        if c == '`' {
            in_code = !in_code;
        } else if !in_code {
            plain.push(c);
        }
    }
    let mut out = Vec::new();
    let mut rest = plain.as_str();
    while let Some(open) = rest.find("](") {
        rest = &rest[open + 2..];
        let end = rest.find([')', ' ']).unwrap_or(rest.len());
        out.push(rest[..end].trim_matches(['<', '>']).to_string());
        rest = &rest[end..];
    }
    let trimmed = plain.trim_start();
    if trimmed.starts_with('[')
        && let Some(close) = trimmed.find("]: ")
    {
        out.push(trimmed[close + 3..].split_whitespace().next().unwrap_or("").to_string());
    }
    out
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                out.pop();
            }
            Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

struct Checker {
    root: PathBuf,
    anchors: HashMap<PathBuf, HashSet<String>>,
    broken: Vec<String>,
}

impl Checker {
    fn check(&mut self, from: &Path, line: usize, base: &Path, target: &str) {
        if target.is_empty() || target.contains("://") || target.starts_with("mailto:") || target.starts_with('{') {
            return;
        }
        let (file, anchor) = target.split_once('#').map_or((target, None), |(f, a)| (f, Some(a)));
        let path = if file.is_empty() { from.to_path_buf() } else { normalize(&base.join(file)) };
        let shown = format!("{}:{line}: {target}", from.strip_prefix(&self.root).unwrap().display());
        if !path.exists() {
            self.broken.push(format!("{shown} (no such file)"));
            return;
        }
        let Some(anchor) = anchor.filter(|a| !a.is_empty()) else { return };
        if path.extension().is_none_or(|e| e != "md") {
            return;
        }
        let known = self.anchors.entry(path.clone()).or_insert_with(|| anchors(&fs::read_to_string(&path).unwrap()));
        if !known.contains(anchor) {
            self.broken.push(format!("{shown} (no such heading)"));
        }
    }
}

#[test]
fn links_and_anchors_resolve() {
    let root = repo_root();
    let mut files = Vec::new();
    walk(&root, &mut files);
    let mut checker = Checker { root: root.clone(), anchors: HashMap::new(), broken: Vec::new() };
    let code_ref = |line: &str| -> Vec<String> {
        let mut out = Vec::new();
        let mut rest = line;
        while let Some(at) = rest.find("docs/") {
            let tail = &rest[at..];
            let end = tail.find(|c: char| !(c.is_alphanumeric() || "/._-#".contains(c))).unwrap_or(tail.len());
            let found = tail[..end].trim_end_matches(['.', '#']);
            if found.contains(".md") {
                out.push(found.to_string());
            }
            rest = &tail[end..];
        }
        out
    };
    for file in &files {
        let Ok(text) = fs::read_to_string(file) else { continue };
        if file.extension().is_some_and(|e| e == "md") {
            let base = file.parent().unwrap().to_path_buf();
            for (n, line) in prose(&text) {
                for target in link_targets(line) {
                    checker.check(file, n, &base, &target);
                }
            }
        } else if file.extension().is_some_and(|e| ["rs", "sh", "toml", "py", "yml"].contains(&e.to_str().unwrap())) {
            for (n, line) in text.lines().enumerate() {
                for target in code_ref(line) {
                    // Only paths from the repo's root: a test's fixture may name docs of its own.
                    if root.join(target.split('#').next().unwrap()).exists() || target.contains('#') {
                        checker.check(file, n + 1, &root, &target);
                    }
                }
            }
        }
    }
    assert!(checker.broken.is_empty(), "broken links:\n{}", checker.broken.join("\n"));
}

#[test]
fn documented_operator_sources_point_to_their_owners() {
    let root = repo_root();
    let mut files = Vec::new();
    walk(&root.join("docs"), &mut files);
    let owned_elsewhere = |module: &str| {
        let module = module.trim_end_matches('/').trim_end_matches("/**");
        if module.is_empty() || root.join(format!("crates/ants-node/src/{module}")).exists() {
            return false;
        }
        ["ants-operator", "ants-server", "ants-daemon"]
            .iter()
            .any(|owner| root.join(format!("crates/{owner}/src/{module}")).exists())
    };
    for file in files.iter().filter(|file| file.extension().is_some_and(|ext| ext == "md")) {
        let text = fs::read_to_string(file).unwrap();
        for (line, text) in text.lines().enumerate() {
            for (at, _) in text.match_indices("crates/ants-node/src/") {
                let module = &text[at + "crates/ants-node/src/".len()..];
                if let Some(alternatives) = module.strip_prefix('{').and_then(|rest| rest.split_once('}')) {
                    for alternative in alternatives.0.split(',').map(str::trim) {
                        assert!(
                            !owned_elsewhere(alternative),
                            "{}:{}: {alternative} moved out of the node",
                            file.display(),
                            line + 1
                        );
                    }
                    continue;
                }
                let end =
                    module.find(|c: char| !c.is_ascii_alphanumeric() && !"/_.".contains(c)).unwrap_or(module.len());
                let module = &module[..end];
                assert!(!owned_elsewhere(module), "{}:{}: {module} moved out of the node", file.display(), line + 1);
            }
        }
    }
    for doc in ["docs/cli.md", "docs/tasks.md"] {
        let text = fs::read_to_string(root.join(doc)).unwrap();
        assert!(text.contains("crates/ants-operator/src/tui/milestones/parity.rs"), "{doc}");
    }
    let accounts = fs::read_to_string(root.join("docs/design/accounts.md")).unwrap();
    for path in [
        "crates/ants-operator/src/cmd/login.rs",
        "crates/ants-server/src/host/signer",
        "crates/ants-server/src/host/command.rs",
    ] {
        assert!(accounts.contains(path), "{path}");
    }
}
