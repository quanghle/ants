//! What a moving ant is, as its source offers it to the machine it moves to ([`MoveOffer`]).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use ants_proto::{LeftWork, MoveOffer, NamedPath};
use anyhow::{Context as _, Result};
use serde_json::{Map, Value};

use super::Listed;
use crate::admin::clone::plan::plain_settings;
use crate::admin::moves::package::NOT_PACKED;
use crate::config;
use crate::process::git;

/// Keys of the ant's table that are the machine's, not the ant's: the target gives it its own.
const NOT_OFFERED: [&str; 9] =
    ["name", "creds", "home", "template", "added_by", "allow_sets", "builtin", "nats", "js_domain"];

/// What the ant `listed`, set up with `settings`, is, `busy` being what keeps it busy.
pub(super) async fn offer(listed: &Listed, settings: Map<String, Value>, busy: Option<String>) -> Result<MoveOffer> {
    let Listed { ant, home, harness_args, .. } = listed;
    let origin = git(&ant.workdir, ["remote", "get-url", "origin"]).await.ok();
    let left = left(home).await;
    let (env, args, workdir, root) = (ant.env.clone(), harness_args.clone(), ant.workdir.clone(), home.clone());
    let (paths, size) =
        tokio::task::spawn_blocking(move || (named(&env, &args, &workdir, &root), size(&root, true))).await?;
    Ok(MoveOffer {
        settings,
        home: home.clone(),
        origin: origin.map(|url| url.trim().to_owned()).filter(|url| !url.is_empty()),
        paths,
        size,
        busy,
        left,
    })
}

/// The settings of `ant`, listed in the file at `path`, with `shared` over them and those it has from the file's top
/// level written out.
pub(super) fn settings(
    path: &Path,
    ant: &config::Ant,
    shared: Option<&Map<String, Value>>,
) -> Result<Map<String, Value>> {
    let mut settings = plain_settings(path, ant, shared)?;
    settings.retain(|key, _| !NOT_OFFERED.contains(&key.as_str()));
    let workdir = ant.workdir.to_str().context("the ant's workdir is not UTF-8")?;
    settings.insert("workdir".to_owned(), workdir.into());
    if ant.paused {
        settings.insert("paused".to_owned(), true.into());
    }
    let human = ant.human.as_ref().map(ToString::to_string);
    for (key, value) in [("harness", &ant.harness), ("provider", &ant.provider), ("human", &human)] {
        if let Some(value) = value
            && !settings.contains_key(key)
        {
            settings.insert(key.to_owned(), value.as_str().into());
        }
    }
    Ok(settings)
}

/// The paths outside `home` that `env`, the harness's `args` and the MCP config in `workdir` name and that exist.
fn named(env: &BTreeMap<String, String>, args: &[String], workdir: &Path, home: &Path) -> Vec<NamedPath> {
    let mut texts: Vec<(String, String)> = Vec::new();
    texts
        .extend(env.iter().filter(|(key, _)| *key != "PATH").map(|(key, value)| (format!("env.{key}"), value.clone())));
    texts.extend(args.iter().map(|arg| ("harness args".to_owned(), arg.clone())));
    let mcp = std::fs::read(workdir.join(".mcp.json")).ok().and_then(|text| serde_json::from_slice(&text).ok());
    strings(&mcp.unwrap_or_default(), &mut |text| texts.push((".mcp.json".to_owned(), text.to_owned())));
    let mut named = BTreeMap::new();
    for (by, text) in texts {
        let words = text.split(|c: char| c.is_whitespace() || ",;=\"'".contains(c));
        for path in words.filter(|word| !word.contains("://")).flat_map(|word| word.split(':')).map(Path::new) {
            if path.is_absolute() && path.parent().is_some() && !path.starts_with(home) && path.exists() {
                named.entry(path.to_owned()).or_insert_with(|| by.clone());
            }
        }
    }
    named.into_iter().map(|(path, named_by)| NamedPath { path, named_by }).collect()
}

/// Call `with` with each string in `value`.
fn strings(value: &Value, with: &mut impl FnMut(&str)) {
    match value {
        Value::String(text) => with(text),
        Value::Array(items) => items.iter().for_each(|item| strings(item, with)),
        Value::Object(items) => items.values().for_each(|item| strings(item, with)),
        _ => {}
    }
}

/// The bytes of the files in `dir`, an ant's home if `top`, that travel.
fn size(dir: &Path, top: bool) -> u64 {
    let Ok(entries) = std::fs::read_dir(dir) else { return 0 };
    let travels = |entry: &std::fs::DirEntry| !top || NOT_PACKED.iter().all(|left| entry.file_name() != *left);
    let size = |entry: std::fs::DirEntry| match entry.metadata() {
        Ok(meta) if meta.is_dir() => size(&entry.path(), false),
        Ok(meta) => meta.len(),
        Err(_) => 0,
    };
    entries.flatten().filter(travels).map(size).sum()
}

/// The worktrees of the ant whose home is `home`.
pub(super) fn worktrees(home: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(home.join("worktrees")) else { return Vec::new() };
    // Those without a `.git` aside: git would look for a repository around the home.
    let mut worktrees: Vec<PathBuf> =
        entries.flatten().map(|entry| entry.path()).filter(|path| path.join(".git").exists()).collect();
    worktrees.sort();
    worktrees
}

/// The worktrees of the ant whose home is `home` that hold work no remote does.
pub(super) async fn left(home: &Path) -> Vec<LeftWork> {
    let mut left = Vec::new();
    for path in worktrees(home) {
        match work(&path).await {
            Ok(work) => left.extend(Some(work).filter(|work| work.uncommitted || work.unpushed > 0)),
            Err(e) => tracing::warn!(worktree = %path.display(), error = format!("{e:#}"), "looking for work left"),
        }
    }
    left
}

/// The work the worktree at `path` holds.
async fn work(path: &Path) -> Result<LeftWork> {
    let uncommitted = !git(path, ["status", "--porcelain"]).await?.trim().is_empty();
    let branch = git(path, ["rev-parse", "--abbrev-ref", "HEAD"]).await?.trim().to_owned();
    // Without a remote, what no branch but those of ants' threads holds.
    let elsewhere: &[&str] = match git(path, ["remote"]).await?.trim() {
        "" => &["--exclude=ants/*", "--branches"],
        _ => &["--remotes"],
    };
    let unpushed = git(path, ["rev-list", "--count", "HEAD", "--not"].iter().chain(elsewhere)).await?;
    Ok(LeftWork { path: path.to_owned(), branch, uncommitted, unpushed: unpushed.trim().parse()? })
}

#[cfg(test)]
mod tests {
    use ants_test_support::scratch_dir;

    use super::*;

    #[test]
    fn the_paths_an_ant_names_are_those_outside_its_home_that_exist() {
        let dir = scratch_dir("offer-paths").canonicalize().unwrap();
        let (home, workdir, key, tool) = (dir.join("home"), dir.join("work"), dir.join("key"), dir.join("tool"));
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&workdir).unwrap();
        std::fs::write(&key, "").unwrap();
        std::fs::write(&tool, "").unwrap();
        let mcp =
            serde_json::json!({ "mcpServers": { "t": { "command": tool, "args": [home], "url": "http://h/tmp" } } });
        std::fs::write(workdir.join(".mcp.json"), mcp.to_string()).unwrap();
        let text = |path: &Path| path.to_str().unwrap().to_owned();
        let env = BTreeMap::from([
            ("SSH".to_owned(), format!("ssh -i {}", text(&key))),
            ("PATH".to_owned(), text(&workdir)),
            ("GONE".to_owned(), text(&dir.join("gone"))),
        ]);
        let found = named(&env, &[format!("--key={}", text(&key))], &workdir, &home);
        let found: Vec<_> = found.into_iter().map(|named| (named.path, named.named_by)).collect();
        assert_eq!(found, [(key, "env.SSH".to_owned()), (tool, ".mcp.json".to_owned())]);
    }

    #[tokio::test]
    async fn worktrees_with_work_no_remote_holds_are_left() {
        let dir = scratch_dir("offer-left").canonicalize().unwrap();
        let (repo, home) = (dir.join("repo"), dir.join("home"));
        std::fs::create_dir_all(&repo).unwrap();
        let commit = ["-c", "user.name=a", "-c", "user.email=a@b", "commit", "--allow-empty", "-qm", "work"];
        git(&repo, ["init", "-q"]).await.unwrap();
        git(&repo, commit).await.unwrap();
        for thread in ["clean", "ahead", "dirty"] {
            let path = home.join("worktrees").join(thread);
            let branch = format!("ants/dev-a/{thread}");
            git(&repo, ["worktree", "add", "-q", "-b", &branch, path.to_str().unwrap()]).await.unwrap();
        }
        git(&home.join("worktrees/ahead"), commit).await.unwrap();
        std::fs::write(home.join("worktrees/dirty/new"), "").unwrap();
        let left: Vec<_> = left(&home).await.into_iter().map(|l| (l.branch, l.uncommitted, l.unpushed)).collect();
        assert_eq!(left, [("ants/dev-a/ahead".to_owned(), false, 1), ("ants/dev-a/dirty".to_owned(), true, 0)]);
    }
}
