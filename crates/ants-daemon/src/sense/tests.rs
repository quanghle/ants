//! Tests of the daemon's sense module: only it and the files it lists name `ants_sense`, and a call of sense's own
//! tools is told by its title.

use std::path::{Path, PathBuf};

/// The files of the node naming `ants_sense`, for the files of an ant's home it lays out, and their tests.
const NODE_NAMING: [&str; 6] = [
    "src/admin/orders/clone/tests.rs",
    "src/ants/add.rs",
    "src/ants/export.rs",
    "src/auth/tests/machines.rs",
    "src/doctor/ants.rs",
    "src/doctor/tests/ants.rs",
];

fn sources(dir: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            sources(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            found.push(path);
        }
    }
}

/// Whether `text` names the crate `ants_sense`, as against a subject of its stream (`ants_sense.<id>`).
fn names_ants_sense(text: &str) -> bool {
    let ident = |c: char| c.is_alphanumeric() || c == '_';
    text.match_indices("ants_sense").any(|(at, name)| {
        let before = text[..at].chars().next_back();
        let after = text[at + name.len()..].chars().next();
        !before.is_some_and(ident) && !after.is_some_and(|c| ident(c) || c == '.')
    })
}

/// The files of the crate at `dir` naming `ants_sense`, relative to `dir`.
fn naming(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    sources(&dir.join("src"), &mut found);
    sources(&dir.join("tests"), &mut found);
    let mut naming: Vec<String> = found
        .into_iter()
        .filter(|file| names_ants_sense(&std::fs::read_to_string(file).unwrap()))
        .map(|file| file.strip_prefix(dir).unwrap().to_string_lossy().replace('\\', "/"))
        .collect();
    naming.sort();
    naming
}

#[test]
fn only_the_sense_module_and_the_files_listed_name_ants_sense() {
    let daemon = Path::new(env!("CARGO_MANIFEST_DIR"));
    let outside: Vec<_> =
        naming(daemon).into_iter().filter(|file| file != "src/sense.rs" && !file.starts_with("src/sense/")).collect();
    assert_eq!(outside, Vec::<String>::new(), "the daemon reaches ants_sense through src/sense alone");
    let cli = naming(&daemon.join("../ants"));
    assert!(cli.is_empty(), "the independent CLI does not reach ants_sense: {cli:?}");
    let node = naming(&daemon.join("../ants-node"));
    assert!(node.is_empty(), "the node's thin entry does not reach ants_sense directly: {node:?}");
    let operator = naming(&daemon.join("../ants-operator"));
    assert_eq!(operator, NODE_NAMING, "the node's shared operator reaches ants_sense in the files listed");
}

#[test]
fn a_call_of_senses_own_tools_is_told_by_its_title() {
    for title in ["mcp__ants__sense_remember", "mcp.ants.sense_recall", "sense_dream", "ants/sense_promise x"] {
        assert!(super::calls_own_tool(title), "{title}");
    }
    for title in ["mcp__ants__send_message", "sense_", "cat sense_notes.md", "nonsense_tool", "", "sensed"] {
        assert!(!super::calls_own_tool(title), "{title}");
    }
}
