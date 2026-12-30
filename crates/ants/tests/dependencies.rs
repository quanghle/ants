//! Dependency boundaries of the independently installable CLI and node.

use std::collections::{HashMap, HashSet};
use std::process::Command;
use std::sync::OnceLock;

use serde_json::Value;

const HOST_FEATURES: &[&str] = &["--features", "ants-server/host"];

fn dependencies(package: &str, features: &[&str], direct: bool) -> HashSet<String> {
    edges(package, features, direct, false)
}

fn cargo_host() -> &'static str {
    static HOST: OnceLock<String> = OnceLock::new();
    HOST.get_or_init(|| {
        let output = Command::new(env!("CARGO")).current_dir(env!("CARGO_MANIFEST_DIR")).arg("-vV").output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let text = String::from_utf8(output.stdout).unwrap();
        text.lines().find_map(|line| line.strip_prefix("host: ")).expect("cargo did not report its host").to_owned()
    })
}

fn all_targets() -> bool {
    std::env::var_os("ANTS_DEPENDENCY_GUARD_ALL_TARGETS").as_deref() == Some(std::ffi::OsStr::new("1"))
}

fn metadata(features: &[&str]) -> &'static Value {
    static DEFAULT: OnceLock<Value> = OnceLock::new();
    static HOST: OnceLock<Value> = OnceLock::new();
    let cache = if features.is_empty() {
        &DEFAULT
    } else if features == HOST_FEATURES {
        &HOST
    } else {
        panic!("unrecognized dependency guard features: {features:?}");
    };
    cache.get_or_init(|| load_metadata(features))
}

fn load_metadata(features: &[&str]) -> Value {
    let mut command = Command::new(env!("CARGO"));
    command
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["metadata", "--locked", "--offline", "--format-version", "1"])
        .args(features);
    if !all_targets() {
        command.args(["--filter-platform", cargo_host()]);
    }
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    serde_json::from_slice(&output.stdout).unwrap()
}

fn edges(package: &str, features: &[&str], direct: bool, dev: bool) -> HashSet<String> {
    edges_from(metadata(features), package, direct, dev)
}

fn edges_from(metadata: &Value, package: &str, direct: bool, dev: bool) -> HashSet<String> {
    let nodes = metadata["resolve"]["nodes"].as_array().unwrap();
    let packages = metadata["packages"].as_array().unwrap();
    let root = packages.iter().find(|entry| entry["name"] == package).unwrap()["id"].as_str().unwrap();
    let graph: HashMap<_, _> = nodes
        .iter()
        .map(|node| {
            let name = node["id"].as_str().unwrap();
            let deps = node["deps"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|dep| {
                    dep["dep_kinds"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|kind| kind["kind"].is_null() || (dev && name == root && kind["kind"] == "dev"))
                })
                .map(|dep| dep["pkg"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            (name.to_owned(), deps)
        })
        .collect();
    let names: HashMap<_, _> =
        packages.iter().map(|entry| (entry["id"].as_str().unwrap(), entry["name"].as_str().unwrap())).collect();
    if direct {
        return graph[root].iter().map(|id| names[id.as_str()].to_owned()).collect();
    }
    let mut seen = HashSet::new();
    let mut pending = vec![root.to_owned()];
    while let Some(id) = pending.pop() {
        if seen.insert(id.clone()) {
            pending.extend(graph[&id].iter().cloned());
        }
    }
    seen.remove(root);
    seen.iter().map(|id| names[id.as_str()].to_owned()).collect()
}

fn workspace(metadata: &Value) -> HashSet<String> {
    let members = metadata["workspace_members"].as_array().unwrap();
    metadata["packages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|package| members.contains(&package["id"]))
        .map(|package| package["name"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn metadata_is_filtered_to_cargos_host_target() {
    let output = Command::new(env!("CARGO")).args(["-vV"]).output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let version = String::from_utf8(output.stdout).unwrap();
    let host = version.lines().find_map(|line| line.strip_prefix("host: ")).unwrap();
    assert_eq!(host, cargo_host());
    for features in [&[][..], HOST_FEATURES] {
        let metadata = metadata(features);
        let names = metadata["packages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|package| package["name"].as_str().unwrap())
            .collect::<HashSet<_>>();
        assert!(names.contains("serde_json"), "workspace dependencies are still resolved");
        if !all_targets() && !host.contains("android") {
            assert!(
                !names.contains("android_system_properties"),
                "unrelated Android crates are not in {host} metadata"
            );
        }
        if host.contains("apple") {
            assert!(names.contains("security-framework"), "macOS host crates are still resolved");
        } else if host.contains("windows") {
            assert!(names.contains("windows-sys"), "Windows host crates are still resolved");
        }
        if !all_targets() && (host.contains("apple") || host.contains("linux")) {
            assert!(!names.contains("windows-sys"), "unrelated Windows crates are not in {host} metadata");
        }
    }
}

#[test]
fn metadata_is_cached_per_feature_set_and_filters_non_host_crates() {
    let default = metadata(&[]);
    let host = metadata(HOST_FEATURES);
    assert!(std::ptr::eq(default, metadata(&[])));
    assert!(std::ptr::eq(host, metadata(HOST_FEATURES)));
    assert!(!std::ptr::eq(default, host));
    let packages = default["packages"].as_array().unwrap();
    let android = packages.iter().any(|package| package["name"] == "android_system_properties");
    if cargo_host().contains("android") || all_targets() {
        assert!(android, "the full graph must retain Android-only crates");
    } else {
        assert!(!android, "offline host metadata must not require Android-only crates");
    }
}

#[test]
fn the_cli_never_pulls_the_bus_stores_or_service_crates() {
    let deps = dependencies("ants", &[], false);
    assert!(deps.contains("ants-client"), "the CLI uses the shared client");
    assert!(deps.contains("ants-tui"), "the CLI uses the shared chat");
    for forbidden in [
        "async-nats",
        "ants-daemon",
        "ants-sense",
        "ants-trail",
        "ants-operator",
        "rusqlite",
        "sqlx",
        "ants-node",
        "ants-server",
    ] {
        assert!(!deps.contains(forbidden), "the CLI pulls {forbidden}");
    }
}

#[test]
fn the_chat_reaches_only_shared_workspace_crates_and_no_bus_store_or_http_client() {
    let metadata = metadata(&[]);
    let workspace = workspace(metadata);
    assert!(workspace.contains("ants-tui") && workspace.contains("ants-operator"));
    let forbidden =
        ["async-nats", "rusqlite", "libsqlite3-sys", "sqlx", "sqlx-core", "hyper", "reqwest", "rustls", "tokio-rustls"];
    let deps = edges_from(metadata, "ants-tui", false, true);
    let reached = deps.intersection(&workspace).cloned().collect::<HashSet<_>>();
    assert_eq!(reached, HashSet::from(["ants-proto".to_owned(), "ants-client".to_owned()]));
    for name in forbidden {
        assert!(!deps.contains(name), "the chat pulls {name}, including dev edges");
    }
    assert!(
        !edges_from(metadata, "ants-tui", true, true).contains("nkeys"),
        "the chat must not depend directly on nkeys"
    );
    let operator = edges_from(metadata, "ants-operator", true, false);
    assert!(operator.contains("ants-tui"), "legacy chat uses the shared UI while it remains");
}

#[test]
fn moved_chat_components_compile_in_ants_tui_without_cross_crate_includes() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let tui = root.join("ants-tui/src");
    let operator = root.join("ants-operator/src/tui");
    let lib = std::fs::read_to_string(tui.join("lib.rs")).unwrap();
    for module in ["command", "approvals_text"] {
        assert!(
            lib.lines().any(|line| line == format!("pub mod {module};") || line == format!("mod {module};")),
            "ants-tui must compile {module}"
        );
        assert!(tui.join(format!("{module}.rs")).is_file(), "missing shared {module}");
    }
    let command = std::fs::read_to_string(tui.join("command.rs")).unwrap();
    assert!(command.contains("mod real_bar;") && command.contains("pub use real_bar::{Bar, Staging};"));
    assert!(tui.join("command/real_bar.rs").is_file());
    assert!(!operator.join("command/bar.rs").exists());
    assert!(!operator.join("approvals/text.rs").exists());
    let model = std::fs::read_to_string(tui.join("model.rs")).unwrap();
    if model.contains("pub struct Model") {
        assert!(!operator.join("model.rs").exists(), "the real model remains in ants-operator");
    }
    for path in [tui.join("model.rs"), tui.join("command/real_bar.rs"), tui.join("approvals_text.rs")] {
        let text = std::fs::read_to_string(&path).unwrap();
        for forbidden in ["async-nats", "async_nats", "ants-daemon", "ants_daemon", "connection::Nats"] {
            assert!(!text.contains(forbidden), "{} names {forbidden}", path.display());
        }
    }
    for dir in ["ants-tui/src", "ants-operator/src/tui"] {
        for file in walkdir(root.join(dir)) {
            let text = std::fs::read_to_string(&file).unwrap();
            for line in text.lines() {
                let path = if let Some((_, path)) = line.split_once("include_str!(\"") {
                    path.split('"').next()
                } else if let Some((_, path)) = line.split_once("include!(\"") {
                    path.split('"').next()
                } else if let Some((_, path)) = line.split_once("#[path = \"") {
                    path.split('"').next()
                } else {
                    None
                };
                if let Some(path) = path {
                    let origin = file.parent().unwrap().join(path);
                    let origin = origin.components().fold(std::path::PathBuf::new(), |mut path, part| {
                        if part == std::path::Component::ParentDir {
                            path.pop();
                        } else {
                            path.push(part);
                        }
                        path
                    });
                    let crate_of = |path: &std::path::Path| {
                        path.strip_prefix(root).unwrap().components().next().map(|part| part.as_os_str().to_owned())
                    };
                    assert_eq!(
                        crate_of(&file),
                        crate_of(&origin),
                        "cross-crate module include in {}: {line}",
                        file.display()
                    );
                }
            }
        }
    }
}

fn walkdir(path: std::path::PathBuf) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(walkdir(path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            files.push(path);
        }
    }
    files
}

#[test]
fn workspace_crates_are_taken_from_metadata_not_a_fixed_list() {
    let metadata = serde_json::json!({
        "workspace_members": ["root", "new"],
        "packages": [
            {"id": "root", "name": "ants-tui"},
            {"id": "new", "name": "ants-probe"},
            {"id": "external", "name": "external"}
        ]
    });
    assert_eq!(workspace(&metadata), HashSet::from(["ants-tui".to_owned(), "ants-probe".to_owned()]));
}

#[test]
fn the_node_never_pulls_the_service_or_its_sql_api() {
    let deps = dependencies("ants-node", &[], false);
    assert!(deps.contains("ants-daemon"), "the worker uses the daemon library");
    assert!(deps.contains("ants-sense") && deps.contains("rusqlite"), "the worker's local sense uses SQLite");
    for forbidden in ["ants-server", "sqlx", "sqlx-core", "axum", "actix-web", "poem"] {
        assert!(!deps.contains(forbidden), "the node pulls {forbidden}");
    }
    for package in ["ants-node", "ants-operator", "ants-daemon"] {
        let direct = dependencies(package, &[], true);
        assert!(!direct.contains("rusqlite"), "{package} must not own service SQL directly");
        assert!(!direct.contains("libsqlite3-sys"), "{package} must not own service SQL directly");
    }
    let deps = dependencies("ants-node", HOST_FEATURES, false);
    for forbidden in ["ants-server", "sqlx", "sqlx-core"] {
        assert!(!deps.contains(forbidden), "the node pulls {forbidden} when the service host is enabled");
    }
}

#[test]
fn the_service_owns_host_sql_without_depending_on_the_worker() {
    let deps = dependencies("ants-server", &[], false);
    assert!(!deps.contains("ants-node"), "the service must not depend on the worker");
    assert!(deps.contains("ants-operator"), "the service uses the shared operator implementation");
    let deps = dependencies("ants-server", HOST_FEATURES, true);
    assert!(deps.contains("rusqlite"), "the hosted signer owns the service SQL");
    assert!(!deps.contains("ants-node"), "the service must not depend on the worker even with host SQL");
}

#[test]
fn real_service_fixtures_are_only_test_dependencies() {
    let metadata = metadata(&[]);
    let packages = metadata["packages"].as_array().unwrap();
    let package = |name| packages.iter().find(|entry| entry["name"] == name).unwrap()["id"].as_str().unwrap();
    let (operator, node, server, cli) =
        (package("ants-operator"), package("ants-node"), package("ants-server"), package("ants"));
    let nodes = metadata["resolve"]["nodes"].as_array().unwrap();
    let dependencies = |id| {
        nodes.iter().find(|entry| entry["id"] == id).unwrap()["deps"].as_array().unwrap().iter().collect::<Vec<_>>()
    };
    assert!(!dependencies(node).iter().any(|edge| edge["pkg"] == server), "the worker must not depend on the service");
    let edge = dependencies(operator).into_iter().find(|edge| edge["pkg"] == server).unwrap();
    let kinds = edge["dep_kinds"].as_array().unwrap();
    assert!(kinds.iter().all(|kind| kind["kind"] == "dev"), "only operator tests use the real service");
    let edge = dependencies(cli).into_iter().find(|edge| edge["pkg"] == server).unwrap();
    assert!(
        edge["dep_kinds"].as_array().unwrap().iter().all(|kind| kind["kind"] == "dev"),
        "only CLI integration tests use the real service"
    );
}
