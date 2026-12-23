//! Dependency boundaries of the independently installable CLI and node.

use std::collections::{HashMap, HashSet};
use std::process::Command;

use serde_json::Value;

fn dependencies(package: &str, features: &[&str], direct: bool) -> HashSet<String> {
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["metadata", "--locked", "--offline", "--format-version", "1"])
        .args(features)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let metadata: Value = serde_json::from_slice(&output.stdout).unwrap();
    let nodes = metadata["resolve"]["nodes"].as_array().unwrap();
    let graph: HashMap<_, _> = nodes
        .iter()
        .map(|node| {
            let name = node["id"].as_str().unwrap();
            let deps = node["deps"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|dep| dep["dep_kinds"].as_array().unwrap().iter().any(|kind| kind["kind"].is_null()))
                .map(|dep| dep["pkg"].as_str().unwrap().to_owned())
                .collect::<Vec<_>>();
            (name.to_owned(), deps)
        })
        .collect();
    let packages = metadata["packages"].as_array().unwrap();
    let root = packages.iter().find(|entry| entry["name"] == package).unwrap()["id"].as_str().unwrap();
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

#[test]
fn the_cli_never_pulls_the_bus_stores_or_service_crates() {
    let deps = dependencies("ants", &[], false);
    assert!(deps.contains("ants-client"), "the CLI uses the shared client");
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
    let deps = dependencies("ants-node", &["--features", "ants-server/host"], false);
    for forbidden in ["ants-server", "sqlx", "sqlx-core"] {
        assert!(!deps.contains(forbidden), "the node pulls {forbidden} when the service host is enabled");
    }
}

#[test]
fn the_service_owns_host_sql_without_depending_on_the_worker() {
    let deps = dependencies("ants-server", &[], false);
    assert!(!deps.contains("ants-node"), "the service must not depend on the worker");
    assert!(deps.contains("ants-operator"), "the service uses the shared operator implementation");
    let deps = dependencies("ants-server", &["--features", "ants-server/host"], true);
    assert!(deps.contains("rusqlite"), "the hosted signer owns the service SQL");
    assert!(!deps.contains("ants-node"), "the service must not depend on the worker even with host SQL");
}

#[test]
fn real_service_fixtures_are_only_test_dependencies() {
    let output = Command::new(env!("CARGO"))
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["metadata", "--locked", "--offline", "--format-version", "1"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let metadata: Value = serde_json::from_slice(&output.stdout).unwrap();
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
