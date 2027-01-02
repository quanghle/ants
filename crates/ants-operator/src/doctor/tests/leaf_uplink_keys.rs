//! Tests of the doctor's `leaf uplink keys` check: the hub's leaf node connections compared with the users of the
//! uplink credentials files, and a leaf node kept on reissued credentials' old users by a reload until its uplinks
//! connect again, and a team's copy of uplink credentials passing for a key renewed from its own.

use std::process::Command;
use std::time::Duration;

use ants_test_support::{NatsServer, free_port, scratch_dir};

use super::*;
use crate::credentials::issued::{Issued, Kind};
use crate::doctor::leaf_node::{Reported, UplinkFile, compare, leaf_users, uplink_files};
use crate::service::Outcome;

fn file(machine: &str, name: &str, account: &str, key: &str) -> UplinkFile {
    UplinkFile {
        machine: machine.parse().unwrap(),
        path: PathBuf::from(format!("/team/{name}")),
        account: account.to_owned(),
        key: key.to_owned(),
        configured: false,
    }
}

fn configured(machine: &str, name: &str, account: &str, key: &str) -> UplinkFile {
    UplinkFile { configured: true, ..file(machine, name, account, key) }
}

fn renewal(key: &str, from: &str) -> Issued {
    let mut issued = Issued::new(key, "leaf-m1", Kind::Leaf, None).unwrap();
    issued.renewed_from = Some(from.to_owned());
    issued
}

fn reported(name: &str, account: &str, key: &str) -> Reported {
    Reported { name: name.to_owned(), account: account.to_owned(), key: key.to_owned() }
}

#[test]
fn uplinks_on_their_files_keys_pass_and_one_on_an_old_key_fails_naming_the_restart() {
    let files = [
        file("m1", "leaf-m1.creds", "ABUS", "UNEW1"),
        file("m1", "leaf-m1.store.creds", "ASTORE", "UNEW2"),
        file("m1", "leaf-m1.system.creds", "ASYS", "UNEW3"),
    ];
    let all = [reported("m1", "ABUS", "UNEW1"), reported("m1", "ASTORE", "UNEW2"), reported("m1", "ASYS", "UNEW3")];
    let check = compare(&files, &all, &[]);
    assert_eq!(check.status, Status::Ok, "{check}");
    assert!(check.detail.contains("3 uplinks"), "{check}");

    // The store uplink kept the user it connected as before `ants-server auth leaf` reissued its file.
    let stale = [reported("m1", "ABUS", "UNEW1"), reported("m1", "ASTORE", "UOLD2"), reported("m1", "ASYS", "UNEW3")];
    let check = compare(&files, &stale, &[]);
    assert_eq!(check.status, Status::Fail, "{check}");
    assert!(check.detail.contains("/team/leaf-m1.store.creds holds UNEW2"), "{check}");
    assert!(check.detail.contains("connected as UOLD2"), "{check}");
    assert!(!check.detail.contains("leaf-m1.creds holds"), "{check}");
    assert_eq!(check.fix.len(), 1, "{check}");
    assert!(check.fix[0].starts_with("on m1: restart the leaf node's nats-server"), "{check}");
    assert!(check.fix[0].contains("ants-node leaf config m1 --uplink URL ..."), "{check}");

    // Another machine's uplink, or one in another account, is no match.
    let elsewhere = [reported("m2", "ABUS", "UNEW1"), reported("m1", "ASTORE", "UNEW1")];
    assert_eq!(compare(&files[..1], &elsewhere, &[]).status, Status::Skip);
}

/// `ants renew` and the signer's renewals give a leaf node's uplink a new key written only on its own machine, so the
/// team's copy keeps the key it was renewed from: no fail for that, but one for a key the copy's reissue replaced, and
/// any other key on a file the leaf node configured here reads.
#[test]
fn a_team_copy_passes_for_an_uplink_renewed_since_and_fails_for_one_its_reissue_replaced() {
    let issued = [renewal("URENEWED1", "UCOPY"), renewal("URENEWED2", "URENEWED1"), renewal("UOLD_RENEWED", "UOLD")];
    let copy = [file("m1", "leaf-m1.creds", "ABUS", "UCOPY")];

    let renewed = compare(&copy, &[reported("m1", "ABUS", "URENEWED2")], &issued);
    assert_eq!(renewed.status, Status::Ok, "{renewed}");
    assert!(renewed.detail.contains("1 renewed since"), "{renewed}");

    // The uplink still runs on a renewal of the key before `ants-server auth leaf` reissued the copy.
    let replaced = compare(&copy, &[reported("m1", "ABUS", "UOLD_RENEWED")], &issued);
    assert_eq!(replaced.status, Status::Fail, "{replaced}");
    assert!(replaced.detail.contains("connected as UOLD_RENEWED"), "{replaced}");

    // The leaf node configured here reads its file: any other key is one it has not taken.
    let local = [configured("m1", "leaf-m1.creds", "ABUS", "UCOPY")];
    let check = compare(&local, &[reported("m1", "ABUS", "URENEWED2")], &issued);
    assert_eq!(check.status, Status::Fail, "{check}");
}

#[test]
fn uplinks_the_hub_does_not_see_skip_or_are_named_beside_the_ones_it_does() {
    let files = [file("m1", "leaf-m1.creds", "ABUS", "U1"), file("m2", "leaf-m2.creds", "ABUS", "U2")];
    let none = compare(&files, &[], &[]);
    assert_eq!(none.status, Status::Skip, "{none}");
    assert!(none.detail.contains("/team/leaf-m1.creds, /team/leaf-m2.creds"), "{none}");
    let one = compare(&files, &[reported("m1", "ABUS", "U1")], &[]);
    assert_eq!(one.status, Status::Ok, "{one}");
    assert!(one.detail.contains("no uplink connected with /team/leaf-m2.creds"), "{one}");
}

#[test]
fn the_hub_s_connz_gives_leaf_connections_and_their_users() {
    let data = serde_json::json!({ "connections": [
        { "kind": "Client", "name": "ants-cli", "account": "ABUS", "authorized_user": "UCLIENT" },
        { "kind": "Leafnode", "name": "m1", "account": "ABUS", "authorized_user": "ULEAF" },
        { "kind": "Leafnode", "name": "m2", "authorized_user": "ULEAF2" },
        { "kind": "Leafnode", "name": "m3" },
    ]});
    assert_eq!(leaf_users(&data, "ABUS"), [reported("m1", "ABUS", "ULEAF"), reported("m2", "ABUS", "ULEAF2")]);
    assert!(leaf_users(&serde_json::json!({}), "ABUS").is_empty());
}

#[test]
fn uplink_files_come_from_the_leaf_configuration_and_the_team_s_directory() {
    let dir = scratch_dir("doctor-uplink-files").canonicalize().unwrap();
    auth::init(&dir).unwrap();
    let ants = [("dev-a".parse().unwrap(), Role::Ant)];
    for machine in ["m1", "m2"] {
        let out = dir.join(format!("leaf-{machine}.creds"));
        auth::issue_leaf(&dir, &machine.parse().unwrap(), &ants, &[], EnrollApprover::Without, None, &out).unwrap();
    }
    let files = uplink_files(&dir, None, "ABUS", "ASTORE", Some("ASYS"));
    let named: Vec<(&str, String, &str)> = files
        .iter()
        .map(|f| (f.machine.as_str(), f.path.file_name().unwrap().to_string_lossy().into_owned(), f.account.as_str()))
        .collect();
    assert_eq!(
        named,
        [
            ("m1", "leaf-m1.creds".to_owned(), "ABUS"),
            ("m1", "leaf-m1.store.creds".to_owned(), "ASTORE"),
            ("m1", "leaf-m1.system.creds".to_owned(), "ASYS"),
            ("m2", "leaf-m2.creds".to_owned(), "ABUS"),
            ("m2", "leaf-m2.store.creds".to_owned(), "ASTORE"),
            ("m2", "leaf-m2.system.creds".to_owned(), "ASYS"),
        ]
    );
    let (_, user) = auth::read_creds(&dir.join("leaf-m1.store.creds")).unwrap();
    assert_eq!(files[1].key, user.public_key());
    let _ = std::fs::remove_dir_all(dir);
}

/// What `ants doctor` says of the uplink keys of the leaf node of `leaf_config`, asking the hub at `url` with the
/// keys in `team`, once `done` holds of it or after 10 s. The status alone is no wait: Ok holds as soon as the uplinks
/// connected so far have their files' keys, before all three have connected.
async fn uplink_keys(url: &str, team: &Path, leaf_config: &Path, done: impl Fn(&Check) -> bool) -> Check {
    let setup = Setup {
        nats: url.to_owned(),
        creds: None,
        js_domain: None,
        human: None,
        config: team.join("no-config.toml"),
        leaf_config: leaf_config.to_owned(),
        hub_config: team.join("no-nats.conf"),
        nats_conf: None,
        harnesses: false,
        team: team.to_owned(),
        webhooks: team.join("no-webhooks.toml"),
        home: None,
        worker: None,
    };
    let mut check = None;
    for _ in 0..50 {
        let leaf = Leaf::read(leaf_config).unwrap().unwrap();
        let checked = check_uplink_keys(&setup, Some(&leaf), false).await;
        if done(&checked) {
            return checked;
        }
        check = Some(checked);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    check.unwrap()
}

/// The three uplinks of `leaf-m1`, each failing on the user it kept.
const STALE: [&str; 3] = ["leaf-m1.creds holds", "leaf-m1.store.creds holds", "leaf-m1.system.creds holds"];

fn all_three_ok(check: &Check) -> bool {
    check.status == Status::Ok && check.detail.contains("3 uplinks")
}

/// Uplink credentials `ants-server auth leaf` reissues in place: a SIGHUP of the unchanged leaf.conf keeps all three uplinks
/// on their old users (nats-server 2.15.3, as in the ants-u0i.6 rehearsal), which the doctor fails naming the restart;
/// connecting them again by respelling their credentials paths moves them to the new users.
#[tokio::test]
async fn uplinks_kept_on_reissued_credentials_old_users_fail_until_they_connect_again() {
    let leaf_port = free_port();
    let Some(hub) = NatsServer::spawn_with(|dir| {
        auth::init(&dir.join("auth")).unwrap();
        format!(
            "include \"auth/{}\"\nleafnodes {{ listen: \"127.0.0.1:{leaf_port}\", no_advertise: true }}\n",
            auth::SERVER_CONF
        )
    }) else {
        return;
    };
    let team = hub.dir().join("auth");
    let machine: Machine = "m1".parse().unwrap();
    let creds = team.join("leaf-m1.creds");
    let ants = [("dev-a".parse().unwrap(), Role::Ant)];
    let issue = || auth::issue_leaf(&team, &machine, &ants, &[], EnrollApprover::Without, None, &creds).unwrap();
    issue();
    let files = scratch_dir("doctor-uplink-keys");
    let server_conf = files.join(auth::SERVER_CONF);
    std::fs::copy(team.join(auth::SERVER_CONF), &server_conf).unwrap();
    let (uplinks, listen) = ([format!("nats-leaf://127.0.0.1:{leaf_port}")], format!("127.0.0.1:{}", free_port()));
    let system_creds = auth::leaf_system_creds(&creds);
    let config = leaf::Leaf {
        machine: &machine,
        hub_domain: None,
        uplinks: &uplinks,
        creds: &creds,
        system_creds: Some(&system_creds),
        shared: false,
        server_conf: &server_conf,
        ca_file: None,
        proxy: None,
        listen: &listen,
    };
    let leaf_node = NatsServer::spawn_with(|dir| {
        leaf::write(&config, &dir.join("leaf.conf")).unwrap();
        "include \"leaf.conf\"\n".to_owned()
    })
    .expect("nats-server for the leaf");
    let leaf_config = leaf_node.dir().join("leaf.conf");
    let hup = || Command::new("kill").arg("-HUP").arg(leaf_node.pid().to_string()).status().unwrap().success();

    let check = uplink_keys(&hub.url, &team, &leaf_config, all_three_ok).await;
    assert_eq!(check.status, Status::Ok, "{check}");
    assert!(check.detail.contains("3 uplinks"), "{check}");

    issue();
    let before = std::fs::read_to_string(&leaf_config).unwrap();
    assert!(hup());
    // A real wait for what must not happen: the uplinks would connect again within a moment of the reload.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let all_three_stale =
        |check: &Check| check.status == Status::Fail && STALE.iter().all(|s| check.detail.contains(s));
    let check = uplink_keys(&hub.url, &team, &leaf_config, all_three_stale).await;
    assert_eq!(check.status, Status::Fail, "a plain reload moved the uplinks: {check}");
    for name in STALE {
        assert!(check.detail.contains(name), "{name}: {check}");
    }
    assert!(check.fix[0].starts_with("on m1: restart the leaf node's nats-server"), "{check}");

    let reissued = [creds.clone(), auth::leaf_store_creds(&creds), system_creds.clone()];
    let said = leaf::reconnect_reissued(&leaf_config, &reissued, |action| {
        assert_eq!(action, crate::service::Action::Reload);
        assert!(hup());
        Outcome::Done("kill -HUP".to_owned())
    })
    .unwrap();
    assert!(said.contains("reloaded to connect its 3 uplinks again with the reissued credentials"), "{said}");
    let after = std::fs::read_to_string(&leaf_config).unwrap();
    assert_eq!(leaf::switch(Some(&before), &after), crate::service::Action::Reload);
    let check = uplink_keys(&hub.url, &team, &leaf_config, all_three_ok).await;
    assert_eq!(check.status, Status::Ok, "the uplinks did not move to the reissued credentials: {check}");
    assert!(check.detail.contains("3 uplinks"), "{check}");
    drop(leaf_node);
    let _ = std::fs::remove_dir_all(files);
}
