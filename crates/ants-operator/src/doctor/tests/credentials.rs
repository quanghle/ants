//! Tests of the doctor's credentials checks: the backup of the keys issued, the keeper's isolation from the account
//! keys, host credentials, stored seeds and encryption keys, and web credentials, which the CLI's other commands
//! refuse.

use super::*;

#[test]
fn the_backup_check_warns_until_a_backup_holds_every_key_issued() {
    let root = ants_test_support::scratch_dir("doctor-backup");
    let team = root.join("auth");
    assert_eq!(check_backup(&team), None, "no account keys here");
    auth::init(&team).unwrap();
    let check = check_backup(&team).unwrap();
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.contains("no backup") && check.fix[0].contains("ants-server auth backup FILE"), "{check}");
    backup::backup(&team, &root.join("team.age"), "passphrase", 10).unwrap();
    assert_eq!(check_backup(&team).unwrap().status, Status::Ok);
    let key = nkeys::KeyPair::new_user().public_key();
    issued::record(&team, &issued::Issued::new(&key, "dev-a", issued::Kind::Ant, None).unwrap()).unwrap();
    let check = check_backup(&team).unwrap();
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.contains("predates 1 issued.jsonl entry"), "{check}");
    std::fs::remove_dir_all(root).unwrap();
}

/// The keeper's key isolation warns while the keeper service's user reads account.nk or store.nk, or the keeper's
/// credentials lie beside keys this user reads, passes once it reads neither, and is skipped without a keeper service
/// or credentials here or left out without the colony's keys.
#[cfg(unix)]
#[test]
fn the_keeper_key_isolation_warns_while_the_keeper_s_user_reads_the_account_keys() {
    use std::os::unix::fs::PermissionsExt as _;
    let root = ants_test_support::scratch_dir("doctor-keeper-isolation");
    let team = root.join("auth");
    assert_eq!(check_keeper_isolation(&team, true), None, "no account keys here");
    auth::init(&team).unwrap();
    let skipped = check_keeper_isolation(&team, false).unwrap();
    assert_eq!((skipped.check.as_str(), skipped.status), ("keeper key isolation", Status::Skip), "{skipped}");
    // The keeper's credentials beside the keys this user reads warn without a service, as `ants-server keeper` run by hand
    // or after `ants setup --no-services` would read them as this user.
    std::fs::write(team.join("keeper.creds"), "").unwrap();
    let beside = check_keeper_isolation(&team, false).unwrap();
    assert_eq!(beside.status, Status::Warn, "{beside}");
    assert!(beside.detail.contains("keeper.creds") && beside.detail.contains("account.nk"), "{beside}");
    std::fs::remove_file(team.join("keeper.creds")).unwrap();

    let check = check_keeper_isolation(&team, true).unwrap();
    assert_eq!(check.status, Status::Warn, "{check}");
    assert!(check.detail.contains("account.nk") && check.detail.contains("store.nk"), "{check}");
    assert!(check.fix[0].contains("scripts/install-units.sh --no-daemon --no-nats --keeper CREDS"), "{check}");

    let account = team.join("account.nk");
    std::fs::set_permissions(&account, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&account).is_err() {
        let check = check_keeper_isolation(&team, true).unwrap();
        assert_eq!(check.status, Status::Warn, "store.nk still read: {check}");
        assert!(!check.detail.contains("account.nk") && check.detail.contains("store.nk"), "{check}");
        let store = team.join("store.nk");
        std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(check_keeper_isolation(&team, true).unwrap().status, Status::Ok);
        std::fs::set_permissions(&store, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    std::fs::set_permissions(&account, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn the_revocations_check_counts_the_unexpired_ones_per_account_and_warns_at_80_percent_and_fails_at_the_cap() {
    let root = ants_test_support::scratch_dir("doctor-revocations");
    let team = root.join("auth");
    assert!(check_revocations(&team, 100).is_empty(), "no account keys here");
    let shared = root.join("shared");
    auth::init(&team).unwrap();
    auth::init_shared(&shared).unwrap();
    for dir in [&team, &shared] {
        let [bus, store] = check_revocations(dir, 100).try_into().unwrap();
        assert_eq!((bus.status, store.status), (Status::Ok, Status::Ok));
        assert_eq!(bus.detail, "the bus account carries 0 of 8000 revocations (0%)");
    }
    let revoked = |expiring: usize, forever: usize| {
        let entry = |n: usize, expires_at: Option<u64>| serde_json::json!({ "key": format!("U{n:055}"), "revoked_at": 50, "expires_at": expires_at });
        let all: Vec<_> = (0..expiring)
            .map(|n| entry(n, Some(90)))
            .chain((expiring..expiring + forever).map(|n| entry(n, None)))
            .collect();
        std::fs::write(team.join(revoke::REVOKED), serde_json::to_vec(&all).unwrap()).unwrap();
    };
    revoked(7_000, 6_399);
    let checks = check_revocations(&team, 100);
    assert!(checks.iter().all(|c| c.status == Status::Ok), "the expired are not counted: {checks:#?}");
    assert_eq!(checks[0].detail, "the bus account carries 6399 of 8000 revocations (79%)");
    revoked(0, 6_400);
    let checks = check_revocations(&team, 100);
    assert!(checks.iter().all(|c| c.status == Status::Warn), "{checks:#?}");
    assert!(checks[1].detail.starts_with("the store account carries 6400 of 8000 revocations (80%)"), "{}", checks[1]);
    revoked(0, 8_000);
    let checks = check_revocations(&team, 100);
    assert!(checks.iter().all(|c| c.status == Status::Fail), "{checks:#?}");
    assert!(checks[0].detail.contains("are refused") && !checks[0].fix.is_empty(), "{}", checks[0]);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn the_host_check_wants_host_credentials_of_the_machine_once_ants_have_credentials() {
    let dir = ants_test_support::scratch_dir("doctor-host");
    let team = dir.join("team");
    auth::init(&team).unwrap();
    let mut ant = Ant::new("dev-a".parse().unwrap(), dir.clone());
    let mut host = config::HostSettings::default();
    let check = |host: &config::HostSettings, ant: &Ant| check_host(host, std::slice::from_ref(ant), "box.local", 0);
    assert_eq!(check(&host, &ant).status, Status::Skip, "no credentials anywhere: the host connects as no one");
    ant.creds = Some(dir.join("dev-a.creds"));
    let off = check(&host, &ant);
    assert!(off.status == Status::Warn && off.to_string().contains("ants-server auth host box "), "{off}");
    host.top_machine = Some("dev-vm1".to_owned());
    let named = check(&host, &ant);
    assert!(named.to_string().contains("ants-server auth host dev-vm1 "), "the top-level machine names it: {named}");
    let path = dir.join("host-m1.creds");
    auth::issue_host(&team, &"m1".parse().unwrap(), None, &path).unwrap();
    host.creds = Some(path);
    assert_eq!(check(&host, &ant).status, Status::Ok, "{}", check(&host, &ant));
    host.machine = Some("m2".parse().unwrap());
    let other = check(&host, &ant);
    assert!(other.status == Status::Fail && other.to_string().contains("ants-server auth host m2 "), "{other}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_key_check_finds_a_stored_seed_locked_missing_or_of_another_key() {
    let dir = ants_test_support::scratch_dir("doctor-key");
    let team = dir.join("team");
    auth::init(&team).unwrap();
    let user = nkeys::KeyPair::new_user();
    let (key, seed) = (user.public_key(), user.seed().unwrap());
    let jwt = auth::sign_user(&team, &"dev-a".parse().unwrap(), Role::Ant, None, &key).unwrap();
    let path = dir.join("dev-a.creds");
    let store = keystore::Memory::default();
    let check = |store: &keystore::Memory| {
        let check = check_key("ant dev-a key", &path, vec!["ants-node add dev-a".to_owned()], store).unwrap();
        let shown = check.to_string();
        assert!(!shown.contains(&seed), "{shown}");
        (check.status, shown)
    };

    auth::write_creds(&path, &jwt, &user).unwrap();
    assert!(check_key("ant dev-a key", &path, Vec::new(), &store).is_none(), "the seed is in the file");
    std::fs::write(&path, creds::stored_text(&jwt, &key)).unwrap();
    store.set(&key, &seed).unwrap();
    assert_eq!(check(&store).0, Status::Ok);
    store.lock();
    let (status, shown) = check(&store);
    assert!(status == Status::Fail && shown.contains("locked") && shown.contains("unlock"), "{shown}");
    store.unlock();
    store.set(&key, &auth::seed(&nkeys::KeyPair::new_user()).unwrap()).unwrap();
    let (status, shown) = check(&store);
    assert!(status == Status::Fail && shown.contains("another key") && shown.contains("ants-node add"), "{shown}");
    store.delete(&key).unwrap();
    let (status, shown) = check(&store);
    assert!(status == Status::Fail && shown.contains("holds no seed") && shown.contains("backup"), "{shown}");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_xkey_check_warns_of_a_human_device_binding_none_and_fails_on_a_lost_seed() {
    let dir = ants_test_support::scratch_dir("doctor-xkey");
    let team = dir.join("team");
    auth::init(&team).unwrap();
    let alice: UserId = "alice".parse().unwrap();
    let path = dir.join("alice.creds");
    let store = keystore::Memory::default();
    let rights = || ants_proto::Permissions::for_user(&alice, Role::Human);
    let check = |path: &Path| {
        let text = std::fs::read_to_string(path).unwrap();
        let check = check_xkey("credentials xkey", path, &creds::Finding::from_creds(&text).unwrap(), &store).unwrap();
        let shown = check.to_string();
        if let Some(Seed::File(seed)) = creds::xkey_of(&text) {
            assert!(!shown.contains(seed), "{shown}");
        }
        (check.status, shown)
    };

    auth::Issue::new(&team, &alice, issued::Kind::Human, rights()).into_file(&path).unwrap();
    let (status, shown) = check(&path);
    assert!(status == Status::Ok && shown.contains("in the file"), "{shown}");
    let text = std::fs::read_to_string(&path).unwrap();
    let Some(Seed::File(seed)) = creds::xkey_of(&text) else { panic!("{text}") };
    let other = auth::xseed(&nkeys::XKey::new()).unwrap();
    std::fs::write(&path, text.replace(seed, &other)).unwrap();
    let (status, shown) = check(&path);
    assert!(status == Status::Fail && shown.contains("not that of the key") && shown.contains("backup"), "{shown}");

    let user = nkeys::KeyPair::new_user();
    let (jwt, _) =
        auth::Issue::new(&team, &alice, issued::Kind::Human, rights()).for_key(&user.public_key(), None).unwrap();
    auth::write_creds(&path, &jwt, &user).unwrap();
    let (status, shown) = check(&path);
    assert!(
        status == Status::Warn && shown.contains("bind no encryption key") && shown.contains("ants renew"),
        "{shown}"
    );
    let ant = auth::sign_user(&team, &"dev-a".parse().unwrap(), Role::Ant, None, &user.public_key()).unwrap();
    let finding = creds::Finding::from_jwt(&ant).unwrap();
    assert!(check_xkey("credentials xkey", &path, &finding, &store).is_none(), "an ant's bind none");
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn web_credentials_are_a_web_device_s_which_other_commands_refuse() {
    let dir = ants_test_support::scratch_dir("doctor-web-creds");
    let team = dir.join("auth");
    auth::init(&team).unwrap();
    let alice: UserId = "alice".parse().unwrap();
    let out = dir.join("alice-web.creds");
    let web = auth::Registered { label: Some("browser"), web: true, ..auth::Registered::default() };
    let permissions = ants_proto::Permissions::for_web(&alice);
    auth::Issue::new(&team, &alice, issued::Kind::Human, permissions).with(&web).into_file(&out).unwrap().unwrap();

    let refused = crate::connection::Nats::new("nats://127.0.0.1:4222", Some(&out), None, None).err().unwrap();
    assert_eq!(refused.to_string(), crate::connection::web_refused(&out, &alice));
    assert!(refused.to_string().contains("web credentials of alice") && refused.to_string().contains("ants login"));

    let setup = Setup {
        nats: "nats://127.0.0.1:4222".to_owned(),
        creds: Some(out.clone()),
        js_domain: None,
        human: None,
        config: dir.join("config.toml"),
        leaf_config: dir.join("leaf.conf"),
        hub_config: dir.join("nats.conf"),
        nats_conf: None,
        harnesses: false,
        team,
        webhooks: dir.join("webhooks.toml"),
        home: None,
        worker: None,
    };
    let mut checks = Vec::new();
    let identity = super::super::credentials::check_cli_creds(&setup, auth::now().unwrap(), &mut checks).unwrap();
    assert!(identity.finding.as_ref().is_some_and(|f| f.web));
    let web = checks.iter().find(|c| c.status == Status::Warn && c.detail.contains("web credentials")).unwrap();
    assert_eq!(
        web.detail,
        format!(
            "human alice (web device) ({}): web credentials, for a page of the web client, allowing only what its \
             views do: ants commands but `ants doctor` and `ants renew` refuse them, and the checks needing more are \
             skipped",
            out.display()
        )
    );
    assert!(
        web.fix[0].starts_with("`ants login --server URL` here, or `ants-server auth user alice --human`"),
        "{web}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}
