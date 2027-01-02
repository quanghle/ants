//! Tests of the doctor's service checks: the hub service of `ants setup`, the nats-server the daemon runs, and
//! the keeper's isolation from the account keys.

#[cfg(unix)]
use super::*;

#[cfg(unix)]
#[test]
fn review_doctor_checks_the_http_service_only_on_the_service_machine() {
    let home = ants_test_support::scratch_dir("doctor-http-service").canonicalize().unwrap();
    let config = home.join("config.toml");
    let setup = Setup {
        nats: "nats://127.0.0.1:4222".to_owned(),
        creds: None,
        js_domain: None,
        human: None,
        config: config.clone(),
        leaf_config: home.join("leaf.conf"),
        hub_config: home.join("nats.conf"),
        nats_conf: None,
        harnesses: false,
        team: home.join("no-team"),
        webhooks: home.join("no-webhooks.toml"),
        home: Some(home.clone()),
        worker: None,
    };
    let mut services = Services::answering(&home, |command| crate::service::Ran {
        ok: command == "id -u",
        stdout: if command == "id -u" { "501\n" } else { "" }.to_owned(),
        stderr: String::new(),
    });
    assert!(named(&check_services(&setup, &mut services, None), "HTTP service").is_empty());
    let colony = nkeys::KeyPair::new_account().public_key();
    std::fs::write(&config, format!("[server]\ncolony = '{colony}'\n")).unwrap();
    assert_eq!(one(&check_services(&setup, &mut services, None), "HTTP service").status, Status::Warn);
    if install_units(&home, &["--ants-server", "/bin/sh", "--server-service", "--config", config.to_str().unwrap()]) {
        assert_eq!(one(&check_services(&setup, &mut running(&home), None), "HTTP service").status, Status::Ok);
    }
    std::fs::remove_dir_all(home).unwrap();
}

#[cfg(unix)]
#[test]
fn the_hub_service_of_ants_setup_must_be_installed_and_running() {
    let home = ants_test_support::scratch_dir("doctor-hub-service").canonicalize().unwrap();
    let hub_config = home.join("nats.conf");
    let setup = Setup {
        nats: "nats://127.0.0.1:4222".to_owned(),
        creds: None,
        js_domain: None,
        human: None,
        config: home.join("no-config.toml"),
        leaf_config: home.join("leaf.conf"),
        hub_config: hub_config.clone(),
        nats_conf: None,
        harnesses: false,
        team: home.join("no-team"),
        webhooks: home.join("no-webhooks.toml"),
        home: Some(home.clone()),
        worker: None,
    };
    let stopped = || {
        Services::answering(&home, |command| {
            let (ok, stdout) = match command {
                "id -u" => (true, "501\n"),
                c if c.starts_with("launchctl print") => (true, "\tstate = not running\n"),
                _ => (false, ""),
            };
            crate::service::Ran { ok, stdout: stdout.to_owned(), stderr: String::new() }
        })
    };
    assert!(
        named(&check_services(&setup, &mut stopped(), None), "hub service").is_empty(),
        "nothing without nats.conf"
    );

    std::fs::write(&hub_config, "listen: 127.0.0.1:4222\n").unwrap();
    let checks = check_services(&setup, &mut stopped(), None);
    let missing = one(&checks, "hub service");
    assert_eq!(missing.status, Status::Warn, "{missing}");
    assert_eq!(missing.fix, [format!("scripts/install-units.sh --nats-conf {}", hub_config.display())]);
    assert_eq!(one(&checks, "leaf node service").status, Status::Skip, "{checks:#?}");

    if !install_units(&home, &["--nats-conf", hub_config.to_str().unwrap()]) {
        return;
    }
    let checks = check_services(&setup, &mut stopped(), None);
    let down = one(&checks, "hub service");
    assert_eq!(down.status, Status::Fail, "{down}");
    assert_eq!(down.detail, format!("installed for {}, not running", hub_config.display()));
    let start = if cfg!(target_os = "macos") {
        "launchctl kickstart gui/501/ants.nats"
    } else {
        "systemctl --user start ants-nats"
    };
    assert_eq!(down.fix, [start]);
    assert_eq!(one(&check_services(&setup, &mut running(&home), None), "hub service").status, Status::Ok);

    std::fs::write(home.join("leaf.conf"), "").unwrap();
    let checks = check_services(&setup, &mut running(&home), None);
    assert!(named(&checks, "hub service").is_empty(), "the leaf node is the machine's nats-server: {checks:#?}");
    assert_eq!(one(&checks, "leaf node service").status, Status::Warn, "{checks:#?}");
    std::fs::remove_dir_all(&home).unwrap();
}

#[cfg(unix)]
#[test]
fn a_nats_server_run_by_the_daemon_has_the_daemon_service_as_its_one_owner() {
    let home = ants_test_support::scratch_dir("doctor-managed-nats").canonicalize().unwrap();
    let (leaf, config) = (home.join("leaf.conf"), home.join("config.toml"));
    std::fs::write(&leaf, "listen: 127.0.0.1:4222\n").unwrap();
    std::fs::write(&config, format!("[nats_server]\nconfig = {leaf:?}\n")).unwrap();
    let setup = Setup {
        nats: "nats://127.0.0.1:4222".to_owned(),
        creds: None,
        js_domain: None,
        human: None,
        config: config.clone(),
        leaf_config: leaf.clone(),
        hub_config: home.join("nats.conf"),
        nats_conf: None,
        harnesses: false,
        team: home.join("no-team"),
        webhooks: home.join("no-webhooks.toml"),
        home: Some(home.clone()),
        worker: None,
    };
    let managed = Some(leaf.as_path());
    let run_by = format!("{} is run by `ants-node daemon` ([nats_server] of {})", leaf.display(), config.display());
    let checks = check_services(&setup, &mut running(&home), managed);
    let missing = one(&checks, "leaf node service");
    assert_eq!((missing.status, &missing.detail), (Status::Warn, &format!("{run_by}; no daemon service installed")));
    assert_eq!(missing.fix, [format!("scripts/install-units.sh --managed-nats --config {}", config.display())]);

    if !install_units_as(&home, &["--managed-nats", "--ants", "/bin/sh", "--config", config.to_str().unwrap()]) {
        return;
    }
    let checks = check_services(&setup, &mut running(&home), managed);
    let owned = one(&checks, "leaf node service");
    assert_eq!((owned.status, &owned.detail), (Status::Ok, &format!("{run_by}, whose service runs")));
    assert_eq!(one(&checks, "daemon service").status, Status::Ok, "{checks:#?}");

    assert!(install_units(&home, &[]));
    let checks = check_services(&setup, &mut running(&home), managed);
    let two = one(&checks, "leaf node service");
    assert_eq!(two.status, Status::Fail, "{two}");
    let table = format!("[nats_server] of {}", config.display());
    let owners = format!(
        "two owners of {}: an ants-nats service runs it, and `ants-node daemon` too, from {table}",
        leaf.display()
    );
    assert_eq!(two.detail, owners);
    let remove = if cfg!(target_os = "macos") {
        format!(
            "(launchctl bootout gui/$(id -u)/ants.nats || test $? -eq 3) && rm {}",
            home.join("Library/LaunchAgents/ants.nats.plist").display()
        )
    } else {
        format!(
            "systemctl --user disable --now ants-nats && rm {}",
            home.join(".config/systemd/user/ants-nats.service").display()
        )
    };
    assert_eq!(two.fix, [remove, format!("or remove {table}")]);
    std::fs::remove_dir_all(&home).unwrap();
}

#[cfg(unix)]
#[test]
fn the_keeper_service_fix_keeps_it_apart_from_the_keys_and_installs_no_daemon() {
    let home = ants_test_support::scratch_dir("doctor-keeper-service").canonicalize().unwrap();
    let team = home.join("auth");
    let hub = home.join("nats.conf");
    let creds = team.join("keeper.creds");
    let mut setup = Setup {
        nats: "nats://127.0.0.1:4222".to_owned(),
        creds: None,
        js_domain: None,
        human: None,
        config: home.join("config.toml"),
        leaf_config: home.join("leaf.conf"),
        hub_config: hub.clone(),
        nats_conf: None,
        harnesses: false,
        team: team.clone(),
        webhooks: home.join("no-webhooks.toml"),
        home: Some(home.clone()),
        worker: None,
    };
    let services = |uid| {
        Services::answering(&home, move |command| {
            let (ok, stdout) = match command {
                "id -u" => (uid, "501\n"),
                c if c.starts_with("launchctl print") => (false, ""),
                _ => (false, ""),
            };
            crate::service::Ran { ok, stdout: stdout.to_owned(), stderr: String::new() }
        })
    };
    auth::init(&team).unwrap();
    std::fs::write(&hub, "").unwrap();
    let checks = check_services(&setup, &mut services(true), None);
    let keeper = one(&checks, "keeper service");
    assert_eq!(keeper.status, Status::Skip, "no credentials: {keeper}");
    assert!(keeper.detail.contains("keeper.creds"), "{keeper}");
    std::fs::write(&creds, "").unwrap();
    let checks = check_services(&setup, &mut services(true), None);
    let keeper = one(&checks, "keeper service");
    assert_eq!(keeper.status, Status::Warn, "{keeper}");
    assert!(keeper.detail.contains("OS user that cannot read"), "{keeper}");
    assert_eq!(keeper.fix, check_keeper_isolation(&team, true).unwrap().fix);
    assert!(keeper.fix[0].contains("--no-daemon --no-nats --keeper CREDS"), "{keeper}");
    assert!(keeper.fix[0].contains("as that user"), "{keeper}");
    assert!(!keeper.fix[0].contains("--no-tasks"), "{keeper}");

    setup.team = home.join("no-team");
    let checks = check_services(&setup, &mut services(true), None);
    assert!(named(&checks, "keeper service").is_empty(), "no unit or local keys: {checks:#?}");
    if install_units(&home, &["--keeper", creds.to_str().unwrap()]) {
        let checks = check_services(&setup, &mut services(false), None);
        let keeper = one(&checks, "keeper service");
        if cfg!(target_os = "macos") {
            assert_eq!(keeper.status, Status::Warn, "{keeper}");
            assert_eq!(
                keeper.fix,
                [format!("scripts/install-units.sh --no-daemon --no-nats --keeper {}", creds.display())]
            );
        } else {
            assert_eq!(keeper.status, Status::Fail, "{keeper}");
            assert!(keeper.detail.contains("not running"), "{keeper}");
        }
    }
    std::fs::remove_dir_all(&home).unwrap();
}

#[cfg(unix)]
#[test]
fn doctor_warns_when_a_standalone_keeper_could_also_answer_the_services_tasks() {
    let home = ants_test_support::scratch_dir("doctor-task-owner").canonicalize().unwrap();
    let config = home.join("config.toml");
    let creds = home.join("keeper.creds");
    std::fs::write(&config, "[server]\nnats = 'nats://hub'\ncreds = 'server.creds'\n").unwrap();
    std::fs::write(&creds, "").unwrap();
    let team = home.join("auth");
    auth::init(&team).unwrap();
    std::fs::write(team.join("keeper.creds"), "").unwrap();
    let setup = Setup {
        nats: "nats://127.0.0.1:4222".to_owned(),
        creds: None,
        js_domain: None,
        human: None,
        config: config.clone(),
        leaf_config: home.join("leaf.conf"),
        hub_config: home.join("nats.conf"),
        nats_conf: None,
        harnesses: false,
        team,
        webhooks: home.join("no-webhooks.toml"),
        home: Some(home.clone()),
        worker: None,
    };
    std::fs::write(&setup.hub_config, "").unwrap();
    let checks = check_services(&setup, &mut running(&home), None);
    let keeper = one(&checks, "keeper service");
    assert!(keeper.fix[0].contains("--no-daemon --no-nats --keeper CREDS --no-tasks"), "{keeper}");
    let isolation =
        super::super::credentials::check_keeper_isolation_for_config(&setup.team, true, Some(&setup.config)).unwrap();
    assert!(isolation.fix[0].contains("--no-daemon --no-nats --keeper CREDS --no-tasks"), "{isolation}");
    if install_units(&home, &["--keeper", creds.to_str().unwrap(), "--config", config.to_str().unwrap()]) {
        let checks = check_services(&setup, &mut running(&home), None);
        assert!(named(&checks, "task keeper ownership").is_empty(), "{checks:#?}");
        let unit = if cfg!(target_os = "macos") {
            home.join("Library/LaunchAgents/ants.keeper.plist")
        } else {
            home.join(".config/systemd/user/ants-keeper.service")
        };
        let text = std::fs::read_to_string(&unit).unwrap();
        let text = if cfg!(target_os = "macos") {
            text.lines()
                .filter(|line| !line.contains("--config") && !line.contains(config.to_str().unwrap()))
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            text.replace(&format!(" --config \"{}\"", config.display()), "")
        };
        std::fs::write(&unit, text).unwrap();
        let checks = check_services(&setup, &mut running(&home), None);
        let ownership = one(&checks, "task keeper ownership");
        assert_eq!(ownership.status, Status::Warn, "{ownership}");
        assert!(ownership.fix[0].contains("--no-tasks"), "{ownership}");
    }
    std::fs::remove_dir_all(home).unwrap();
}
