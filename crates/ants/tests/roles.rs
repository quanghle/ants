//! The independently installed CLI keeps its own help, version and configuration flags.

use std::process::Command;

#[test]
fn cli_help_and_version_name_the_cli_without_operator_flags() {
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).arg("--help").output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("--server") && help.contains("--creds") && help.contains("--colony"), "{help}");
    assert!(!help.contains("--nats") && !help.contains("--js-domain"), "{help}");
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).arg("--version").output().unwrap();
    assert!(output.status.success());
    assert!(String::from_utf8(output.stdout).unwrap().starts_with("ants "));
}

#[test]
fn cli_exposes_user_commands_without_operator_roles() {
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).arg("--help").output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    for command in [
        "ask",
        "reply",
        "inbox",
        "thread",
        "post",
        "notes",
        "react",
        "answer",
        "questions",
        "tools",
        "dead",
        "queue",
        "cancel",
        "withdraw",
        "channel",
        "attachment",
        "colony",
        "team",
        "task",
        "board",
        "milestone",
        "trail",
        "assistant",
        "remind",
        "status",
        "watch",
        "ant",
        "machines",
        "login",
        "renew",
        "keys",
        "doctor",
        "chat",
        "completions",
        "update",
    ] {
        assert!(
            help.lines().any(|line| line.trim_start().starts_with(command)
                && line.trim_start()[command.len()..].starts_with(char::is_whitespace)),
            "missing {command}: {help}"
        );
    }
    for command in ["daemon", "harness", "mcp", "signer", "leaf", "hook", "setup", "init"] {
        assert!(
            !help.lines().any(|line| line.trim_start().starts_with(command)
                && line.trim_start()[command.len()..].starts_with(char::is_whitespace)),
            "operator command {command}: {help}"
        );
    }
    assert!(help.lines().any(|line| line.trim_start().starts_with("notify")));
    assert!(help.lines().any(|line| line.trim_start().starts_with("spend")));
    assert!(help.lines().any(|line| line.trim_start().starts_with("digest")));
}

#[test]
fn chat_needs_a_terminal_instead_of_refusing_the_public_command() {
    let config = std::env::temp_dir().join(format!("ants-no-chat-config-{}", uuid::Uuid::new_v4()));
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).env("ANTS_CONFIG", config).arg("chat").output().unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("needs a terminal"), "{error}");
}

#[test]
fn shipped_commands_are_present_and_bare_ants_prints_help_without_a_terminal() {
    let help = Command::new(env!("CARGO_BIN_EXE_ants")).arg("--help").output().unwrap();
    let help = String::from_utf8(help.stdout).unwrap();
    for command in ["assistant", "completions"] {
        assert!(
            help.lines().any(|line| line.trim_start().starts_with(command)
                && line.trim_start()[command.len()..].starts_with(char::is_whitespace)),
            "{command}: {help}"
        );
    }
    let result = Command::new(env!("CARGO_BIN_EXE_ants")).output().unwrap();
    assert!(result.status.success());
    assert!(String::from_utf8(result.stdout).unwrap().contains("Usage:"));
}

#[test]
fn cli_writes_fail_at_once_without_a_service() {
    let directory = std::env::temp_dir().join(format!("ants-cli-offline-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let key = nkeys::KeyPair::new_user();
    let account = nkeys::KeyPair::new_account();
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let payload = serde_json::json!({"iss":account.public_key(),"sub":key.public_key(),"name":"alice","iat":u64::try_from(chrono::Utc::now().timestamp()).unwrap(),"nats":{"type":"user","tags":[],"version":2}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    let jwt = format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()));
    let creds = directory.join("alice.creds");
    std::fs::write(&creds, format!("-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n",key.seed().unwrap())).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_ants"))
        .args(["--server", "http://127.0.0.1:1", "--creds", creds.to_str().unwrap(), "ask", "@dev-a", "hello"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("127.0.0.1:1"), "{error}");
    assert!(!error.contains("reading service version"), "{error}");
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn ask_help_names_flags_and_refuses_unknown_options() {
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).args(["ask", "--help"]).output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    for flag in ["--wait", "--follow", "--attach", "--reply-to", "--timeout"] {
        assert!(help.contains(flag), "{flag}: {help}");
    }

    let output =
        Command::new(env!("CARGO_BIN_EXE_ants")).args(["ask", "--not-a-real-option", "@dev-a", "hi"]).output().unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr).unwrap().contains("unexpected argument"));
}

#[test]
fn independent_command_families_refuse_unknown_flags() {
    for command in ["thread", "notify", "spend", "digest", "team", "channel", "remind", "keys", "tools", "ant"] {
        let output = Command::new(env!("CARGO_BIN_EXE_ants")).args([command, "--unknown-option"]).output().unwrap();
        assert!(!output.status.success(), "{command}");
        assert!(String::from_utf8_lossy(&output.stderr).contains("unexpected argument"), "{command}");
    }
}

#[test]
fn thread_tldr_help_names_refresh_and_refuses_unknown_flags() {
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).args(["thread", "--help"]).output().unwrap();
    assert!(output.status.success());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("--new"), "{help}");
    for (args, reason) in [
        (vec!["thread", "tldr", "--unknown-option"], "unexpected argument"),
        (vec!["thread", "tldr", "--new", "thread", "value"], "takes only a thread"),
        (vec!["thread", "show", "--new", "thread"], "only applies to thread tldr"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_ants")).args(args).output().unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(reason),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[test]
fn ant_and_team_refuse_options_for_other_operations_before_connecting() {
    for (args, invalid) in [
        (vec!["ant", "retire", "bob", "--check"], "--check"),
        (vec!["ant", "pause", "bob", "--to", "mini"], "--to"),
        (vec!["ant", "restart", "bob", "--ignore-missing"], "--ignore-missing"),
        (vec!["team", "set", "core", "--lead", "alice", "--member", "bob"], "--member"),
        (vec!["team", "delete", "core", "--description", "ignored"], "--description"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_ants")).args(args).output().unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(invalid) && error.contains("operation"), "{error}");
    }
    let output = Command::new(env!("CARGO_BIN_EXE_ants")).args(["ant", "--help"]).output().unwrap();
    let help = String::from_utf8(output.stdout).unwrap();
    for flag in ["--steps", "--at-once", "--turns", "--wall", "--explore"] {
        assert!(help.contains(flag), "{flag}: {help}");
    }
}

#[test]
fn removing_an_explicit_local_key_needs_no_valid_credentials_or_service() {
    let directory = std::env::temp_dir().join(format!("ants-cli-remove-{}", uuid::Uuid::now_v7()));
    std::fs::create_dir(&directory).unwrap();
    let credentials = directory.join("invalid.creds");
    std::fs::write(&credentials, [0xff]).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_ants"))
        .args(["--server", "http://127.0.0.1:1", "--creds", credentials.to_str().unwrap(), "keys", "remove"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(!credentials.exists());
    std::fs::remove_dir(directory).unwrap();
}

#[test]
fn doctor_refuses_invalid_configuration_before_connecting() {
    let directory = std::env::temp_dir().join(format!("ants-cli-doctor-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let config = directory.join("config.toml");
    std::fs::write(&config, "[cli\n").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_ants"))
        .env("ANTS_CONFIG", &config)
        .args(["--server", "http://127.0.0.1:1", "doctor"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8(output.stderr).unwrap().contains("configuration: fail parsing"));
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn removing_an_explicit_colony_keeps_the_file_default_until_it_is_removed() {
    let directory = std::env::temp_dir().join(format!("ants-cli-colony-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let config = directory.join("config.toml");
    std::fs::write(
        &config,
        "[cli]\ncolony = 'home'\n[colonies.home]\nserver = 'http://home'\n[colonies.work]\nserver = 'http://work'\n",
    )
    .unwrap();
    let cli = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ants")).env("ANTS_CONFIG", &config).args(args).output().unwrap()
    };
    let output = cli(&["--colony", "work", "colony", "remove", "work"]);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(text.contains("colony = 'home'"), "{text}");
    std::fs::write(
        &config,
        "[cli]\ncolony = 'home'\n[colonies.home]\nserver = 'http://home'\n[colonies.work]\nserver = 'http://work'\n",
    )
    .unwrap();
    let output = cli(&["--colony", "work", "colony", "remove", "home"]);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(!text.contains("colony ="), "{text}");
    assert!(text.contains("[colonies.work]"), "{text}");
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn colony_profiles_are_local_and_keep_the_config_comments() {
    let directory = std::env::temp_dir().join(format!("ants-cli-colony-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let config = directory.join("config.toml");
    let creds = directory.join("alice.creds");
    let key = nkeys::KeyPair::new_user();
    let account = nkeys::KeyPair::new_account();
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let permissions = ants_proto::Permissions::for_user(&"alice".parse().unwrap(), ants_proto::Role::Human);
    let payload = serde_json::json!({"iss":account.public_key(),"sub":key.public_key(),"name":"alice","nats":{"type":"user","tags":[],"version":2,"pub":{"allow":permissions.publish}}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    let jwt = format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()));
    std::fs::write(&creds, format!("-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n")).unwrap();
    std::fs::write(
        &config,
        "# keep this\n[cli]\ncolony = 'old'\n[colonies.old]\nserver = 'http://old'\ncreds = 'old.creds'\n",
    )
    .unwrap();
    let cli = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ants")).env("ANTS_CONFIG", &config).args(args).output().unwrap()
    };
    let listed = cli(&["colony", "list", "--json"]);
    assert!(listed.status.success(), "{}", String::from_utf8_lossy(&listed.stderr));
    let row: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(row["name"], "old");
    assert_eq!(row["active"], true);
    let added = cli(&[
        "--server",
        "https://example.test",
        "--creds",
        creds.to_str().unwrap(),
        "colony",
        "add",
        "work",
        "--use",
    ]);
    assert!(added.status.success(), "{}", String::from_utf8_lossy(&added.stderr));
    let listed = cli(&["colony", "list", "--json"]);
    assert!(listed.status.success());
    let rows: Vec<serde_json::Value> =
        String::from_utf8(listed.stdout).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    let work = rows.iter().find(|row| row["name"] == "work").unwrap();
    assert_eq!(work["active"], true);
    assert_eq!(work["server"], "https://example.test");
    assert_eq!(work["human"], "alice");
    assert_eq!(work["role"], "human");
    assert_eq!(work["account"], account.public_key());
    let duplicate =
        cli(&["--server", "https://example.test", "--creds", creds.to_str().unwrap(), "colony", "add", "work"]);
    assert!(!duplicate.status.success());
    assert!(String::from_utf8_lossy(&duplicate.stderr).contains("already exists"));
    let removed = cli(&["colony", "remove", "work"]);
    assert!(removed.status.success(), "{}", String::from_utf8_lossy(&removed.stderr));
    let text = std::fs::read_to_string(&config).unwrap();
    assert!(text.starts_with("# keep this"));
    assert!(!text.contains("[colonies.work]") && !text.contains("colony ="));
    assert!(creds.exists());
    let used = cli(&["colony", "use", "missing"]);
    assert!(!used.status.success());
    assert!(String::from_utf8_lossy(&used.stderr).contains("not defined"));
    std::fs::remove_dir_all(directory).unwrap();
}
