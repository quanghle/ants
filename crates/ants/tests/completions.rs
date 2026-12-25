//! The independent CLI registers and answers shell completions for its own commands.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn scratch() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("ants-cli-completions-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn run(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_ants"))
        .args(args)
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("ANTS_CONFIG", home.join("config.toml"))
        .env_remove("ANTS_CREDS")
        .env_remove("ANTS_COLONY")
        .env_remove("ANTS_SERVER")
        .env_remove("XDG_DATA_HOME")
        .env_remove("XDG_CONFIG_HOME")
        .output()
        .unwrap()
}

fn complete(home: &Path, words: &[&str]) -> Vec<String> {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ants"));
    command
        .arg("--")
        .args(words)
        .env("HOME", home)
        .env("USERPROFILE", home)
        .env("ANTS_CONFIG", home.join("config.toml"))
        .env_remove("ANTS_CREDS")
        .env_remove("ANTS_COLONY")
        .env_remove("ANTS_SERVER")
        .env("ANTS_COMPLETE", "bash")
        .env("_CLAP_IFS", "\n")
        .env("_CLAP_COMPLETE_INDEX", (words.len() - 1).to_string());
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(output.stderr.is_empty(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap().lines().map(str::to_owned).collect()
}

#[test]
fn prints_shell_registration_and_answers_the_independent_parser() {
    let home = scratch();
    for (shell, marker) in [("bash", "_clap_complete_ants"), ("zsh", "#compdef ants"), ("fish", "--command ants")] {
        let output = run(&home, &["completions", shell]);
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let script = String::from_utf8(output.stdout).unwrap();
        assert!(script.contains(marker) && script.contains("ANTS_COMPLETE"), "{shell}: {script}");
        assert!(script.contains(env!("CARGO_BIN_EXE_ants")), "{shell}: {script}");
        if shell == "zsh" {
            assert!(script.contains("_clap_dynamic_completer_ants"), "{script}");
        }
    }
    let candidates = complete(&home, &["ants", "co"]);
    assert!(candidates.contains(&"completions".to_owned()), "{candidates:?}");
    for missing in ["daemon", "harness", "setup", "init", "signer", "mcp"] {
        assert!(!complete(&home, &["ants", missing]).contains(&missing.to_owned()), "{missing}");
    }
    assert_eq!(complete(&home, &["ants", "completions", "fi"]), ["fish"]);
    assert_eq!(complete(&home, &["ants", "thread", "sh"]), ["show"]);
    assert_eq!(complete(&home, &["ants", "thread", "se"]), ["search"]);
    assert_eq!(complete(&home, &["ants", "thread", "li"]), ["list"]);
    assert_eq!(complete(&home, &["ants", "thread", "ti"]), ["title"]);
    assert_eq!(complete(&home, &["ants", "thread", "unm"]), ["unmute"]);
    assert_eq!(complete(&home, &["ants", "task", "rea"]), ["ready"]);
    assert_eq!(complete(&home, &["ants", "board", "ta"]), ["tasks"]);
    assert_eq!(complete(&home, &["ants", "board", "bl"]), ["blockers"]);
    assert_eq!(complete(&home, &["ants", "channel", "li"]), ["list"]);
    assert_eq!(complete(&home, &["ants", "channel", "not"]), ["notify"]);
    assert_eq!(complete(&home, &["ants", "team", "cre"]), ["create"]);
    assert_eq!(complete(&home, &["ants", "notify", "sn"]), ["snooze"]);
    assert_eq!(complete(&home, &["ants", "keys", "uns"]), ["unstore"]);
    assert_eq!(complete(&home, &["ants", "remind", "cl"]), ["clear"]);
    assert_eq!(complete(&home, &["ants", "post", "#channel", "--att"]), ["--attach"]);
    assert_eq!(complete(&home, &["ants", "dead", "li"]), ["list"]);
    assert_eq!(complete(&home, &["ants", "colony", "se"]), ["set"]);
    assert_eq!(complete(&home, &["ants", "attachment", "ge"]), ["get"]);
    assert_eq!(complete(&home, &["ants", "ant", "or"]), ["orders"]);
    assert_eq!(complete(&home, &["ants", "ant", "mo"]), ["move", "moves"]);
    assert_eq!(complete(&home, &["ants", "ant", "move"]), ["move", "moves"]);
    assert_eq!(complete(&home, &["ants", "ant", "moves"]), ["moves"]);
    assert_eq!(complete(&home, &["ants", "ant", "av"]), ["avatar"]);
    let candidates = complete(&home, &["ants", "trail", "ru"]);
    assert!(candidates.contains(&"run".to_owned()) && candidates.contains(&"runs".to_owned()), "{candidates:?}");
    assert_eq!(complete(&home, &["ants", "ask", "--rep"]), ["--reply-to"]);
    assert_eq!(complete(&home, &["ants", "react", "00000000-0000-0000-0000-000000000000", "e"]), ["eyes"]);
    let candidates = complete(&home, &["ants", "--co"]);
    assert!(candidates.contains(&"--colony".to_owned()), "{candidates:?}");
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn offers_operations_added_by_the_remaining_public_commands() {
    let home = scratch();
    for (command, operations) in [
        ("channel", &["create", "delete"][..]),
        ("team", &["repair"][..]),
        ("board", &["create", "set", "pause", "resume"][..]),
        (
            "task",
            &[
                "history",
                "add-reference",
                "remove-reference",
                "add-dependency",
                "remove-dependency",
                "defer",
                "undefer",
                "accept",
                "reopen",
                "note",
                "supply-input",
                "handoff",
                "hold",
                "resume",
                "abandon",
            ][..],
        ),
        (
            "milestone",
            &[
                "list",
                "show",
                "create",
                "invite",
                "accept",
                "decline",
                "leave",
                "remove",
                "scope-add",
                "blocker",
                "target",
                "attest-containment",
                "resolve-disarm",
                "activate",
                "freeze",
                "complete",
                "focus",
                "policy",
                "exception",
                "candidate",
                "carryover",
                "resolve-late-merge",
            ][..],
        ),
        ("assistant", &["show", "set", "clear", "allow", "confirm", "seal", "enable", "disable", "key"][..]),
        ("trail", &["save", "start", "rm", "map", "credit", "place", "rate", "ratings"][..]),
    ] {
        let candidates = complete(&home, &["ants", command, ""]);
        for operation in operations {
            assert!(candidates.iter().any(|candidate| candidate == operation), "{command} {operation}: {candidates:?}");
        }
    }
    assert_eq!(complete(&home, &["ants", "task", "add-r"]), ["add-reference"]);
    assert_eq!(complete(&home, &["ants", "milestone", "resolve-l"]), ["resolve-late-merge"]);
    assert_eq!(complete(&home, &["ants", "assistant", "con"]), ["confirm"]);
    assert_eq!(complete(&home, &["ants", "trail", "sav"]), ["save"]);
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn installs_per_user_and_replaces_an_old_script() {
    let home = scratch();
    let xdg = home.join("data");
    let mut command = Command::new(env!("CARGO_BIN_EXE_ants"));
    command
        .args(["completions", "--install", "bash"])
        .env("HOME", &home)
        .env("USERPROFILE", &home)
        .env("XDG_DATA_HOME", &xdg);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stdout).contains("installed"), "{output:?}");
    let path = xdg.join("bash-completion/completions/ants");
    let script = std::fs::read_to_string(&path).unwrap();
    assert!(script.contains("ANTS_COMPLETE") && script.contains(env!("CARGO_BIN_EXE_ants")), "{script}");
    let again = command.output().unwrap();
    assert!(again.status.success());
    assert!(String::from_utf8_lossy(&again.stdout).contains("up to date"), "{again:?}");
    std::fs::write(&path, "legacy shell registration").unwrap();
    let again = command.output().unwrap();
    assert!(again.status.success());
    assert!(String::from_utf8_lossy(&again.stdout).contains("updated"), "{again:?}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), script);
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn local_profiles_and_ants_complete_without_a_service() {
    let home = scratch();
    std::fs::write(home.join("config.toml"), "[colonies.work]\nserver = 'http://127.0.0.1:1'\n[colonies.home]\nserver = 'http://127.0.0.1:2'\n[[ant]]\nname = 'dev-a'\n").unwrap();
    assert_eq!(complete(&home, &["ants", "--colony", "w"]), ["work"]);
    assert_eq!(complete(&home, &["ants", "ask", "@d"]), ["@dev-a"]);
    assert_eq!(complete(&home, &["ants", "queue", "d"]), ["dev-a"]);
    assert_eq!(complete(&home, &["ants", "colony", "use", "w"]), ["work"]);
    assert!(complete(&home, &["ants", "post", "missing"]).is_empty());
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn registration_errors_name_the_shell_and_never_emit_an_operator_script() {
    let home = scratch();
    let output = run(&home, &["completions", "powershell"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid value"), "{output:?}");
    let output = run(&home, &["completions"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("SHELL"), "{output:?}");
    std::fs::remove_dir_all(home).unwrap();
}

#[test]
fn dynamic_values_use_the_explicit_http_service_and_device() {
    use std::io::{Read as _, Write as _};
    let home = scratch();
    let key = nkeys::KeyPair::new_user();
    let account = nkeys::KeyPair::new_account();
    let header = data_encoding::BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let now = u64::try_from(chrono::Utc::now().timestamp()).unwrap();
    let payload = serde_json::json!({"iss":account.public_key(),"sub":key.public_key(),"name":"alice","iat":now,"nats":{"type":"user","tags":[],"version":2}});
    let signed = format!("{header}.{}", data_encoding::BASE64URL_NOPAD.encode(payload.to_string().as_bytes()));
    let jwt = format!("{signed}.{}", data_encoding::BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()));
    let creds = home.join("alice.creds");
    std::fs::write(&creds, format!("-----BEGIN NATS USER JWT-----\n{jwt}\n------END NATS USER JWT------\n\n-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n", key.seed().unwrap())).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server_url = format!("http://{address}");
    let account_name = account.public_key();
    let server = std::thread::spawn(move || {
        for route in ["ants", "messages", "messages", "messages"] {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(std::time::Duration::from_secs(5))).unwrap();
            let mut request = Vec::new();
            let mut byte = [0];
            while !request.ends_with(b"\r\n\r\n") {
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
            }
            let request = String::from_utf8(request).unwrap();
            let expected = format!("/v1/colonies/{account_name}/{route}");
            assert!(request.starts_with(&format!("GET {expected} HTTP/1.1")), "{request}");
            assert!(request.contains("authorization: Ants-Device"), "{request}");
            assert!(request.contains("x-ants-signature"), "{request}");
            let body = if route == "ants" {
                r#"{"items":[{"ant":"dev-a"},{"ant":"dev-b"}],"next_cursor":null}"#
            } else {
                r#"{"items":[{"id":"01a00000-0000-0000-0000-000000000002","thread_id":"01a00000-0000-0000-0000-000000000001"}],"next_cursor":null}"#
            };
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                .unwrap();
        }
    });
    for (words, expected) in [
        (vec!["ask", "@d"], vec!["@dev-a", "@dev-b"]),
        (
            vec!["withdraw", "dev-a", "01a"],
            vec!["01a00000-0000-0000-0000-000000000001", "01a00000-0000-0000-0000-000000000002"],
        ),
        (
            vec!["withdraw", "dev-a", "01a00000-0000-0000-0000-000000000001", "01a"],
            vec!["01a00000-0000-0000-0000-000000000002"],
        ),
        (
            vec!["withdraw", "dev-a", "01a00000-0000-0000-0000-000000000002", "--thread", "01a"],
            vec!["01a00000-0000-0000-0000-000000000001"],
        ),
    ] {
        let mut args = vec!["--", "ants", "--server", &server_url, "--creds", creds.to_str().unwrap()];
        args.extend(words);
        let output = Command::new(env!("CARGO_BIN_EXE_ants"))
            .args(&args)
            .env("HOME", &home)
            .env("USERPROFILE", &home)
            .env("ANTS_CONFIG", home.join("config.toml"))
            .env("ANTS_COMPLETE", "bash")
            .env("_CLAP_IFS", "\n")
            .env("_CLAP_COMPLETE_INDEX", (args.len() - 2).to_string())
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert!(output.stderr.is_empty(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(String::from_utf8(output.stdout).unwrap().lines().collect::<Vec<_>>(), expected);
    }
    server.join().unwrap();
    std::fs::remove_dir_all(home).unwrap();
}
