//! Tests of an added ant's commit signing key: read from the Git options of its `env`, made, listed in the allowed
//! signers file and registered as it is added, then retired with its commits signed before staying verified, and the
//! same key back with a later add of the name.

use super::*;

fn env(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([("GIT_CONFIG_COUNT".to_owned(), pairs.len().to_string())]);
    for (n, (key, value)) in pairs.iter().enumerate() {
        env.insert(format!("GIT_CONFIG_KEY_{n}"), (*key).to_owned());
        env.insert(format!("GIT_CONFIG_VALUE_{n}"), (*value).to_owned());
    }
    env
}

/// Only Git signing with an SSH key in a file has a key made, its halves found from either; `~/` is the home.
#[test]
fn the_key_is_the_file_the_env_s_git_options_sign_with() {
    let home = Path::new("/home/u");
    let ssh = env(&[
        ("user.email", "dev-a@example.com"),
        ("GPG.Format", "ssh"),
        ("user.signingKey", "~/.ssh/dev-a_signing.pub"),
        ("gpg.ssh.allowedSignersFile", "~/.ssh/allowed_signers"),
    ]);
    assert_eq!(
        signing(&ssh, home),
        Some(Signing {
            public: home.join(".ssh/dev-a_signing.pub"),
            private: home.join(".ssh/dev-a_signing"),
            principal: Some("dev-a@example.com".to_owned()),
            allowed: Some(home.join(".ssh/allowed_signers")),
        })
    );
    let private = signing(&env(&[("gpg.format", "ssh"), ("user.signingkey", "/k/dev-a")]), home).unwrap();
    assert_eq!((private.public, private.private), (PathBuf::from("/k/dev-a.pub"), PathBuf::from("/k/dev-a")));
    assert_eq!(private.principal, None);
    for unsigned in [
        env(&[("user.signingkey", "/k/dev-a.pub")]),
        env(&[("gpg.format", "openpgp"), ("user.signingkey", "ABCDEF")]),
        env(&[("gpg.format", "ssh"), ("user.signingkey", "key::ssh-ed25519 AAAA")]),
        env(&[("gpg.format", "ssh")]),
        BTreeMap::new(),
    ] {
        assert_eq!(signing(&unsigned, home), None, "{unsigned:?}");
    }
}

/// Retiring marks every line naming the key valid only before then, options kept, other keys and comments untouched;
/// listing the key again replaces its lines with one valid at any time.
#[test]
fn the_allowed_signers_file_keeps_a_retired_key_for_earlier_commits_only() {
    let dir = ants_test_support::scratch_dir("allowed-signers");
    let path = dir.join("allowed_signers");
    let lines = [
        "# kept",
        "other@example.com ssh-ed25519 OTHER",
        "dev-a@example.com ssh-ed25519 BLOB",
        "dev-a@example.com namespaces=\"git\" ssh-ed25519 BLOB",
    ];
    write_lines(&path, &lines.map(str::to_owned)).unwrap();
    let at = "2026-12-18T07:50:00Z".parse().unwrap();
    assert_eq!(allow_before(&path, "BLOB", at).unwrap(), 2);
    let until = "valid-before=\"20261218075000Z\"";
    let retired = [
        lines[0].to_owned(),
        lines[1].to_owned(),
        format!("dev-a@example.com {until} ssh-ed25519 BLOB"),
        format!("dev-a@example.com namespaces=\"git\",{until} ssh-ed25519 BLOB"),
    ];
    assert_eq!(read_lines(&path).unwrap(), retired);
    let later = "2027-01-01T00:00:00Z".parse().unwrap();
    allow_before(&path, "BLOB", later).unwrap();
    assert_eq!(read_lines(&path).unwrap(), retired, "the first retirement stands");
    assert_eq!(allow_before(&path, "NONE", later).unwrap(), 0);

    allow(&path, "dev-a@example.com", "ssh-ed25519", "BLOB").unwrap();
    assert_eq!(read_lines(&path).unwrap(), [lines[0], lines[1], lines[2]]);
    allow(&dir.join("new/allowed_signers"), "dev-b@example.com", "ssh-ed25519", "B").unwrap();
    assert_eq!(read_lines(&dir.join("new/allowed_signers")).unwrap(), ["dev-b@example.com ssh-ed25519 B"]);
    ants_test_support::remove_scratch(&dir);
}

/// Git commits in `repo` with `env` at `date`, signing them; whether `git verify-commit` verifies the commit.
#[cfg(unix)]
fn commit_verifies(repo: &Path, env: &BTreeMap<String, String>, date: &str) -> bool {
    let git = |args: &[&str]| {
        std::process::Command::new("git")
            .args(args)
            .current_dir(repo)
            .envs(env)
            .env("GIT_COMMITTER_DATE", date)
            .env("GIT_AUTHOR_DATE", date)
            .output()
            .unwrap()
    };
    let committed = git(&["commit", "-q", "--allow-empty", "-m", date]);
    assert!(committed.status.success(), "{}", String::from_utf8_lossy(&committed.stderr));
    git(&["verify-commit", "HEAD"]).status.success()
}

/// An ant added gets a key, made here and listed, and the template's register command runs with its env; a commit it
/// signs verifies. Retired, the retire command runs, its earlier commits still verify and later ones do not; added
/// again, the same key signs and verifies.
#[cfg(unix)]
#[tokio::test]
async fn an_added_ant_signs_verified_commits_until_retired_and_again_once_back() {
    if !ants_test_support::have("git") || std::process::Command::new("ssh-keygen").arg("-?").output().is_err() {
        return;
    }
    let dir = ants_test_support::scratch_dir("commit-key").canonicalize().unwrap();
    let (home, repo, log) = (dir.join("home"), dir.join("repo"), dir.join("forge.log"));
    std::fs::create_dir_all(&repo).unwrap();
    let forge = dir.join("forge");
    ants_test_support::executable(&forge, "#!/bin/sh\necho \"$FORGE_CREDS $*\" >> \"$FORGE_LOG\"\n");
    let mut env = env(&[
        ("user.name", "dev-a"),
        ("user.email", "dev-a@example.com"),
        ("gpg.format", "ssh"),
        ("user.signingkey", "~/.ssh/dev-a_signing.pub"),
        ("gpg.ssh.allowedSignersFile", "~/.ssh/allowed_signers"),
        ("commit.gpgsign", "true"),
    ]);
    env.extend([
        ("FORGE_CREDS".to_owned(), "dev-a.creds".to_owned()),
        ("FORGE_LOG".to_owned(), arg(&log)),
        ("HOME".to_owned(), arg(&home)),
        ("GIT_CONFIG_NOSYSTEM".to_owned(), "1".to_owned()),
    ]);
    assert!(std::process::Command::new("git").args(["init", "-q"]).current_dir(&repo).status().unwrap().success());
    let commands = SigningKeyCommands {
        register: vec![arg(&forge), "key".to_owned(), "add".to_owned(), KEY.to_owned(), MANAGER.to_owned()],
        retire: vec![arg(&forge), "key".to_owned(), "remove".to_owned(), FINGERPRINT.to_owned(), ANT.to_owned()],
    };
    let (ant, lead) = (ants_test_support::user("dev-a"), ants_test_support::user("lead"));
    let (public, allowed) = (home.join(".ssh/dev-a_signing.pub"), home.join(".ssh/allowed_signers"));

    let said = provision(&ant, &lead, &env, &commands, &repo, &home).await.unwrap();
    assert!(said.starts_with(&format!("Its commit signing key {} was made", public.display())), "{said}");
    assert!(said.contains(&format!("listed for dev-a@example.com in {}", allowed.display())), "{said}");
    assert!(said.ends_with(&format!("and registered with `{} key add <key> <manager>`.", forge.display())), "{said}");
    assert!(home.join(".ssh/dev-a_signing").is_file());
    let (kind, blob) = public_key(&public).unwrap();
    assert_eq!(read_lines(&allowed).unwrap(), [format!("dev-a@example.com {kind} {blob}")]);
    assert_eq!(std::fs::read_to_string(&log).unwrap(), format!("dev-a.creds key add {} lead\n", public.display()));
    assert!(commit_verifies(&repo, &env, "2026-12-18T07:00:00Z"));

    let at = "2026-12-18T08:00:00Z".parse().unwrap();
    let said = retire(&ant, Some(&lead), &env, &commands, &repo, &home, at).await.unwrap();
    assert!(said.contains(&format!("valid in {} only for commits before now", allowed.display())), "{said}");
    assert!(said.contains("and retired with"), "{said}");
    let fingerprint = fingerprint(&public).await.unwrap();
    assert!(std::fs::read_to_string(&log).unwrap().ends_with(&format!("key remove {fingerprint} dev-a\n")));
    assert!(public.is_file(), "the key stays for a later add");
    let verify_earlier = std::process::Command::new("git")
        .args(["verify-commit", "HEAD"])
        .current_dir(&repo)
        .envs(&env)
        .output()
        .unwrap();
    assert!(verify_earlier.status.success(), "{}", String::from_utf8_lossy(&verify_earlier.stderr));
    assert!(!commit_verifies(&repo, &env, "2026-12-18T09:00:00Z"), "a commit after the retirement is refused");

    let said = provision(&ant, &lead, &env, &commands, &repo, &home).await.unwrap();
    assert!(said.starts_with(&format!("Its commit signing key {}, there already, signs again", public.display())));
    assert_eq!(public_key(&public).unwrap(), (kind.clone(), blob.clone()), "the same key");
    assert_eq!(read_lines(&allowed).unwrap(), [format!("dev-a@example.com {kind} {blob}")]);
    assert!(commit_verifies(&repo, &env, "2026-12-18T10:00:00Z"));

    let failing = SigningKeyCommands { register: vec!["/no/such/forge".to_owned()], retire: Vec::new() };
    let said = provision(&ant, &lead, &env, &failing, &repo, &home).await.unwrap();
    assert!(said.contains("but registering it with `/no/such/forge` failed"), "{said}");
    std::fs::remove_file(home.join(".ssh/dev-a_signing")).unwrap();
    let said = provision(&ant, &lead, &env, &commands, &repo, &home).await.unwrap();
    assert!(said.contains("does not exist: making it failed") && said.contains("without its private key"), "{said}");
    ants_test_support::remove_scratch(&dir);
}
