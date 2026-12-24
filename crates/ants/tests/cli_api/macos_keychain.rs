//! macOS interoperability between the actual CLI writer and a separately signed standalone Anthub consumer.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn command(command: &mut Command) -> Output {
    timed(command, 10).output(command)
}

struct Run {
    output: Output,
    timed_out: bool,
}

impl Run {
    fn output(self, command: &Command) -> Output {
        assert!(
            !self.timed_out,
            "fixture command timed out: {command:?}: {}",
            String::from_utf8_lossy(&self.output.stderr)
        );
        self.output
    }
}

#[test]
fn fixture_deadlines_distinguish_timeout_from_exit_124() {
    let mut exits = Command::new("/bin/sh");
    exits.args(["-c", "exit 124"]);
    let exited = timed(&mut exits, 2);
    assert!(!exited.timed_out);
    assert_eq!(exited.output.status.code(), Some(124));
    let mut hangs = Command::new("/bin/sleep");
    hangs.arg("3");
    assert!(timed(&mut hangs, 1).timed_out);
}

#[test]
fn fixture_suppresses_keychain_interaction_only_for_the_ants_query() {
    let fixture = Fixture::new();
    let library = acl_library(&fixture.dir);
    let binary = fixture.dir.join("ants");
    copy(Path::new(env!("CARGO_BIN_EXE_ants")), &binary, "net.ants.test.fixture-initialization");
    let output = command(
        Command::new(binary)
            .env("HOME", &fixture.home)
            .env("DYLD_INSERT_LIBRARIES", &library)
            .env("ANTS_TEST_NO_INTERACTION", "1")
            .arg("--version"),
    );
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stdout).starts_with("ants "));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("fixture interaction"));
    let source = fixture.dir.join("lookup.c");
    let probe = fixture.dir.join("lookup");
    std::fs::write(
        &source,
        r#"#include <Security/Security.h>
int main(void) {
    Boolean allowed = false;
    if (SecKeychainSetUserInteractionAllowed(true)) return 3;
    CFStringRef service = CFStringCreateWithBytes(NULL, (const UInt8 *)"ants", 4, kCFStringEncodingUTF8, false);
    if (!service || !CFEqual(service, CFSTR("ants"))) return 2;
    CFRelease(service);
    if (SecKeychainGetUserInteractionAllowed(&allowed) || allowed) return 4;
    CFDictionaryRef query = CFDictionaryCreate(NULL, NULL, NULL, 0, &kCFTypeDictionaryKeyCallBacks,
                                                &kCFTypeDictionaryValueCallBacks);
    return SecItemCopyMatching(query, NULL) == errSecParam ? 0 : 1;
}
"#,
    )
    .unwrap();
    success(
        Command::new("/usr/bin/cc")
            .args(["-framework", "Security", "-framework", "CoreFoundation", "-o"])
            .arg(&probe)
            .arg(source),
    );
    let query = command(
        Command::new(probe)
            .env("HOME", &fixture.home)
            .env("DYLD_INSERT_LIBRARIES", &library)
            .env("ANTS_TEST_NO_INTERACTION", "1"),
    );
    assert!(query.status.success(), "{}", String::from_utf8_lossy(&query.stderr));
    assert!(query.stderr.is_empty(), "{}", String::from_utf8_lossy(&query.stderr));
}

fn timed(command: &mut Command, seconds: u32) -> Run {
    use std::io::Read;
    use std::process::Stdio;
    use std::time::{Duration, Instant};

    let mut child = command.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let stdout = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stdout.read_to_end(&mut bytes).unwrap();
        bytes
    });
    let stderr = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        stderr.read_to_end(&mut bytes).unwrap();
        bytes
    });
    let deadline = Instant::now() + Duration::from_secs(u64::from(seconds));
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return Run {
                output: Output { status, stdout: stdout.join().unwrap(), stderr: stderr.join().unwrap() },
                timed_out: false,
            };
        }
        if Instant::now() >= deadline {
            if let Err(error) = child.kill() {
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput, "{command:?}: {error}");
            }
            return Run {
                output: Output {
                    status: child.wait().unwrap(),
                    stdout: stdout.join().unwrap(),
                    stderr: stderr.join().unwrap(),
                },
                timed_out: true,
            };
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn success(process: &mut Command) -> String {
    let output = command(process);
    assert!(
        output.status.success(),
        "{process:?}: {} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn security(home: &Path, args: &[&str]) -> String {
    success(Command::new("/usr/bin/security").env("HOME", home).args(args))
}

fn sign(binary: &Path, id: &str) {
    success(Command::new("/usr/bin/codesign").args(["--force", "--sign", "-", "--identifier", id]).arg(binary));
}

fn cdhash(binary: &Path) -> String {
    let output = command(Command::new("/usr/bin/codesign").args(["--display", "--verbose=4"]).arg(binary));
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let text = String::from_utf8(output.stderr).unwrap();
    let hash = text.lines().find_map(|line| line.split_once("CDHash=")).unwrap().1;
    assert_eq!(hash.len(), 40);
    hash.to_owned()
}

fn copy(source: &Path, target: &Path, id: &str) {
    std::fs::copy(source, target).unwrap();
    sign(target, id);
}

fn consumer_binary() -> PathBuf {
    let binary = Path::new(env!("CARGO_BIN_EXE_ants"));
    let profile = binary.parent().unwrap();
    let target = profile.parent().unwrap();
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml");
    let mut process = Command::new(env!("CARGO"));
    process
        .args(["build", "--locked", "-q", "-p", "ants-device", "--example", "consumer", "--target-dir"])
        .arg(target)
        .arg("--manifest-path")
        .arg(manifest);
    let output = timed(&mut process, 180).output(&process);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    profile.join("examples/consumer")
}

fn acl_library(dir: &Path) -> PathBuf {
    let library = dir.join("acl.dylib");
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/cli_api/macos_keychain_acl.c");
    success(
        Command::new("/usr/bin/cc")
            .args(["-dynamiclib", "-framework", "Security", "-framework", "CoreFoundation", "-o"])
            .arg(&library)
            .arg(source),
    );
    library
}

fn acl(writer: &Path, home: &Path, library: &Path, keychain: &Path, key: &str, apps: &[&Path]) {
    let apps = apps.iter().map(|path| path.to_str().unwrap()).collect::<Vec<_>>().join("\n");
    let output = command(
        Command::new(writer)
            .env("HOME", home)
            .env("DYLD_INSERT_LIBRARIES", library)
            .env("ANTS_TEST_ACL_KEYCHAIN", keychain)
            .env("ANTS_TEST_ACL_KEY", key)
            .env("ANTS_TEST_ACL_APPS", apps)
            .arg("--version"),
    );
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert!(String::from_utf8_lossy(&output.stderr).contains("fixture ACL updated"), "{output:?}");
}

fn partition(home: &Path, path: &Path, key: &str, hashes: &[&str]) {
    let mut list = String::new();
    for hash in hashes {
        if !list.is_empty() {
            list.push(',');
        }
        list.push_str("cdhash:");
        list.push_str(hash);
    }
    partition_list(home, path, key, &list);
}

fn partition_list(home: &Path, path: &Path, key: &str, list: &str) {
    security(
        home,
        &[
            "set-generic-password-partition-list",
            "-a",
            key,
            "-s",
            "ants",
            "-S",
            list,
            "-k",
            "fixture-only",
            path.to_str().unwrap(),
        ],
    );
}

fn consumer(binary: &Path, home: &Path, creds: &Path) -> Output {
    command(Command::new(binary).env("HOME", home).args([
        "--creds",
        creds.to_str().unwrap(),
        "--origin",
        "https://anthub.example",
    ]))
}

fn denied(output: &Output) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("denied"), "{stderr}");
    assert!(stderr.contains("docs/auth.md#macos-grant-anthub-access"), "{stderr}");
    assert!(!stderr.contains("SecItem") && !stderr.contains("SU"), "{stderr}");
}

fn signed(output: &Output) {
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "signed\n");
    assert!(output.stderr.is_empty());
}

fn ants_read(binary: &Path, home: &Path, creds: &Path, library: &Path) -> Run {
    timed(
        Command::new(binary)
            .env("HOME", home)
            .env("ANTS_CONFIG", home.join("config.toml"))
            .env("DYLD_INSERT_LIBRARIES", library)
            .env("ANTS_TEST_NO_INTERACTION", "1")
            .args(["--server", "http://127.0.0.1:1", "--creds", creds.to_str().unwrap(), "login", "list"]),
        10,
    )
}

fn writer_read(run: &Run) {
    assert!(!run.timed_out, "{}", String::from_utf8_lossy(&run.output.stderr));
    let output = &run.output;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.to_ascii_lowercase().contains("connection"), "{stderr}");
    assert!(!stderr.contains("reading the macOS keychain"), "{stderr}");
}

fn writer_did_not_reach_network(run: &Run) {
    let stderr = String::from_utf8_lossy(&run.output.stderr);
    assert!(!stderr.to_ascii_lowercase().contains("connection"), "{stderr}");
}

fn stored_key<'a>(contents: &'a str, name: &str) -> &'a str {
    let marker = format!("BEGIN {name}");
    contents.lines().skip_while(|line| !line.contains(&marker)).nth(1).unwrap()
}

fn setup_keychain(home: &Path, keychain: &Path) {
    std::fs::create_dir_all(keychain.parent().unwrap()).unwrap();
    std::fs::create_dir_all(home.join("Library/Preferences")).unwrap();
    security(home, &["create-keychain", "-p", "fixture-only", keychain.to_str().unwrap()]);
    security(home, &["list-keychains", "-s", keychain.to_str().unwrap()]);
    security(home, &["default-keychain", "-s", keychain.to_str().unwrap()]);
    security(home, &["lock-keychain", keychain.to_str().unwrap()]);
    security(home, &["unlock-keychain", "-p", "fixture-only", keychain.to_str().unwrap()]);
    let default = success(
        Command::new("/bin/sh")
            .env("HOME", home)
            .args(["-c", "security default-keychain | sed -E 's/^ *\"(.*)\"$/\\1/'"]),
    );
    assert_eq!(Path::new(default.trim()), keychain);
}

struct Fixture {
    dir: PathBuf,
    home: PathBuf,
    keychain: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::fs::canonicalize(ants_test_support::scratch_dir("cli-macos-keychain-grant")).unwrap();
        let home = dir.join("home");
        let keychain = home.join("Library/Keychains/grant.keychain-db");
        let fixture = Self { dir, home, keychain };
        setup_keychain(&fixture.home, &fixture.keychain);
        fixture
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.keychain.exists() {
            let output = command(
                Command::new("/usr/bin/security").env("HOME", &self.home).arg("delete-keychain").arg(&self.keychain),
            );
            if !output.status.success() {
                eprintln!("fixture keychain cleanup: {}", String::from_utf8_lossy(&output.stderr));
            }
        }
        ants_test_support::remove_scratch(&self.dir);
    }
}

async fn login(ants: &Path, home: &Path, target: &Path, library: Option<&Path>) -> String {
    use nkeys::KeyPair;
    use serde_json::json;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let account = KeyPair::new_account();
    let public = account.public_key();
    let signer = KeyPair::from_seed(&account.seed().unwrap()).unwrap();
    let fake = tokio::spawn(async move {
        let (_, _, request) = super::registration_exchange(&listener, 200, r#"{"id":"reg","state":"pending"}"#).await;
        let request: ants_proto::api::RegistrationRequest = serde_json::from_slice(&request).unwrap();
        let ants_proto::api::RegistrationRequest::Native(native) = request else { panic!("not native") };
        let requested = KeyPair::from_public_key(&native.request.public_key).unwrap();
        let signed = super::jwt(&signer, &requested, "alice", false);
        let sender = nkeys::XKey::new();
        let recipient = nkeys::XKey::from_public_key(&native.request.reply_xkey).unwrap();
        let sealed = sender
            .seal(&serde_json::to_vec(&ants_proto::LoginAnswer::Signed { jwt: signed }).unwrap(), &recipient)
            .unwrap();
        let reply = ants_proto::LoginReply {
            name: native.request.name,
            public_key: native.request.public_key.clone(),
            sender: sender.public_key(),
            sealed: data_encoding::BASE64URL_NOPAD.encode(&sealed),
        };
        let response = json!({"id":"reg","state":"native","reply":reply});
        super::registration_exchange(&listener, 200, &response.to_string()).await;
        native.request.public_key
    });
    let server = format!("http://{address}");
    let output = tokio::task::spawn_blocking({
        let ants = ants.to_owned();
        let home = home.to_owned();
        let target = target.to_owned();
        let library = library.map(Path::to_owned);
        move || {
            let mut process = Command::new(&ants);
            process.env("HOME", &home).env("ANTS_CONFIG", home.join("config.toml")).args([
                "--server",
                &server,
                "--creds",
                target.to_str().unwrap(),
                "login",
                "--name",
                "alice",
                "--account",
                &public,
                "--store-key",
            ]);
            if let Some(library) = library {
                process.env("DYLD_INSERT_LIBRARIES", library).env("ANTS_TEST_ACL_WRITER", &ants);
            }
            command(&mut process)
        }
    })
    .await
    .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    fake.await.unwrap()
}

#[tokio::test]
async fn cli_login_store_key_grants_an_independently_signed_anthub_consumer() {
    let fixture = Fixture::new();
    let dir = &fixture.dir;
    let home = &fixture.home;
    let keychain = &fixture.keychain;
    let ants = dir.join("ants");
    let writer = dir.join("writer");
    let anthub = dir.join("anthub");
    let consumer_source = consumer_binary();
    let library = acl_library(dir);
    copy(Path::new(env!("CARGO_BIN_EXE_ants")), &writer, "net.ants.test.writer-a");
    copy(Path::new(env!("CARGO_BIN_EXE_ants")), &ants, "net.ants.test.writer-a");
    copy(&consumer_source, &anthub, "net.ants.test.consumer-a");
    let ants_hash = cdhash(&ants);
    let anthub_hash = cdhash(&anthub);
    assert_eq!(cdhash(&writer), ants_hash);
    let target = home.join("alice.creds");
    let baseline = login(&ants, home, &target, None).await;
    let contents = std::fs::read_to_string(&target).unwrap();
    assert!(contents.contains(&baseline));
    assert!(contents.contains("Ants reads it; Anthub can read it\nonly after an explicit OS-store grant"));
    assert!(contents.contains("docs/auth.md#macos-grant-anthub-access"));
    assert!(contents.contains("only ants reads it"));
    denied(&consumer(&anthub, home, &target));
    writer_read(&ants_read(&ants, home, &target, &library));
    eprintln!("unmodified Ants-written item: Anthub denied, Ants reached the network");
    partition(home, keychain, &baseline, &[&ants_hash, &anthub_hash]);
    denied(&consumer(&anthub, home, &target));
    writer_read(&ants_read(&ants, home, &target, &library));
    eprintln!("unmodified Ants-written item, partition-only grant: Anthub denied, Ants reached the network");

    let target = home.join("alice-grant.creds");
    let key = login(&ants, home, &target, Some(&library)).await;
    assert_ne!(key, baseline);
    let contents = std::fs::read_to_string(&target).unwrap();
    assert_eq!(stored_key(&contents, "ANTS STORED NKEY"), key);
    assert_ne!(stored_key(&contents, "ANTS STORED XKEY"), key);
    assert!(!contents.contains("BEGIN USER NKEY SEED") && !contents.contains("BEGIN ANTS XKEY SEED"));
    let grant = |apps: &[&Path], hashes: &[&str]| {
        acl(&writer, home, &library, keychain, &key, apps);
        partition(home, keychain, &key, hashes);
    };
    denied(&consumer(&anthub, home, &target));
    writer_read(&ants_read(&ants, home, &target, &library));
    eprintln!("Ants-written item with fixture-opened owner ACL: Anthub denied, Ants reached the network");
    // Preserve a stable trusted path for later ACL edits when the installed Ants path is replaced.
    acl(&ants, home, &library, keychain, &key, &[&writer, &ants]);

    grant(&[&writer, &ants, &anthub], &[&ants_hash]);
    denied(&consumer(&anthub, home, &target));
    eprintln!("ACL-only grant: Anthub denied");

    grant(&[&writer, &ants], &[&ants_hash, &anthub_hash]);
    denied(&consumer(&anthub, home, &target));
    eprintln!("partition-only grant: Anthub denied");

    grant(&[&writer, &ants, &anthub], &[&anthub_hash]);
    signed(&consumer(&anthub, home, &target));
    writer_did_not_reach_network(&ants_read(&ants, home, &target, &library));
    eprintln!("Anthub-only partition: Anthub signed, Ants did not reach the network");

    partition(home, keychain, &key, &[&ants_hash, &anthub_hash]);
    signed(&consumer(&anthub, home, &target));
    writer_read(&ants_read(&ants, home, &target, &library));
    eprintln!("documented Ants+Anthub partition: Anthub signed, Ants reached the network");
    partition_list(home, keychain, &key, &format!("apple-tool:,apple:,cdhash:{ants_hash},cdhash:{anthub_hash}"));
    signed(&consumer(&anthub, home, &target));
    writer_read(&ants_read(&ants, home, &target, &library));
    eprintln!("optional Apple-tool partitions: Anthub signed, Ants reached the network");
    partition(home, keychain, &key, &[&ants_hash, &anthub_hash]);
    copy(&consumer_source, &anthub, "net.ants.test.consumer-a");
    copy(Path::new(env!("CARGO_BIN_EXE_ants")), &ants, "net.ants.test.writer-a");
    assert_eq!(cdhash(&anthub), anthub_hash);
    assert_eq!(cdhash(&ants), ants_hash);
    signed(&consumer(&anthub, home, &target));
    writer_read(&ants_read(&ants, home, &target, &library));
    eprintln!("identical replacements: Anthub signed, Ants reached the network");

    sign(&anthub, "net.ants.test.consumer-b");
    let new_anthub_hash = cdhash(&anthub);
    assert_ne!(new_anthub_hash, anthub_hash);
    denied(&consumer(&anthub, home, &target));
    grant(&[&writer, &ants, &anthub], &[&ants_hash, &new_anthub_hash]);
    signed(&consumer(&anthub, home, &target));
    eprintln!("changed Anthub: denied, then signed after fresh grant");

    sign(&ants, "net.ants.test.writer-b");
    let new_ants_hash = cdhash(&ants);
    assert_ne!(new_ants_hash, ants_hash);
    signed(&consumer(&anthub, home, &target));
    writer_did_not_reach_network(&ants_read(&ants, home, &target, &library));
    grant(&[&writer, &ants, &anthub], &[&new_ants_hash, &new_anthub_hash]);
    writer_read(&ants_read(&ants, home, &target, &library));
    signed(&consumer(&anthub, home, &target));
    eprintln!("changed Ants: Anthub still signed; Ants did not reach the network, then did after fresh grant");
}
