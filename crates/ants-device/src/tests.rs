//! Contract, snapshot, failure and redaction tests for standalone device signing.

use std::fs;
use std::sync::{Arc, Mutex};

use ants_proto::{DeviceId, Permissions, Role};
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde_json::{Value, json};

use super::*;

struct Fixture {
    path: PathBuf,
    config: PathBuf,
    account: KeyPair,
    user: KeyPair,
    device: DeviceId,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("ants-device-{}-{name}", std::process::id()));
        fs::create_dir_all(&path).unwrap();
        Self {
            config: path.join("config.toml"),
            path: path.join("alice.creds"),
            account: KeyPair::new_account(),
            user: KeyPair::new_user(),
            device: DeviceId::generate(),
        }
    }

    fn jwt(
        &self,
        user: &KeyPair,
        account: &KeyPair,
        exp: Option<u64>,
        device: Option<DeviceId>,
        human: bool,
    ) -> String {
        let name = "alice".parse::<UserId>().unwrap();
        let permissions = Permissions::for_user(&name, if human { Role::Human } else { Role::Ant });
        let mut tags = vec![];
        if let Some(device) = device {
            tags.push(device.tag());
        }
        let mut body = json!({
            "iss": account.public_key(), "sub": user.public_key(), "name": "alice", "iat": 1700000000,
            "nats": {"type": "user", "pub": {"allow": permissions.publish}, "sub": {"allow": permissions.subscribe}, "tags": tags}
        });
        if let Some(exp) = exp {
            body["exp"] = exp.into();
        }
        jwt(account, &body)
    }

    fn with_claim(&self, token: &str, name: &str, value: Value) -> String {
        let payload = token.split('.').nth(1).unwrap();
        let mut body: Value = serde_json::from_slice(&BASE64URL_NOPAD.decode(payload.as_bytes()).unwrap()).unwrap();
        body[name] = value;
        jwt(&self.account, &body)
    }

    fn inline(&self, jwt: &str, user: &KeyPair) {
        fs::write(&self.path, creds::text(jwt, &user.seed().unwrap())).unwrap();
    }

    fn stored(&self, jwt: &str, key: &KeyPair) {
        fs::write(&self.path, creds::stored_text(jwt, &key.public_key())).unwrap();
    }

    fn managed(&self, forge: Option<&str>) {
        let forge = forge.map_or_default(|forge| format!("forge = \"{forge}\"\n"));
        fs::write(&self.config, format!("[cli]\n{forge}creds = \"alice.creds\"\n")).unwrap();
    }

    fn source(&self) -> Source {
        Source::File(self.path.clone())
    }
    fn managed_source(&self, colony: Option<&str>) -> Source {
        Source::Managed { config: self.config.clone(), colony: colony.map(str::to_owned) }
    }

    fn runtime(&self, store: Arc<dyn Store>) -> Runtime<'static> {
        Runtime { home: self.path.parent().unwrap().to_owned(), store, clock: &fixed, timeout: Duration::from_secs(2) }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.path.parent().unwrap());
    }
}

fn fixed() -> Result<u64, Error> {
    Ok(1_700_000_001)
}

fn jwt(account: &KeyPair, body: &Value) -> String {
    let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(&serde_json::to_vec(body).unwrap()));
    format!("{signed}.{}", BASE64URL_NOPAD.encode(&account.sign(signed.as_bytes()).unwrap()))
}

#[derive(Default)]
struct TestStore {
    calls: Mutex<Vec<String>>,
    response: Mutex<Option<Result<Option<String>, Error>>>,
    replace: Mutex<Option<Box<dyn Fn() + Send>>>,
}

impl TestStore {
    fn new(response: Result<Option<String>, Error>) -> Arc<Self> {
        Arc::new(Self { response: Mutex::new(Some(response)), ..Self::default() })
    }
}

impl Store for TestStore {
    fn get(&self, key: &str) -> Result<Option<String>, Error> {
        self.calls.lock().unwrap().push(key.to_owned());
        if let Some(replace) = self.replace.lock().unwrap().take() {
            replace();
        }
        self.response.lock().unwrap().take().unwrap_or(Ok(None))
    }
}

#[test]
fn anthub_8e06c8c_statement_vectors_and_signatures() {
    let vectors: Value = serde_json::from_str(include_str!("../tests/fixtures/anthub-8e06c8c.json")).unwrap();
    for vector in vectors.as_array().unwrap() {
        let origin = vector["origin"].as_str().unwrap();
        let at = vector["at"].as_u64().unwrap();
        let protocol = vector["protocol"].as_u64().map(|v| u32::try_from(v).unwrap());
        let bytes = statement(origin, at, protocol);
        assert_eq!(bytes, vector["statement"].as_str().unwrap().as_bytes());
        let key = KeyPair::new_user();
        let signature = key.sign(&bytes).unwrap();
        assert!(key.verify(vector["statement"].as_str().unwrap().as_bytes(), &signature).is_ok());
    }
    assert_eq!(
        statement("https://hub.example", 1_700_000_000, None),
        b"anthub-sign-in\nhttps://hub.example\n1700000000"
    );
    assert_eq!(
        statement("https://anthub.example", 1_700_000_000, None),
        b"anthub-sign-in\nhttps://anthub.example\n1700000000"
    );
    assert_eq!(
        statement("https://anthub.example:8443", 1_700_000_001, Some(2)),
        b"anthub-sign-in\nhttps://anthub.example:8443\n1700000001\nprotocol=2"
    );
    let f = Fixture::new("vector");
    let token = f.jwt(&f.user, &f.account, None, None, false);
    f.inline(&token, &f.user);
    let selection = select(f.source()).unwrap();
    let proof =
        sign_in_in(&selection, "https://anthub.example:8443", Some(2), &f.runtime(TestStore::new(Ok(None)))).unwrap();
    assert_eq!(proof.jwt(), token);
    assert_eq!(proof.at(), 1_700_000_001);
    assert_eq!(proof.protocol(), Some(2));
    assert!(
        f.user
            .verify(b"anthub-sign-in\nhttps://anthub.example:8443\n1700000001\nprotocol=2", proof.signature())
            .is_ok()
    );
    for changed in [
        b"anthub-sign-in\nhttps://evil.example:8443\n1700000001\nprotocol=2".as_slice(),
        b"anthub-sign-in\nhttps://anthub.example:8443\n1700000002\nprotocol=2",
        b"anthub-sign-in\nhttps://anthub.example:8443\n1700000001\nprotocol=3",
    ] {
        assert!(f.user.verify(changed, proof.signature()).is_err());
    }
}

#[test]
fn manual_inline_stored_and_no_xkey_lookup() {
    let f = Fixture::new("manual");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.inline(&token, &f.user);
    let selection = select(f.source()).unwrap();
    assert_eq!(selection.issuer(), f.account.public_key());
    assert_eq!(selection.member().as_str(), "alice");
    assert_eq!(selection.device(), Some(f.device));
    assert_eq!(selection.subject(), None);
    let store = TestStore::new(Ok(None));
    assert!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())).is_ok());
    assert!(store.calls.lock().unwrap().is_empty());
    f.stored(&token, &f.user);
    let selection = select(f.source()).unwrap();
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    let text = fs::read_to_string(&f.path).unwrap() + &creds::xkey_block(creds::Seed::Stored("XSENTINEL"));
    fs::write(&f.path, text).unwrap();
    assert!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())).is_ok());
    assert_eq!(*store.calls.lock().unwrap(), [f.user.public_key()]);
}

#[test]
fn managed_default_named_and_two_identities_have_no_fallback() {
    let f = Fixture::new("managed");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.stored(&token, &f.user);
    f.managed(Some("https://anthub.example"));
    let selected = select(f.managed_source(None)).unwrap();
    assert_eq!(selected.forge(), Some("https://anthub.example"));
    assert_eq!(selected.profile(), None);
    assert_eq!(
        sign_in_in(&selected, "https://other.example", None, &f.runtime(TestStore::new(Ok(None)))),
        Err(Error::ForgeMismatch)
    );
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    assert!(sign_in_in(&selected, "https://anthub.example", None, &f.runtime(store)).is_ok());
    f.inline(&token, &f.user);
    assert_eq!(select(f.managed_source(None)), Err(Error::Invalid));
    fs::write(&f.config, "[cli]\ncolony = 'one'\ncreds = 'alice.creds'\n[colonies.one]\nnats = 'nats://one'\ncreds = 'alice.creds'\nforge = 'https://one.example'\n[colonies.two]\nnats = 'nats://two'\ncreds = 'two.creds'\nforge = 'https://two.example'\n").unwrap();
    f.stored(&token, &f.user);
    let one = select(f.managed_source(None)).unwrap();
    assert_eq!(one.profile(), Some("one"));
    assert_eq!(one.forge(), Some("https://one.example"));
    assert_eq!(select(f.managed_source(Some("missing"))), Err(Error::Ambiguous));
    assert_eq!(select(f.managed_source(Some("two"))), Err(Error::Absent));
    fs::copy(&f.path, f.path.parent().unwrap().join("two.creds")).unwrap();
    let two = select(f.managed_source(Some("two"))).unwrap();
    assert_eq!(two.profile(), Some("two"));
    assert_eq!(two.forge(), Some("https://two.example"));
    assert_eq!(
        sign_in_in(&two, "https://one.example", None, &f.runtime(TestStore::new(Ok(None)))),
        Err(Error::ForgeMismatch)
    );
    f.managed(None);
    let selected = select(f.managed_source(None)).unwrap();
    assert!(
        sign_in_in(
            &selected,
            "https://independent.example",
            None,
            &f.runtime(TestStore::new(Ok(Some(f.user.seed().unwrap()))))
        )
        .is_ok()
    );
}

#[test]
fn unknown_cli_keys_refuse_even_with_a_usable_default_reference() {
    let f = Fixture::new("unknown-cli");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.stored(&token, &f.user);
    f.managed(None);
    for unknown in ["colonny = 'one'", "cred = 'wrong.creds'", "forg = 'https://wrong.example'"] {
        fs::write(&f.config, format!("[cli]\ncreds = 'alice.creds'\n{unknown}\n")).unwrap();
        assert_eq!(select(f.managed_source(None)), Err(Error::Ambiguous), "{unknown}");
    }
    fs::write(&f.config, "[cli]\ncreds = 'alice.creds'\nmouse = false\nnotify = 'off'\ntheme = 'dark'\n").unwrap();
    assert!(select(f.managed_source(None)).is_ok());
}

#[test]
fn invalid_blocks_and_references_are_refused() {
    let f = Fixture::new("invalid");
    let token = f.jwt(&f.user, &f.account, None, None, false);
    f.inline(&token, &f.user);
    let base = fs::read_to_string(&f.path).unwrap();
    for changed in [
        format!("{base}{base}"),
        format!("{base}{}", creds::stored_text(&token, &f.user.public_key())),
        format!("{base}-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n", f.user.seed().unwrap()),
        base.replace("------END USER NKEY SEED------", "------END WRONG------"),
        base.replace(&f.user.seed().unwrap(), ""),
    ] {
        fs::write(&f.path, changed).unwrap();
        assert_eq!(select(f.source()), Err(Error::Invalid));
    }
    let other = KeyPair::new_user();
    f.stored(&token, &other);
    let selection = select(f.source()).unwrap();
    let store = TestStore::new(Ok(Some(other.seed().unwrap())));
    assert_eq!(
        sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())),
        Err(Error::KeyMismatch)
    );
    assert!(store.calls.lock().unwrap().is_empty());
    f.inline(&token, &other);
    let selection = select(f.source()).unwrap();
    assert_eq!(
        sign_in_in(&selection, "https://anthub.example", None, &f.runtime(TestStore::new(Ok(None)))),
        Err(Error::KeyMismatch)
    );
}

#[test]
fn expiry_origins_and_changed_identity_are_closed() {
    let f = Fixture::new("expiry");
    let token = f.jwt(&f.user, &f.account, Some(1_700_000_001), Some(f.device), true);
    f.inline(&token, &f.user);
    let selected = select(f.source()).unwrap();
    for origin in [
        "https://user@host",
        "https://@host",
        "https://hub.example\\path",
        "https://hub.example\\@evil",
        "https://@hub.example:443",
        "https://host/",
        "https://host/a",
        "https://host?",
        "https://host#",
        "https://ho st",
        "https://host:",
        "ftp://host",
    ] {
        assert_eq!(
            sign_in_in(&selected, origin, None, &f.runtime(TestStore::new(Ok(None)))),
            Err(Error::InvalidOrigin)
        );
    }
    assert_eq!(
        sign_in_in(&selected, "https://anthub.example", None, &f.runtime(TestStore::new(Ok(None)))),
        Err(Error::Expired)
    );
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.inline(&token, &f.user);
    let selected = select(f.source()).unwrap();
    let other = KeyPair::new_account();
    f.inline(&f.jwt(&f.user, &other, None, Some(f.device), true), &f.user);
    assert_eq!(
        sign_in_in(&selected, "https://anthub.example", None, &f.runtime(TestStore::new(Ok(None)))),
        Err(Error::SelectionChanged)
    );
    f.inline(&f.jwt(&f.user, &f.account, None, Some(DeviceId::generate()), true), &f.user);
    assert_eq!(
        sign_in_in(&selected, "https://anthub.example", None, &f.runtime(TestStore::new(Ok(None)))),
        Err(Error::SelectionChanged)
    );
}

#[test]
fn not_before_is_strict_and_refused_before_store_access() {
    let f = Fixture::new("not-before");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    for malformed in [json!(null), json!("1700000001"), json!(-1), json!(1.5), json!(true), json!({})] {
        f.stored(&f.with_claim(&token, "nbf", malformed), &f.user);
        assert_eq!(select(f.source()), Err(Error::Invalid));
    }
    for not_before in [1_700_000_000, 1_700_000_001] {
        f.stored(&f.with_claim(&token, "nbf", json!(not_before)), &f.user);
        let selection = select(f.source()).unwrap();
        let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
        assert!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())).is_ok());
        assert_eq!(*store.calls.lock().unwrap(), [f.user.public_key()]);
    }
    f.stored(&f.with_claim(&token, "nbf", json!(1_700_000_002)), &f.user);
    let selection = select(f.source()).unwrap();
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    assert_eq!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())), Err(Error::Invalid));
    assert!(store.calls.lock().unwrap().is_empty());
    f.stored(&token, &f.user);
    let selection = select(f.source()).unwrap();
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    let path = f.path.clone();
    let future = f.with_claim(&token, "nbf", json!(1_700_000_002));
    let key = f.user.public_key();
    store.replace.lock().unwrap().replace(Box::new(move || {
        fs::write(&path, creds::stored_text(&future, &key)).unwrap();
    }));
    assert_eq!(
        sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())),
        Err(Error::SelectionChanged)
    );
    assert_eq!(*store.calls.lock().unwrap(), [f.user.public_key()]);
}

#[test]
fn rotation_and_races_never_mix_jwt_or_key() {
    let f = Fixture::new("rotation");
    let next = KeyPair::new_user();
    let old = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    let new = f.jwt(&next, &f.account, Some(1_800_000_000), Some(f.device), true);
    f.stored(&old, &f.user);
    let selection = select(f.source()).unwrap();
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    let path = f.path.clone();
    let key = next.public_key();
    store.replace.lock().unwrap().replace(Box::new(move || {
        fs::write(&path, creds::stored_text(&new, &key)).unwrap();
    }));
    assert_eq!(
        sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())),
        Err(Error::SelectionChanged)
    );
    assert_eq!(*store.calls.lock().unwrap(), [f.user.public_key()]);
    let store = TestStore::new(Ok(Some(next.seed().unwrap())));
    let proof = sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())).unwrap();
    assert!(UserJwt::verify(proof.jwt()).unwrap().sub == next.public_key());
    assert_eq!(*store.calls.lock().unwrap(), [next.public_key()]);
    assert!(next.verify(&statement("https://anthub.example", 1_700_000_001, None), proof.signature()).is_ok());
    let selection = select(f.source()).unwrap();
    assert_eq!(selection.device(), Some(f.device));
    let manual = Fixture::new("manual-rotation");
    let ant = manual.jwt(&manual.user, &manual.account, None, None, false);
    manual.inline(&ant, &manual.user);
    let selection = select(manual.source()).unwrap();
    assert_eq!(selection.subject(), Some(manual.user.public_key().as_str()));
    manual.inline(&manual.jwt(&next, &manual.account, None, None, false), &next);
    assert_eq!(
        sign_in_in(&selection, "https://anthub.example", None, &manual.runtime(TestStore::new(Ok(None)))),
        Err(Error::SelectionChanged)
    );
}

#[test]
fn managed_profile_path_and_forge_changes_during_lookup_are_refused() {
    let f = Fixture::new("profile-race");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.stored(&token, &f.user);
    f.managed(Some("https://anthub.example"));
    let selection = select(f.managed_source(None)).unwrap();
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    let config = f.config.clone();
    store.replace.lock().unwrap().replace(Box::new(move || {
        fs::write(&config, "[cli]\ncreds = 'alice.creds'\nforge = 'https://other.example'\n").unwrap();
    }));
    assert_eq!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store)), Err(Error::SelectionChanged));
    let selection = select(f.managed_source(None)).unwrap();
    assert_eq!(selection.forge(), Some("https://other.example"));
    let store = TestStore::new(Ok(Some(f.user.seed().unwrap())));
    let config = f.config.clone();
    store.replace.lock().unwrap().replace(Box::new(move || {
        fs::write(&config, "[cli]\ncreds = 'elsewhere.creds'\nforge = 'https://other.example'\n").unwrap();
    }));
    assert_eq!(sign_in_in(&selection, "https://other.example", None, &f.runtime(store)), Err(Error::SelectionChanged));
}

#[test]
fn jwt_header_issuer_subject_and_device_metadata_are_strict() {
    let f = Fixture::new("jwt");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    let mut bad = token.split('.').collect::<Vec<_>>();
    bad[0] = "bm9uZQ";
    f.inline(&bad.join("."), &f.user);
    assert_eq!(select(f.source()), Err(Error::Invalid));
    let mut body = json!({
        "iss": f.account.public_key(), "sub": f.user.public_key(), "name": "alice",
        "nats": {"type": "user", "version": 2, "tags": [f.device.tag(), f.device.tag()]}
    });
    f.inline(&jwt(&f.account, &body), &f.user);
    assert_eq!(select(f.source()), Err(Error::Invalid));
    body["nats"]["tags"] = json!([f.device.tag(), 12]);
    f.inline(&jwt(&f.account, &body), &f.user);
    assert_eq!(select(f.source()), Err(Error::Invalid));
    body["nats"]["tags"] = json!([]);
    body["iss"] = f.user.public_key().into();
    f.inline(&jwt(&f.user, &body), &f.user);
    assert_eq!(select(f.source()), Err(Error::Invalid));
    body["iss"] = f.account.public_key().into();
    body["sub"] = f.account.public_key().into();
    f.inline(&jwt(&f.account, &body), &f.user);
    assert_eq!(select(f.source()), Err(Error::Invalid));
}

#[test]
fn store_failures_are_distinct_and_redacted() {
    let f = Fixture::new("failures");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.stored(&token, &f.user);
    let selection = select(f.source()).unwrap();
    for error in [Error::MissingKey, Error::Locked, Error::Denied, Error::Unavailable, Error::Unsupported] {
        let value = if error == Error::MissingKey { Ok(None) } else { Err(error) };
        let store = TestStore::new(value);
        assert_eq!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store.clone())), Err(error));
        assert_eq!(*store.calls.lock().unwrap(), [f.user.public_key()]);
    }
    let denied = Error::Denied.to_string();
    assert!(denied.contains("docs/auth.md#macos-grant-anthub-access"), "{denied}");
    assert!(!denied.contains("SENTINEL"));
    let store = TestStore::new(Ok(Some(KeyPair::new_user().seed().unwrap())));
    assert_eq!(sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store)), Err(Error::KeyMismatch));
    let store = TestStore::new(Ok(Some("SENTINEL-SEED".to_owned())));
    let error = sign_in_in(&selection, "https://anthub.example", None, &f.runtime(store)).unwrap_err();
    for text in [format!("{error}"), format!("{error:?}"), format!("{selection:?}")] {
        assert!(!text.contains("SENTINEL") && !text.contains(&token) && !text.contains(&f.user.seed().unwrap()));
    }
}

#[test]
fn a_blocked_store_is_bounded_and_a_reversed_clock_fails() {
    struct Block(Mutex<mpsc::Receiver<()>>);
    impl Store for Block {
        fn get(&self, _: &str) -> Result<Option<String>, Error> {
            let _ = self.0.lock().unwrap().recv();
            Err(Error::Unavailable)
        }
    }
    let f = Fixture::new("bounded");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.stored(&token, &f.user);
    let selection = select(f.source()).unwrap();
    let (tx, rx) = mpsc::channel();
    let store = Arc::new(Block(Mutex::new(rx)));
    let mut runtime = f.runtime(store);
    runtime.timeout = Duration::from_millis(50);
    assert_eq!(sign_in_in(&selection, "https://anthub.example", None, &runtime), Err(Error::Unavailable));
    tx.send(()).unwrap();
    f.inline(&token, &f.user);
    let selection = select(f.source()).unwrap();
    let clock = Mutex::new([1_700_000_001_u64, 1_700_000_001, 1_700_000_000].into_iter());
    let runtime = Runtime {
        home: f.path.parent().unwrap().to_owned(),
        store: TestStore::new(Ok(None)),
        clock: &|| Ok(clock.lock().unwrap().next().unwrap()),
        timeout: Duration::from_secs(2),
    };
    assert_eq!(sign_in_in(&selection, "https://anthub.example", None, &runtime), Err(Error::Clock));
}

#[test]
fn stdout_stderr_debug_and_errors_never_expose_material() {
    let f = Fixture::new("output");
    let token = f.jwt(&f.user, &f.account, None, Some(f.device), true);
    f.stored(&token, &f.user);
    let selection = select(f.source()).unwrap();
    let proof = sign_in_in(
        &selection,
        "https://anthub.example",
        None,
        &f.runtime(TestStore::new(Ok(Some(f.user.seed().unwrap())))),
    )
    .unwrap();
    let signature = BASE64URL_NOPAD.encode(proof.signature());
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "tests::stdout_child", "--nocapture"])
        .env("ANTS_DEVICE_CAPTURE_CHILD", &f.path)
        .env("ANTS_DEVICE_CAPTURE_SEED", f.user.seed().unwrap())
        .output()
        .unwrap();
    assert!(output.status.success());
    for output in [String::from_utf8(output.stdout).unwrap(), String::from_utf8(output.stderr).unwrap()] {
        assert!(!output.contains(&token) && !output.contains(&f.user.seed().unwrap()) && !output.contains(&signature));
        assert!(!output.contains("SENTINEL-BACKEND-TEXT"));
        assert!(output.contains("[redacted]") || output.contains("Unavailable"));
    }
}

#[test]
fn stdout_child() {
    let Some(path) = std::env::var_os("ANTS_DEVICE_CAPTURE_CHILD") else { return };
    let seed = std::env::var("ANTS_DEVICE_CAPTURE_SEED").unwrap();
    let path = PathBuf::from(path);
    let selection = select(Source::File(path.clone())).unwrap();
    let token = creds::jwt(&fs::read_to_string(path).unwrap()).unwrap().to_owned();
    let verified = UserJwt::verify(&token).unwrap();
    let store = TestStore::new(Ok(Some(seed)));
    let runtime =
        Runtime { home: PathBuf::new(), store: store.clone(), clock: &fixed, timeout: Duration::from_secs(2) };
    let proof = sign_in_in(&selection, "https://anthub.example", None, &runtime).unwrap();
    assert_eq!(UserJwt::verify(proof.jwt()).unwrap().sub, verified.sub);
    assert_eq!(store.calls.lock().unwrap().as_slice(), [verified.sub.as_str()]);
    println!("{selection:?} {proof:?}");

    struct DiagnosticStore(Mutex<Vec<String>>);
    impl Store for DiagnosticStore {
        fn get(&self, key: &str) -> Result<Option<String>, Error> {
            self.0.lock().unwrap().push(key.to_owned());
            let result = Err::<String, _>(std::io::Error::other("SENTINEL-BACKEND-TEXT"));
            result.map(Some).map_err(|diagnostic| {
                assert_eq!(diagnostic.to_string(), "SENTINEL-BACKEND-TEXT");
                Error::Unavailable
            })
        }
    }
    let store = Arc::new(DiagnosticStore(Mutex::new(Vec::new())));
    let runtime =
        Runtime { home: PathBuf::new(), store: store.clone(), clock: &fixed, timeout: Duration::from_secs(2) };
    let error = sign_in_in(&selection, "https://anthub.example", None, &runtime).unwrap_err();
    assert_eq!(error, Error::Unavailable);
    assert_eq!(*store.0.lock().unwrap(), [verified.sub]);
    println!("{error:?} {error}");
    eprintln!("{error:?} {error}");
}
