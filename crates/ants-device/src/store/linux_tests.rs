//! Isolated Secret Service behavior: caller-owned sessions, exact search and no prompt/unlock.

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use dbus::Message;
use dbus::Path;
use dbus::arg::Variant;
use dbus::blocking::{Connection, Proxy};
use dbus::channel::{MatchingReceiver, Sender};
use dbus::message::MatchRule;

use super::Error;
use super::platform::get_in;

const BUS: &str = "org.freedesktop.secrets";
const ROOT: &str = "/org/freedesktop/secrets";
const COLLECTION: &str = "/org/freedesktop/secrets/collection";
const ITEM: &str = "/org/freedesktop/secrets/item/1";
const SESSION: &str = "/org/freedesktop/secrets/session/1";

struct Bus(Child);

impl Bus {
    fn new() -> (Self, String) {
        let mut child = Command::new("dbus-daemon")
            .args(["--session", "--nofork", "--print-address=1"])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("dbus-daemon is required to test Secret Service sessions");
        let stdout = child.stdout.take().unwrap();
        let mut address = String::new();
        BufReader::new(stdout).read_line(&mut address).unwrap();
        assert!(!address.trim().is_empty(), "dbus-daemon returned no address");
        (Self(child), address.trim().to_owned())
    }
}

impl Drop for Bus {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct State {
    owner: Option<String>,
    calls: Vec<String>,
    disconnected: Option<std::sync::mpsc::Sender<()>>,
    response: Option<String>,
    collections: Vec<bool>,
}

type Secret = (Path<'static>, Vec<u8>, Vec<u8>, String);
type Secrets = HashMap<Path<'static>, Secret>;

fn collections(state: &State) -> Vec<Path<'static>> {
    (0..state.collections.len())
        .map(|index| Path::new(format!("{COLLECTION}/{}", index + 1)).unwrap().into_static())
        .collect()
}

fn search(message: &Message, state: &mut State) -> Message {
    let attrs = match message.read1::<HashMap<String, String>>() {
        Ok(attrs) => attrs,
        Err(_) => {
            return message.error(
                &"org.freedesktop.DBus.Error.InvalidArgs".into(),
                &std::ffi::CString::new("expected a{ss} attributes").unwrap(),
            );
        }
    };
    assert_eq!(attrs.get("service").map(String::as_str), Some("ants"));
    let key = attrs.get("account").map(String::as_str).unwrap();
    state.response = Some(key.to_owned());
    let item = Path::new(ITEM).unwrap().into_static();
    match key {
        "UPUBLIC" | "WRONG_SESSION" | "EXTRA_ITEM" | "EMPTY" | "GET_ERROR" => {
            message.return_with_args((vec![item], Vec::<Path>::new()))
        }
        "LOCKED" => message.return_with_args((Vec::<Path>::new(), vec![item])),
        "AMBIGUOUS" => {
            let second = Path::new("/org/freedesktop/secrets/item/2").unwrap().into_static();
            message.return_with_args((vec![item], vec![second]))
        }
        "DENIED" => message.error(
            &"org.freedesktop.DBus.Error.AccessDenied".into(),
            &std::ffi::CString::new("SENTINEL BACKEND").unwrap(),
        ),
        _ => message.return_with_args((Vec::<Path>::new(), Vec::<Path>::new())),
    }
}

fn secrets(message: &Message, state: &State, sender: &str) -> Message {
    let (items, session): (Vec<Path>, Path) = message.read2().unwrap();
    assert_eq!(items, [Path::new(ITEM).unwrap()]);
    assert_eq!(&*session, SESSION);
    if state.owner.as_deref() != Some(sender) {
        return message.error(
            &"org.freedesktop.Secret.Error.NoSuchObject".into(),
            &std::ffi::CString::new("SENTINEL BACKEND").unwrap(),
        );
    }
    let mut secrets = HashMap::new();
    let returned = if state.response.as_deref() == Some("WRONG_SESSION") {
        Path::new("/org/freedesktop/secrets/session/other").unwrap().into_static()
    } else {
        session.clone()
    };
    let secret = (returned, Vec::<u8>::new(), b"sentinel-seed".to_vec(), "text/plain".to_owned());
    if state.response.as_deref() != Some("EMPTY") {
        secrets.insert(items[0].clone(), secret);
    }
    if state.response.as_deref() == Some("EXTRA_ITEM") {
        let extra = Path::new("/org/freedesktop/secrets/item/2").unwrap().into_static();
        let secret = (session, Vec::<u8>::new(), b"sentinel-extra".to_vec(), "text/plain".to_owned());
        secrets.insert(extra, secret);
    }
    if state.response.as_deref() == Some("GET_ERROR") {
        message.error(
            &"org.freedesktop.Secret.Error.IsLocked".into(),
            &std::ffi::CString::new("SENTINEL BACKEND").unwrap(),
        )
    } else {
        message.return_with_args((secrets,))
    }
}

fn service(address: &str) -> (Connection, Arc<Mutex<State>>) {
    let connection = Connection::new_address(address).unwrap();
    connection.request_name(BUS, false, false, true).unwrap();
    let state = Arc::new(Mutex::new(State {
        owner: None,
        calls: Vec::new(),
        disconnected: None,
        response: None,
        collections: vec![false],
    }));
    let local = Arc::clone(&state);
    connection
        .add_match_no_cb(
            "type='signal',sender='org.freedesktop.DBus',interface='org.freedesktop.DBus',member='NameOwnerChanged'",
        )
        .unwrap();
    let signals = Arc::clone(&state);
    connection.start_receive(
        MatchRule::new_signal("org.freedesktop.DBus", "NameOwnerChanged"),
        Box::new(move |message: Message, _: &Connection| {
            let (name, old, new): (&str, &str, &str) = message.read3().unwrap();
            if !name.is_empty() && new.is_empty() {
                let mut state = signals.lock().unwrap();
                if state.owner.as_deref() == Some(old) {
                    state.owner = None;
                    if let Some(tx) = state.disconnected.take() {
                        let _ = tx.send(());
                    }
                }
            }
            true
        }),
    );
    connection.start_receive(
        MatchRule::new_method_call(),
        Box::new(move |message: Message, conn: &Connection| {
            let method = message.member().map_or_default(|m| m.to_string());
            let sender = message.sender().map_or_default(|s| s.to_string());
            let mut state = local.lock().unwrap();
            state.calls.push(method.clone());
            let reply = match method.as_str() {
                "SearchItems" => search(&message, &mut state),
                "Get" => {
                    let (interface, member): (&str, &str) = message.read2().unwrap();
                    match (interface, member) {
                        ("org.freedesktop.Secret.Service", "Collections") => {
                            message.return_with_args((Variant(collections(&state)),))
                        }
                        ("org.freedesktop.Secret.Collection", "Locked") => {
                            let path = message.path().unwrap();
                            let index: usize = path.rsplit('/').next().unwrap().parse().unwrap();
                            let locked = state.collections[index - 1];
                            message.return_with_args((Variant(locked),))
                        }
                        _ => panic!("unexpected property: {interface} {member}"),
                    }
                }
                "OpenSession" => {
                    let (algorithm, input): (&str, Variant<&str>) = message.read2().unwrap();
                    assert_eq!((algorithm, input.0), ("plain", ""));
                    state.owner = Some(sender);
                    message.return_with_args((Variant(""), Path::new(SESSION).unwrap()))
                }
                "GetSecrets" => secrets(&message, &state, &sender),
                "Close" => {
                    if state.owner.as_deref() != Some(&sender) {
                        message.error(
                            &"org.freedesktop.Secret.Error.NoSuchObject".into(),
                            &std::ffi::CString::new("SENTINEL BACKEND").unwrap(),
                        )
                    } else {
                        state.owner = None;
                        message.method_return()
                    }
                }
                _ => message.error(
                    &"org.freedesktop.DBus.Error.UnknownMethod".into(),
                    &std::ffi::CString::new("SENTINEL BACKEND").unwrap(),
                ),
            };
            conn.send(reply).unwrap();
            true
        }),
    );
    (connection, state)
}

#[test]
fn persistent_connection_reads_a_caller_owned_secret_without_unlock_or_prompt() {
    let (_bus, address) = Bus::new();
    let (server, state) = service(&address);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = Arc::clone(&done);
    let thread = thread::spawn(move || {
        while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            server.process(Duration::from_millis(20)).unwrap();
        }
    });
    let connection = Connection::new_address(&address).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    assert_eq!(get_in(&connection, "UPUBLIC", deadline), Ok(Some("sentinel-seed".to_owned())));
    assert_eq!(get_in(&connection, "MISSING", deadline), Ok(None));
    state.lock().unwrap().collections = vec![false, true];
    assert_eq!(get_in(&connection, "HIDDEN", deadline), Err(Error::Locked));
    state.lock().unwrap().collections = vec![false];
    assert_eq!(get_in(&connection, "LOCKED", deadline), Err(Error::Locked));
    assert_eq!(get_in(&connection, "DENIED", deadline), Err(Error::Denied));
    assert_eq!(get_in(&connection, "AMBIGUOUS", deadline), Err(Error::Ambiguous));
    let calls = state.lock().unwrap().calls.clone();
    let expected = [
        ["Get", "Get", "SearchItems", "OpenSession", "GetSecrets", "Close"].as_slice(),
        ["Get", "Get", "SearchItems", "Get", "Get"].as_slice(),
        ["Get", "Get", "Get", "SearchItems", "Get", "Get", "Get"].as_slice(),
        ["Get", "Get", "SearchItems"].as_slice(),
        ["Get", "Get", "SearchItems"].as_slice(),
        ["Get", "Get", "SearchItems"].as_slice(),
    ]
    .concat();
    assert_eq!(calls, expected);
    assert!(!calls.iter().any(|s| s == "Unlock" || s == "Prompt" || s == "Items"));
    assert!(state.lock().unwrap().owner.is_none());
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    thread.join().unwrap();
}

#[test]
fn locked_or_absent_collections_never_search_or_prompt() {
    let (_bus, address) = Bus::new();
    let (server, state) = service(&address);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = Arc::clone(&done);
    let thread = thread::spawn(move || {
        while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            server.process(Duration::from_millis(20)).unwrap();
        }
    });
    let connection = Connection::new_address(&address).unwrap();
    for (collections, expected, calls) in [
        (vec![true], Err(Error::Locked), vec!["Get", "Get"]),
        (vec![], Ok(None), vec!["Get"]),
        (vec![true, true], Err(Error::Locked), vec!["Get", "Get", "Get"]),
    ] {
        {
            let mut state = state.lock().unwrap();
            state.collections = collections;
            state.calls.clear();
        }
        assert_eq!(get_in(&connection, "UPUBLIC", Instant::now() + Duration::from_secs(3)), expected);
        assert_eq!(state.lock().unwrap().calls, calls);
    }
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    thread.join().unwrap();
}

#[test]
fn invalid_secret_replies_and_backend_errors_still_close_the_session() {
    let (_bus, address) = Bus::new();
    let (server, state) = service(&address);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = Arc::clone(&done);
    let thread = thread::spawn(move || {
        while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            server.process(Duration::from_millis(20)).unwrap();
        }
    });
    let connection = Connection::new_address(&address).unwrap();
    for (key, expected) in [
        ("WRONG_SESSION", Error::Unavailable),
        ("EXTRA_ITEM", Error::Unavailable),
        ("EMPTY", Error::Unavailable),
        ("GET_ERROR", Error::Locked),
    ] {
        let deadline = Instant::now() + Duration::from_secs(3);
        assert_eq!(get_in(&connection, key, deadline), Err(expected));
        assert!(state.lock().unwrap().owner.is_none());
    }
    assert_eq!(state.lock().unwrap().calls.iter().filter(|method| method.as_str() == "Close").count(), 4);
    assert!(!state.lock().unwrap().calls.iter().any(|method| method == "Unlock" || method == "Prompt"));
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    thread.join().unwrap();
}

#[test]
fn disconnected_session_is_not_reused_by_another_connection() {
    let (_bus, address) = Bus::new();
    let (server, state) = service(&address);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stopped = Arc::clone(&done);
    let thread = thread::spawn(move || {
        while !stopped.load(std::sync::atomic::Ordering::Relaxed) {
            server.process(Duration::from_millis(20)).unwrap();
        }
    });
    let first = Connection::new_address(&address).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let (_, session): (Variant<String>, Path<'static>) = Proxy::new(BUS, ROOT, Duration::from_secs(2), &first)
        .method_call("org.freedesktop.Secret.Service", "OpenSession", ("plain", Variant("")))
        .unwrap();
    assert!(state.lock().unwrap().owner.is_some());
    let (tx, rx) = std::sync::mpsc::channel();
    state.lock().unwrap().disconnected = Some(tx);
    drop(first);
    rx.recv_timeout(Duration::from_secs(2)).unwrap();
    assert!(state.lock().unwrap().owner.is_none());
    let second = Connection::new_address(&address).unwrap();
    let item = Path::new(ITEM).unwrap().into_static();
    let result: Result<(Secrets,), dbus::Error> = Proxy::new(BUS, ROOT, Duration::from_secs(2), &second).method_call(
        "org.freedesktop.Secret.Service",
        "GetSecrets",
        (vec![item], session),
    );
    assert!(result.is_err());
    assert!(deadline > Instant::now());
    done.store(true, std::sync::atomic::Ordering::Relaxed);
    thread.join().unwrap();
}
