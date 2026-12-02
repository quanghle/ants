//! Tests of the event log: chained and verified events, stale writers, rewritten or removed events, signing by the
//! ant's unrevoked credentials, each JWT named once where credentials change, broken logs, the status kept, size and
//! what fills it, and renamed ants.

use std::collections::HashMap;
use std::path::Path;

use ants_proto::{Machine, SenseId, UserId};
use chrono::Utc;
use data_encoding::BASE64URL_NOPAD;
use nkeys::KeyPair;
use serde_json::{Value, json};

use super::*;

pub(crate) fn jwt(signer: &KeyPair, body: &Value) -> String {
    let header = BASE64URL_NOPAD.encode(br#"{"typ":"JWT","alg":"ed25519-nkey"}"#);
    let signed = format!("{header}.{}", BASE64URL_NOPAD.encode(body.to_string().as_bytes()));
    format!("{signed}.{}", BASE64URL_NOPAD.encode(&signer.sign(signed.as_bytes()).unwrap()))
}

/// A bus's account and credentials of its ants, each signing with its own key.
pub(crate) struct Team {
    pub(crate) account: KeyPair,
}

impl Team {
    pub(crate) fn new() -> Self {
        Self { account: KeyPair::new_account() }
    }

    pub(crate) fn signer(&self, name: &str) -> KeySigner {
        self.signer_allowing(name, &[])
    }

    /// The credentials of `name`, allowed to publish to `subjects`, which make their JWT as long as a real ant's.
    pub(crate) fn signer_allowing(&self, name: &str, subjects: &[String]) -> KeySigner {
        let key = KeyPair::new_user();
        let body = json!({
            "iss": self.account.public_key(),
            "sub": key.public_key(),
            "name": name,
            "iat": 1_700_000_000,
            "nats": { "type": "user", "tags": [], "version": 2, "pub": { "allow": subjects } },
        });
        KeySigner(jwt(&self.account, &body), key)
    }

    pub(crate) fn verifier(&self) -> AccountVerifier<NoRevocations> {
        AccountVerifier::new(vec![self.account.public_key()], NoRevocations)
    }
}

pub(crate) struct KeySigner(String, KeyPair);

impl KeySigner {
    /// The same credentials, for another writer.
    pub(crate) fn again(&self) -> Self {
        Self(self.0.clone(), KeyPair::from_seed(&self.1.seed().unwrap()).unwrap())
    }

    pub(crate) fn jwt(&self) -> &str {
        &self.0
    }
}

impl Signer for KeySigner {
    fn sign(&self, bytes: &[u8]) -> Result<Option<Signature>, String> {
        let signature = self.1.sign(bytes).map_err(|e| e.to_string())?;
        Ok(Some(Signature { credentials: self.0.clone(), signature: BASE64URL_NOPAD.encode(&signature) }))
    }
}

/// Revocations by key, or none to tell.
struct Revoked(Option<HashMap<String, u64>>);

impl Revocations for Revoked {
    fn revoked_at(&self, key: &str) -> impl Future<Output = Result<Option<u64>, String>> + Send {
        let found = match &self.0 {
            Some(revoked) => Ok(revoked.get(key).copied()),
            None => Err("no answer".to_owned()),
        };
        std::future::ready(found)
    }
}

fn dev_a() -> UserId {
    "dev-a".parse().unwrap()
}

fn m1() -> Machine {
    "m1".parse().unwrap()
}

type Log<'a, S, V> = AntLog<&'a MemoryLog, S, V>;

fn ant_log<'a, S: Signer, V: Verifier>(
    log: &'a MemoryLog,
    signer: S,
    verifier: V,
    sense: &SenseId,
    home: Option<&Path>,
) -> Log<'a, S, V> {
    AntLog::new(log, signer, verifier, sense.clone(), dev_a(), m1(), home.map(Path::to_path_buf)).unwrap()
}

/// The sequences and payloads of `checked`, without when they were stored, which a writer only tells as it saw it.
fn messages(checked: &[Checked]) -> Vec<(u64, &[u8])> {
    checked.iter().map(|c| (c.stored.sequence, c.stored.payload.as_slice())).collect()
}

/// The indices and kinds of `checked`.
fn kinds(checked: &[Checked]) -> Vec<(u64, &str)> {
    checked.iter().map(|c| (c.event.index, c.event.kind.as_str())).collect()
}

#[tokio::test]
async fn events_chain_to_the_one_before_and_verify_for_any_reader() {
    let (team, log, sense, other) = (Team::new(), MemoryLog::default(), SenseId::new(), SenseId::new());
    let mut writer = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None);
    let (first, read) = writer.append("note", json!({ "text": "one" })).await.unwrap();
    assert!(read.is_empty());
    assert_eq!((first.event.index, first.event.prev.as_deref(), first.stored.sequence), (1, None, 1));
    log.append(&other, b"another identity's".to_vec(), 0).await.unwrap();
    writer.append("note", json!({ "text": "two" })).await.unwrap();
    let (third, _) = writer.append("other", json!(null)).await.unwrap();
    assert_eq!(third.stored.sequence, 4, "sequences are the store's, across identities");

    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    let checked = reader.catch_up().await.unwrap();
    assert_eq!(kinds(&checked), [(1, "note"), (2, "note"), (3, "other")]);
    assert_eq!(checked[1].event.prev, Some(sha256(&checked[0].stored.payload)));
    assert_eq!(checked[1].event.data, json!({ "text": "two" }));
    assert_eq!(messages(&checked[2..]), messages(std::slice::from_ref(&third)));
    assert_eq!(checked[2].event, third.event);
    let status = reader.status();
    assert_eq!((status.events, status.broken, status.incarnation.as_str()), (3, None, "memory"));
    assert_eq!(status.seen, Some(Mark { index: 3, sha256: third.stored.sha256() }));
    assert_eq!(reader.catch_up().await.unwrap(), [], "nothing new");
    assert_eq!(log.last_sequence(&sense).await.unwrap(), 4);
}

#[tokio::test]
async fn a_stale_writer_is_refused_and_appends_after_what_it_missed() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let mut a = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None);
    let mut b = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None);
    let (first, _) = a.append("note", json!(1)).await.unwrap();
    assert_eq!(log.append(&sense, b"stale".to_vec(), 0).await, Err(AppendError::Conflict { last: 1 }));

    let (second, missed) = b.append("note", json!(2)).await.unwrap();
    assert_eq!(messages(&missed), messages(std::slice::from_ref(&first)));
    assert_eq!((second.event.index, second.event.prev), (2, Some(first.stored.sha256())));
    let (third, missed) = a.append("note", json!(3)).await.unwrap();
    assert_eq!((kinds(&missed), third.event.index), (vec![(2, "note")], 3));
    assert_eq!(log.read_after(&sense, 0, 10).await.unwrap().len(), 3, "nothing but the three");
    assert_eq!(messages(&b.catch_up().await.unwrap()), messages(&[third]));
    assert_eq!(b.chain().broken(), None);
}

#[tokio::test]
async fn a_rewritten_or_removed_event_breaks_the_chain_where_it_is() {
    let (team, sense) = (Team::new(), SenseId::new());
    for removed in [false, true] {
        let log = MemoryLog::default();
        let mut writer = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None);
        for n in 1..=4 {
            writer.append("note", json!(n)).await.unwrap();
        }
        let second = log.read_after(&sense, 1, 1).await.unwrap().remove(0);
        if removed {
            log.rewrite(second.sequence, None);
        } else {
            let mut event = second.event().unwrap();
            event.data = json!("forged");
            log.rewrite(second.sequence, Some(serde_json::to_vec(&event).unwrap()));
        }
        let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
        let checked = reader.catch_up().await.unwrap();
        let broken = reader.chain().broken().unwrap().clone();
        if removed {
            assert_eq!((broken.index, broken.sequence), (2, Some(3)));
            assert!(broken.reason.contains("event 3 where event 2 follows"), "{}", broken.reason);
            // Reading went on from the event after the gap, chained to the one removed.
            assert_eq!(kinds(&checked), [(1, "note"), (4, "note")]);
        } else {
            assert_eq!((broken.index, broken.sequence), (2, Some(2)));
            assert!(broken.reason.contains("not signed by"), "{}", broken.reason);
            assert_eq!(kinds(&checked), [(1, "note"), (4, "note")], "the third chains to the second as it was");
        }
        assert_eq!(reader.status().broken, Some(broken));
    }
}

#[tokio::test]
async fn only_the_ant_s_own_unrevoked_credentials_sign_its_events() {
    let (team, sense) = (Team::new(), SenseId::new());
    let stranger = Team::new();
    let refused = async |signer: Option<KeySigner>, revoked: Option<HashMap<String, u64>>| -> Option<String> {
        let log = MemoryLog::default();
        match signer {
            Some(signer) => ant_log(&log, signer, team.verifier(), &sense, None).append("note", json!(1)).await,
            None => ant_log(&log, Unsigned, team.verifier(), &sense, None).append("note", json!(1)).await,
        }
        .unwrap();
        let verifier = AccountVerifier::new(vec![team.account.public_key()], Revoked(revoked));
        let mut reader = ant_log(&log, Unsigned, verifier, &sense, None);
        reader.catch_up().await.unwrap();
        reader.chain().broken().map(|b| b.reason.clone())
    };
    let reason = refused(Some(team.signer("dev-b")), Some(HashMap::new())).await.unwrap();
    assert!(reason.contains("signed by the credentials of dev-b, not of dev-a"), "{reason}");
    let reason = refused(Some(stranger.signer("dev-a")), Some(HashMap::new())).await.unwrap();
    assert!(reason.contains("the signing credentials"), "{reason}");
    let reason = refused(None, Some(HashMap::new())).await.unwrap();
    assert!(reason.contains("signed by no credentials"), "{reason}");

    let signer = team.signer("dev-a");
    let key = signer.1.public_key();
    let now = u64::try_from(Utc::now().timestamp()).unwrap();
    let reason = refused(Some(signer), Some(HashMap::from([(key, now - 60)]))).await.unwrap();
    assert!(reason.contains("revoked"), "{reason}");
    let signer = team.signer("dev-a");
    let key = signer.1.public_key();
    assert_eq!(
        refused(Some(signer), Some(HashMap::from([(key, now + 60)]))).await,
        None,
        "revoked after it was stored"
    );

    // No answer about revocations is no break: the read stops there, to go on later.
    let log = MemoryLog::default();
    ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None).append("note", json!(1)).await.unwrap();
    let verifier = AccountVerifier::new(vec![team.account.public_key()], Revoked(None));
    let mut reader = ant_log(&log, Unsigned, verifier, &sense, None);
    assert!(reader.catch_up().await.unwrap_err().message.contains("no answer"));
    assert_eq!((reader.chain().last_sequence(), reader.chain().broken()), (0, None));
    // Without accounts, on a server without authentication, every event holds.
    let mut open = ant_log(&log, Unsigned, AccountVerifier::new(vec![], NoRevocations), &sense, None);
    assert_eq!(open.catch_up().await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_event_names_the_jwt_of_its_credentials_only_where_they_change() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let (first, renewed) = (team.signer("dev-a"), team.signer("dev-a"));
    let (first_jwt, renewed_jwt) = (first.0.clone(), renewed.0.clone());
    let mut writer = ant_log(&log, first, team.verifier(), &sense, None);
    writer.append("note", json!(1)).await.unwrap();
    writer.append("note", json!(2)).await.unwrap();
    let mut early = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    early.catch_up().await.unwrap();
    // As the cache keeps it.
    let position: Position = serde_json::from_str(&serde_json::to_string(&early.chain().position()).unwrap()).unwrap();
    assert_eq!(position.credentials.as_deref(), Some(first_jwt.as_str()));

    writer.append("note", json!(3)).await.unwrap();
    let mut renewed = ant_log(&log, renewed, team.verifier(), &sense, None);
    renewed.append("note", json!(4)).await.unwrap();
    renewed.append("note", json!(5)).await.unwrap();
    writer.append("note", json!(6)).await.unwrap();
    let named: Vec<Option<String>> =
        log.read_after(&sense, 0, 10).await.unwrap().iter().map(|m| m.event().unwrap().credentials).collect();
    let (first_jwt, renewed_jwt) = (Some(first_jwt), Some(renewed_jwt));
    assert_eq!(named, [first_jwt.clone(), None, None, renewed_jwt, None, first_jwt.clone()]);

    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    assert_eq!(reader.catch_up().await.unwrap().len(), 6);
    assert_eq!((reader.chain().broken(), reader.chain().credentials()), (None, first_jwt.as_deref()));
    let mut resumed = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    resumed.resume(Some(position.clone()));
    assert_eq!(kinds(&resumed.catch_up().await.unwrap()), [(3, "note"), (4, "note"), (5, "note"), (6, "note")]);
    assert_eq!(resumed.chain().broken(), None, "the position read from holds the JWT in force");
    let mut unaware = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    unaware.resume(Some(Position { credentials: None, ..position }));
    unaware.catch_up().await.unwrap();
    let broken = unaware.chain().broken().unwrap();
    assert_eq!(broken.index, 3);
    assert!(broken.reason.contains("signed by no credentials"), "{}", broken.reason);
}

#[tokio::test]
async fn an_event_naming_no_jwt_is_signed_by_the_key_of_the_one_in_force() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let signer = team.signer("dev-a");
    let jwt = signer.0.clone();
    ant_log(&log, signer, team.verifier(), &sense, None).append("note", json!(1)).await.unwrap();
    // Another key, claiming the credentials in force, names no JWT.
    let forger = KeySigner(jwt, KeyPair::new_user());
    let (forged, _) = ant_log(&log, forger, team.verifier(), &sense, None).append("note", json!(2)).await.unwrap();
    assert_eq!(forged.event.credentials, None);
    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    assert_eq!(kinds(&reader.catch_up().await.unwrap()), [(1, "note")]);
    let broken = reader.chain().broken().unwrap();
    assert_eq!(broken.index, 2);
    assert!(broken.reason.contains("the signing credentials"), "{}", broken.reason);

    // A first event naming none has none in force.
    let (log, signer) = (MemoryLog::default(), team.signer("dev-a"));
    let mut writer = ant_log(&log, signer, team.verifier(), &sense, None);
    let (mut first, _) = writer.append("note", json!(1)).await.unwrap();
    first.event.credentials = None;
    log.rewrite(first.stored.sequence, Some(serde_json::to_vec(&first.event).unwrap()));
    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    reader.catch_up().await.unwrap();
    let broken = reader.chain().broken().unwrap();
    assert!(broken.index == 1 && broken.reason.contains("signed by no credentials"), "{}", broken.reason);
}

/// An ant's JWT as long as the colony's (15,756 to 18,985 bytes): its permissions name many subjects.
fn real_size_signer(team: &Team) -> KeySigner {
    let subjects: Vec<String> = (0..235).map(|n| format!("ants.thread.{n:04}.{}.>", "x".repeat(28))).collect();
    team.signer_allowing("dev-a", &subjects)
}

/// A change of a reminder by sense's scheduler, about 400 bytes as on real ants.
fn scheduler_change(n: u64) -> Value {
    json!({
        "id": "01JDQ7Z8M4K2P9X3V6B1N5T0RW",
        "kind": "reminder",
        "revision": n + 1,
        "by": "sense:scheduler",
        "before": {
            "checked_at": "2026-11-30T10:00:00Z", "checks": n, "next_due": "2026-11-30T10:05:00Z",
            "last_check": "unchanged: gh pr view 1234 --json state,mergedAt,reviewDecision"
        },
        "after": {
            "checked_at": "2026-11-30T10:05:00Z", "checks": n + 1, "next_due": "2026-11-30T10:10:00Z",
            "last_check": "unchanged: gh pr view 1234 --json state,mergedAt,reviewDecision"
        },
    })
}

#[tokio::test]
async fn an_event_holds_its_change_and_not_the_jwt_s_kilobytes() {
    const EVENTS: u64 = 100;
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let signer = real_size_signer(&team);
    let jwt = signer.0.clone();
    assert!((15_756..=18_985).contains(&jwt.len()), "a JWT of {} bytes", jwt.len());
    let mut writer = ant_log(&log, signer, team.verifier(), &sense, None);
    for n in 0..EVENTS {
        writer.append(crate::items::ITEM_EVENT, scheduler_change(n)).await.unwrap();
    }
    let stored = log.read_after(&sense, 0, EVENTS as usize).await.unwrap();
    let after: u64 = stored.iter().map(|m| m.payload.len() as u64).sum();
    // Each event as it was when it named the JWT.
    let before: u64 = stored
        .iter()
        .map(|m| {
            let event = Event { credentials: Some(jwt.clone()), ..m.event().unwrap() };
            serde_json::to_vec(&event).unwrap().len() as u64
        })
        .sum();
    let change = canonical_len(&scheduler_change(EVENTS / 2));
    let (before, after) = (before / EVENTS, after / EVENTS);
    let unnamed = stored[1].payload.len();
    eprintln!(
        "bytes per event, of {EVENTS} with a change of {change} bytes and a JWT of {} bytes: {before} naming the JWT \
         in each, {after} naming it once ({unnamed} for an event naming none)",
        jwt.len()
    );
    assert!(before > jwt.len() as u64 && after < 1_000 && unnamed < 800, "{before} before, {after} after");

    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    assert_eq!(reader.catch_up().await.unwrap().len(), EVENTS as usize);
    let total = reader.chain().bytes();
    let contents = reader.chain().contents();
    assert_eq!(contents.credentials, jwt.len() as u64);
    assert_eq!(contents.writers, [(SCHEDULER.to_owned(), total - jwt.len() as u64)].into());
    assert_eq!(contents, writer.chain().contents(), "the writer counts as a reader does");
}

fn canonical_len(value: &Value) -> usize {
    ants_proto::canonical_json(value).len()
}

#[tokio::test]
async fn what_fills_a_log_is_counted_by_writer_and_kept() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let home = ants_test_support::scratch_dir("sense-contents");
    let signer = team.signer("dev-a");
    let jwt = signer.0.len() as u64;
    let mut writer = ant_log(&log, signer, team.verifier(), &sense, Some(&home));
    let change =
        |by: &str| json!({ "id": "01JDQ7Z8M4K2P9X3V6B1N5T0RW", "kind": "note", "revision": 1, "by": by, "after": {} });
    let (first, _) = writer.append(crate::items::ITEM_EVENT, change("thread-1")).await.unwrap();
    let (batch, _) =
        writer.append(crate::items::ITEMS_EVENT, json!({ "changes": [change("sense:dream")] })).await.unwrap();
    let (scheduled, _) = writer.append(crate::items::ITEM_EVENT, change(SCHEDULER)).await.unwrap();
    let (other, _) = writer.append("note", json!({ "by": "sense:dream" })).await.unwrap();
    let len = |c: &Checked| c.stored.payload.len() as u64;
    let expected = Contents {
        credentials: jwt,
        writers: [
            (ANT_CALLS.to_owned(), len(&first) - jwt),
            ("sense:dream".to_owned(), len(&batch)),
            (SCHEDULER.to_owned(), len(&scheduled)),
        ]
        .into(),
    };
    assert_eq!(writer.chain().contents(), &expected);
    assert_eq!(read_status(&home).unwrap().unwrap().contents, expected);
    let total = writer.chain().bytes();
    assert_eq!(total, len(&first) + len(&batch) + len(&scheduled) + len(&other));
    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    reader.catch_up().await.unwrap();
    assert_eq!(reader.chain().position().unwrap().contents, Some(expected), "kept with the position read");
    status_written(&home).await;
    ants_test_support::remove_scratch(&home);
}

#[tokio::test]
async fn a_log_ending_before_or_differing_from_what_was_verified_is_broken() {
    let (team, sense) = (Team::new(), SenseId::new());
    for rewritten in [false, true] {
        let home = ants_test_support::scratch_dir("sense-chain");
        let log = MemoryLog::default();
        let mut writer = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, Some(&home));
        for n in 1..=3 {
            writer.append("note", json!(n)).await.unwrap();
        }
        let kept = read_status(&home).unwrap().unwrap();
        assert_eq!((kept.events, kept.seen.map(|s| s.index), kept.broken), (3, Some(3), None));
        let third = log.read_after(&sense, 2, 1).await.unwrap().remove(0);
        log.rewrite(third.sequence, None);
        if rewritten {
            // Validly signed, at the place of the third, yet not the third as verified.
            let mut other = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None);
            other.append("note", json!("other")).await.unwrap();
        }
        let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, Some(&home));
        reader.catch_up().await.unwrap();
        let broken = read_status(&home).unwrap().unwrap().broken.unwrap();
        if rewritten {
            assert_eq!(broken.index, 3);
            assert!(broken.reason.contains("differs from event 3 as verified before"), "{}", broken.reason);
        } else {
            assert_eq!((broken.index, broken.sequence), (3, None));
            assert!(broken.reason.contains("ends at event 2; event 3 was verified before"), "{}", broken.reason);
        }
        status_written(&home).await;
        ants_test_support::remove_scratch(&home);
    }
    assert_eq!(read_status(Path::new("/nonexistent")).unwrap(), None);
}

#[tokio::test]
async fn the_status_is_written_again_only_once_changed_or_stale() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let home = ants_test_support::scratch_dir("sense-status");
    let mut writer = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, Some(&home));
    writer.append("note", json!(1)).await.unwrap();
    let kept = read_status(&home).unwrap().unwrap();
    writer.catch_up().await.unwrap();
    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, Some(&home));
    reader.catch_up().await.unwrap();
    reader.catch_up().await.unwrap();
    assert_eq!(read_status(&home).unwrap().unwrap(), kept, "reading to the same end writes nothing");

    writer.append("note", json!(2)).await.unwrap();
    let appended = read_status(&home).unwrap().unwrap();
    assert_eq!(appended.events, 2, "an append is kept");
    writer.catch_up().await.unwrap();
    assert_eq!(read_status(&home).unwrap().unwrap(), appended, "the status appended, read");

    let stale = ChainStatus { checked_at: appended.checked_at - STATUS_REFRESH, ..appended.clone() };
    status_written(&home).await;
    write_status(&home, &stale).unwrap();
    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, Some(&home));
    reader.catch_up().await.unwrap();
    let refreshed = read_status(&home).unwrap().unwrap();
    assert!(refreshed.checked_at > appended.checked_at, "a status kept {STATUS_REFRESH} ago is kept anew");
    status_written(&home).await;
    ants_test_support::remove_scratch(&home);
}

/// Longest wait for one step of a test opening a FIFO.
#[cfg(unix)]
const FIFO_BOUND: std::time::Duration = std::time::Duration::from_secs(10);

/// Waits for `waited` up to [`FIFO_BOUND`], failing with what was waited for past it.
#[cfg(unix)]
async fn within<T>(what: &str, waited: impl Future<Output = T>) -> T {
    tokio::time::timeout(FIFO_BOUND, waited).await.unwrap_or_else(|_| panic!("waited {FIFO_BOUND:?} for {what}"))
}

/// While held, frees any thread of this process blocked opening one of its FIFOs, past twice [`FIFO_BOUND`] and
/// again as it drops, a failing step's unwinding included, by opening each one's ends without blocking: a thread
/// blocked so for good would hold the runtime, whose end waits for its blocking pool, and so the test, forever.
#[cfg(unix)]
struct FreeingFifos {
    fifos: Vec<std::path::PathBuf>,
    done: std::sync::Arc<std::sync::atomic::AtomicBool>,
    timer: Option<std::thread::JoinHandle<()>>,
}

#[cfg(unix)]
impl FreeingFifos {
    fn new(fifos: Vec<std::path::PathBuf>) -> Self {
        use std::sync::atomic::Ordering;
        let done = std::sync::Arc::<std::sync::atomic::AtomicBool>::default();
        let timer = {
            let (fifos, done) = (fifos.clone(), done.clone());
            std::thread::spawn(move || {
                let started = std::time::Instant::now();
                while !done.load(Ordering::Relaxed) {
                    if started.elapsed() > 2 * FIFO_BOUND {
                        Self::free(&fifos);
                    }
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
            })
        };
        Self { fifos, done, timer: Some(timer) }
    }

    fn free(fifos: &[std::path::PathBuf]) {
        use std::os::unix::fs::OpenOptionsExt as _;
        for fifo in fifos {
            // The read end lets a writer blocked opening the FIFO open it; the write end, a reader.
            let read = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_NONBLOCK).open(fifo);
            let _ = std::fs::OpenOptions::new().write(true).custom_flags(libc::O_NONBLOCK).open(fifo);
            drop(read);
        }
    }
}

#[cfg(unix)]
impl Drop for FreeingFifos {
    fn drop(&mut self) {
        self.done.store(true, std::sync::atomic::Ordering::Relaxed);
        Self::free(&self.fifos);
        if let Some(timer) = self.timer.take() {
            let _ = timer.join();
        }
    }
}

#[cfg(unix)]
#[tokio::test]
async fn the_status_is_written_off_the_caller_s_thread_the_latest_only() {
    use std::os::unix::fs::FileTypeExt as _;

    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let home = ants_test_support::scratch_dir("sense-status-blocked");
    let file = crate::home::Home::new(&home).status();
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let mut beside = file.clone().into_os_string();
    beside.push(".new");
    let beside = std::path::PathBuf::from(beside);
    // Opening a FIFO to write blocks until it is read, as a slow disk would block the write. Written, it is renamed
    // to the status file, until the next status written replaces it.
    assert!(std::process::Command::new("mkfifo").arg(&beside).status().unwrap().success());
    let freeing = FreeingFifos::new(vec![beside.clone(), file.clone()]);
    let mut writer = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, Some(&home));
    let appending = std::time::Instant::now();
    writer.append("note", json!(1)).await.unwrap();
    assert!(appending.elapsed() < FIFO_BOUND, "appended without waiting for the status to be written");
    // Taken, the first status is the one the writer blocks on: the next two are kept while it waits.
    within("the writer to take the first status", async {
        while !super::status::taken(&home) {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    let appending = std::time::Instant::now();
    for n in 2..=3 {
        writer.append("note", json!(n)).await.unwrap();
    }
    assert!(appending.elapsed() < FIFO_BOUND, "appended without waiting for the blocked write");
    assert_eq!(read_status(&home).unwrap().unwrap().events, 3, "the latest, while unwritten");
    let reading = tokio::task::spawn_blocking({
        let beside = beside.clone();
        move || std::fs::read(beside)
    });
    let first = within("the first status, read from the FIFO", reading).await.unwrap().unwrap();
    let first: ChainStatus = serde_json::from_slice(&first).unwrap();
    assert_eq!(first.events, 1, "the status taken is the one written: {first:?}");
    within("the latest status to be written", status_written(&home)).await;
    assert!(!std::fs::metadata(&file).unwrap().file_type().is_fifo(), "the latest status replaced the FIFO");
    let written: ChainStatus = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    assert_eq!(written.events, 3, "then the latest");
    drop(freeing);
    ants_test_support::remove_scratch(&home);
}

#[tokio::test]
async fn an_unreadable_status_kept_is_taken_as_none_and_kept_anew() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let home = ants_test_support::scratch_dir("sense-status-unreadable");
    ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, Some(&home)).append("note", json!(1)).await.unwrap();
    for unreadable in [&b""[..], b"{\"events\":"] {
        status_written(&home).await;
        std::fs::write(crate::home::Home::new(&home).status(), unreadable).unwrap();
        let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, Some(&home));
        reader.catch_up().await.unwrap();
        assert_eq!(read_status(&home).unwrap().unwrap().events, 1);
    }
    status_written(&home).await;
    ants_test_support::remove_scratch(&home);
}

#[tokio::test]
async fn the_log_s_size_counts_each_message_of_the_identity_read_or_appended() {
    let (team, log, sense, other) = (Team::new(), MemoryLog::default(), SenseId::new(), SenseId::new());
    let home = ants_test_support::scratch_dir("sense-size");
    let mut writer = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, Some(&home));
    writer.append("note", json!(1)).await.unwrap();
    log.append(&other, b"another identity's".to_vec(), 0).await.unwrap();
    writer.append("note", json!(2)).await.unwrap();
    let total: u64 = log.read_after(&sense, 0, 10).await.unwrap().iter().map(|m| m.payload.len() as u64).sum();
    assert_eq!(writer.chain().bytes(), total);
    assert_eq!(read_status(&home).unwrap().unwrap().bytes, total);

    let mut reader = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    reader.catch_up().await.unwrap();
    assert_eq!(reader.chain().bytes(), total);
    let position = reader.chain().position();
    log.append(&sense, b"not an event".to_vec(), 3).await.unwrap();
    let mut resumed = ant_log(&log, Unsigned, team.verifier(), &sense, None);
    resumed.resume(position);
    resumed.catch_up().await.unwrap();
    assert!(resumed.chain().broken().is_some());
    assert_eq!(resumed.chain().bytes(), total + 12, "a message breaking the chain takes room too");
    resumed.resume(None);
    assert_eq!(resumed.chain().bytes(), 0);
    status_written(&home).await;
    ants_test_support::remove_scratch(&home);
}

#[tokio::test]
async fn a_renamed_ant_goes_on_with_its_log_under_its_new_name() {
    let (team, log, sense) = (Team::new(), MemoryLog::default(), SenseId::new());
    let dev_b: UserId = "dev-b".parse().unwrap();
    let mut old = ant_log(&log, team.signer("dev-a"), team.verifier(), &sense, None);
    old.append("note", json!(1)).await.unwrap();
    old.append("note", json!(2)).await.unwrap();
    let renamed = |signer: KeySigner, earlier: Vec<UserId>| {
        AntLog::new(&log, signer, team.verifier(), sense.clone(), dev_b.clone(), m1(), None)
            .unwrap()
            .with_earlier_names(earlier)
    };

    let mut new = renamed(team.signer("dev-b"), vec![dev_a()]);
    assert_eq!(kinds(&new.catch_up().await.unwrap()), [(1, "note"), (2, "note")]);
    assert_eq!(new.chain().named(), Some(&dev_a()));
    let (third, read) = new.append("note", json!(3)).await.unwrap();
    assert_eq!((kinds(&read), third.event.index), (vec![(3, RENAMED)], 4), "the rename first");
    assert_eq!((&read[0].event.ant, &read[0].event.data), (&dev_b, &json!({ "from": "dev-a" })));
    assert_eq!(new.chain().named(), Some(&dev_b));

    let mut reader = renamed(team.signer("dev-b"), vec![dev_a()]);
    assert_eq!(reader.catch_up().await.unwrap().len(), 4);
    assert_eq!(reader.chain().broken(), None);
    let mut unaware = renamed(team.signer("dev-b"), vec![]);
    unaware.catch_up().await.unwrap();
    let broken = unaware.chain().broken().unwrap();
    assert_eq!(broken.index, 1, "events of a name its home does not list are not its own");
    assert!(broken.reason.contains("an event of dev-a, not of dev-b nor of an earlier name"), "{}", broken.reason);

    // The old name signs no event past the rename, nor does another ant rename itself into the log.
    old.append("note", json!("stale")).await.unwrap();
    reader.catch_up().await.unwrap();
    let broken = reader.chain().broken().unwrap();
    assert_eq!(broken.index, 5);
    assert!(broken.reason.contains("an event of dev-a, not of dev-b"), "{}", broken.reason);
    let mut other =
        AntLog::new(&log, team.signer("dev-c"), team.verifier(), sense.clone(), "dev-c".parse().unwrap(), m1(), None)
            .unwrap()
            .with_earlier_names(vec![dev_b.clone()]);
    other.append("note", json!("taken")).await.unwrap();
    let mut reader = renamed(team.signer("dev-b"), vec![dev_a()]);
    let checked = reader.catch_up().await.unwrap();
    assert_eq!(checked.len(), 4, "nothing past the stale event verifies: {:?}", kinds(&checked));
}
