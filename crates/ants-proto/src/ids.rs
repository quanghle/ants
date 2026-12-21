//! Identifiers that travel as subject tokens: [`UserId`], [`ThreadId`], [`ChannelId`], [`Reaction`], [`JsDomain`],
//! [`TrailName`] and [`RunId`], each 1-64 of `a-z`, `0-9` and `-`; a trail tip's id ([`TipId`]); a machine's name ([`Machine`]), with the subjects and consumers of its leaf node;
//! and the [`Role`] of a user, human or ant.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg(doc)]
use crate::{AttachmentHandle, INTAKE_STREAM, STREAM, link_outbox, owner_outbox};
use crate::{
    Error, FILES_BUCKET, LINKS_BUCKET, OUTBOX_CONSUMER, OUTBOX_STREAM, OWNERS_BUCKET, TRAIL_RUNS_INDEX, TRAIL_STEPS,
    TRAIL_STEPS_ON, subject,
};

/// Whether `s` is safe as one NATS subject token and as a JetStream consumer name.
pub(crate) fn valid_token(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !s.starts_with('-')
}

/// Whether `s` is a machine's name: 1-64 of ASCII letters, digits, `-` and `_`, starting with a letter or digit.
fn valid_machine(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        && s.bytes().next().is_some_and(|b| b.is_ascii_alphanumeric())
}

/// A string id type: `$valid` tells the strings it takes, `$invalid` makes the error for any other.
macro_rules! token_id {
    ($name:ident, $kind:literal) => {
        token_id!($name, valid_token, |value| Error::InvalidId { kind: $kind, value });
    };
    ($(#[$meta:meta])* $name:ident, $valid:expr, $invalid:expr) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl FromStr for $name {
            type Err = Error;
            fn from_str(s: &str) -> Result<Self, Error> {
                if $valid(s) { Ok(Self(s.to_owned())) } else { Err($invalid(s.to_owned())) }
            }
        }

        impl TryFrom<String> for $name {
            type Error = Error;
            fn try_from(s: String) -> Result<Self, Error> {
                s.parse()
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

token_id!(UserId, "user id");
token_id!(ThreadId, "thread id");
// A channel: a named group of ants, with the same syntax as a user id.
token_id!(ChannelId, "channel id");
// A reaction to a message, such as `eyes` or `check`: one subject token, with the same syntax as a user id.
token_id!(Reaction, "reaction");
// The JetStream domain of the hub (`jetstream { domain: ... }`). Clients on a leaf node reach the hub's JetStream only
// through it, as `$JS.<domain>.API`: the plain `$JS.API` stays on the leaf.
token_id!(JsDomain, "JetStream domain");
// The name of a saved trail, its key in `ants_trails`.
token_id!(TrailName, "trail name");
token_id!(
    /// A trail run's id, unique to its conductor's runs: one key token in [`crate::TRAIL_RUNS_BUCKET`], so never
    /// [`TRAIL_RUNS_INDEX`], [`TRAIL_STEPS`] or [`TRAIL_STEPS_ON`], the key tokens of the conductor's index and step
    /// threads.
    RunId,
    |s: &str| valid_token(s) && s != TRAIL_RUNS_INDEX && s != TRAIL_STEPS && s != TRAIL_STEPS_ON,
    |value| Error::InvalidId { kind: "trail run id", value }
);
token_id!(
    /// A trail tip's id, unique within its trail's tips: 8 of `a-z` and `2-7` (lowercase base32), one key token in
    /// [`crate::TRAIL_TIPS_BUCKET`], short enough to name a tip by.
    TipId,
    |s: &str| s.len() == TIP_ID_LEN && s.bytes().all(|b| b.is_ascii_lowercase() || (b'2'..=b'7').contains(&b)),
    Error::InvalidTipId
);

/// The characters of a [`TipId`].
const TIP_ID_LEN: usize = 8;

impl UserId {
    /// The router ant that takes requests without an explicit recipient.
    pub fn messenger() -> Self {
        BuiltinAnt::Messenger.id()
    }

    /// The reviewing ant every ant names as its sage unless its config names another or none.
    pub fn sage() -> Self {
        BuiltinAnt::Sage.id()
    }

    /// The channel manager (`ants channel serve`), which posts in a channel what it changed there. A reserved name:
    /// no ant may take it.
    pub fn channel_manager() -> Self {
        Self("channel-manager".to_owned())
    }

    /// `ants signer`, whose approval requests ask the humans about registrations outside the team's policy. A
    /// reserved name: no ant or human may take it.
    pub fn signer() -> Self {
        Self("signer".to_owned())
    }

    /// `ants keeper`, which keeps the tasks, teams, trails and reactions of the colony and sends the forge's wake
    /// notices and the changes of tasks it makes itself. A reserved name: no ant or human may take it.
    pub fn keeper() -> Self {
        Self("keeper".to_owned())
    }

    /// The HTTP service, which publishes as the authenticated sender.
    pub fn server() -> Self {
        Self("server".to_owned())
    }

    /// Whether the name is one no ant, human or team may take: a [`BuiltinAnt`]'s, [`UserId::channel_manager`],
    /// [`UserId::signer`], [`UserId::keeper`], [`crate::REVOKED_DEVICES`] (the revocation records of the devices bucket) or
    /// [`crate::BOOTSTRAP_USER`] (the public bootstrap credentials).
    pub fn is_reserved(&self) -> bool {
        BuiltinAnt::from_id(&self.0).is_some()
            || *self == Self::channel_manager()
            || *self == Self::signer()
            || *self == Self::keeper()
            || *self == Self::server()
            || self.0 == crate::REVOKED_DEVICES
            || self.0 == crate::BOOTSTRAP_USER
    }
}

/// An ant provisioned by ants itself, with an ID unavailable to ordinary users and ants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuiltinAnt {
    Messenger,
    Sage,
}

impl BuiltinAnt {
    pub const ALL: [Self; 2] = [Self::Messenger, Self::Sage];

    pub const fn name(self) -> &'static str {
        match self {
            Self::Messenger => "messenger",
            Self::Sage => "sage",
        }
    }

    const fn address(self) -> &'static str {
        match self {
            Self::Messenger => "system-messenger",
            Self::Sage => "system-sage",
        }
    }

    pub fn id(self) -> UserId {
        UserId(self.address().to_owned())
    }

    pub fn from_id(id: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|builtin| builtin.address() == id)
    }
}

/// What a set of credentials, or the sender of a message, is: a human, with every human right, or an ant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    Human,
    Ant,
}

impl Role {
    pub fn is_human(self) -> bool {
        self == Self::Human
    }
}

token_id!(
    /// A machine's name: the `server_name` and JetStream domain of its leaf node, which keeps the machine's outbox
    /// ([`OUTBOX_STREAM`]), and the name of its uplink credentials. One subject token, so it can name a domain.
    Machine,
    valid_machine,
    Error::InvalidMachine
);

impl Machine {
    /// The JetStream API prefix of the machine's leaf node, as the hub reaches it.
    pub fn api_prefix(&self) -> String {
        format!("$JS.{self}.API")
    }

    /// Prefix of the subjects the leaf node delivers its outbox to the hub on. Each machine has its own, so its uplink
    /// credentials can feed only its own source.
    pub fn deliver_prefix(&self) -> String {
        format!("$JS.S.{self}")
    }

    /// Subject the machine's [`OUTBOX_CONSUMER`] delivers the outbox to the hub on, under [`Self::deliver_prefix`].
    pub fn outbox_delivery(&self) -> String {
        format!("{}.{OUTBOX_CONSUMER}", self.deliver_prefix())
    }

    /// Reply prefix of the hub's own requests for the machine's outbox, with nats-server's `js_api_reply_v2` feature
    /// flag on the hub: `$JSC.R.<domain>.<account hash>.<stream>.`, then the consumer and a unique token.
    pub fn source_replies(&self) -> String {
        format!("$JSC.R.{self}.*.{OUTBOX_STREAM}")
    }

    /// What the hub's [`STREAM`] admits from the machine's outbox for `user` in `role`, as pairs of an
    /// [`INTAKE_STREAM`] subject filter and the subject it is stored under: exactly the inbox, notes and channel
    /// subjects the user may publish itself ([`subject::sendable`]), and for an ant its own dead letters, timeline
    /// and durable trail progress.
    /// With `inbox` false, no inbox subjects: a human's admission takes every inbox subject of a machine it is on, and
    /// the filters of one stream's sources may not overlap. A human's dead letters, of any ant, are written from
    /// what only the hub holds, so none are buffered.
    pub fn admitted(&self, user: &UserId, role: Role, inbox: bool) -> Vec<(String, String)> {
        let [own_inbox, own_notes, own_chan] = subject::sendable(user, role);
        let mut patterns = if inbox { vec![own_inbox, own_notes, own_chan] } else { vec![own_notes, own_chan] };
        if !role.is_human() {
            patterns.extend([subject::dead(user), subject::timeline_from(user), subject::trail_progress_of(user)]);
        }
        patterns
            .into_iter()
            .map(|pattern| {
                let filter = format!("ants.in.{self}.{}", subject::outbox(&pattern).expect("an outbox subject"));
                let mut n = 0;
                let destination: Vec<String> = pattern
                    .split('.')
                    .map(|token| match token {
                        "*" => {
                            n += 1;
                            format!("{{{{wildcard({n})}}}}")
                        }
                        token => token.to_owned(),
                    })
                    .collect();
                (filter, destination.join("."))
            })
            .collect()
    }

    /// What the hub's [`LINKS_BUCKET`] admits from the machine's outbox for ant `user`, as an [`INTAKE_STREAM`] subject
    /// filter and the subject it is stored under: exactly the links `user` passed on ([`link_outbox`]), under its own
    /// keys.
    pub fn admitted_links(&self, user: &UserId) -> (String, String) {
        let filter = format!("ants.in.{self}.ants.out.links.{user}.*.*");
        (filter, subject::kv(LINKS_BUCKET, format_args!("{user}.{{{{wildcard(1)}}}}.{{{{wildcard(2)}}}}")))
    }

    /// What the hub's [`OWNERS_BUCKET`] admits from the machine's outbox when a human runs on it, as an
    /// [`INTAKE_STREAM`] subject filter and the subject it is stored under: the owner records its humans kept there
    /// ([`owner_outbox`]), under their keys.
    pub fn admitted_owners(&self) -> (String, String) {
        let filter = format!("ants.in.{self}.ants.out.owners.*.*");
        (filter, subject::kv(OWNERS_BUCKET, "{{wildcard(1)}}.{{wildcard(2)}}"))
    }

    /// What the hub's attachments' store ([`FILES_BUCKET`]) admits from the machine's outbox for `user` in `role`, as
    /// an [`INTAKE_STREAM`] subject filter and the subject it is stored under: the chunks of attachments `user` may
    /// write itself ([`AttachmentHandle::outbox_chunk_subject`]), under their handles; for a human, those of any
    /// sender, as it sends under any to replay dead letters as they were.
    pub fn admitted_files(&self, user: &UserId, role: Role) -> (String, String) {
        let sender = if role.is_human() { String::new() } else { format!("{user}.") };
        (format!("ants.in.{self}.ants.out.files.{sender}>"), format!("$O.{FILES_BUCKET}.C.{sender}>"))
    }
}

impl Machine {
    /// The machine name a host name gives: its first label (`laptop` of `laptop.local`), each character a machine name
    /// cannot hold made `-`, cut to 64 characters; `machine` when nothing of it is left.
    pub fn from_hostname(hostname: &str) -> Self {
        let label = hostname.trim().split('.').next().unwrap_or_default();
        let name: String = label
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
            .skip_while(|c| !c.is_ascii_alphanumeric())
            .take(64)
            .collect();
        name.parse().unwrap_or_else(|_| Self("machine".to_owned()))
    }
}

impl RunId {
    /// A new, time-ordered run id.
    pub fn generate() -> Self {
        Self(Uuid::now_v7().to_string())
    }
}

impl TipId {
    /// A new, random tip id: 40 random bits in lowercase base32.
    pub fn generate() -> Self {
        let random = Uuid::new_v4();
        Self(data_encoding::BASE32_NOPAD.encode(&random.as_bytes()[..5]).to_ascii_lowercase())
    }
}

/// Short Git branch name for an ant's thread worktree.
pub fn worker_branch(ant: &UserId, thread: &ThreadId) -> String {
    format!("ants/{ant}/{thread}")
}

/// Parse a short `ants/<ant>/<thread>` branch name as produced by [`worker_branch`].
pub fn parse_worker_branch(branch: &str) -> Option<(UserId, ThreadId)> {
    let (ant, thread) = branch.strip_prefix("ants/")?.split_once('/')?;
    Some((ant.parse().ok()?, thread.parse().ok()?))
}

impl ThreadId {
    /// A new, time-ordered thread id.
    pub fn generate() -> Self {
        Self(Uuid::now_v7().to_string())
    }

    /// The id of the thread a top-level channel post with id `post` starts.
    pub(crate) fn of_post(post: Uuid) -> Self {
        Self(post.to_string())
    }

    /// The thread that gathers the reports of what `human`'s assistant did for it on `day` (UTC), in its inbox:
    /// `acts-YYYYMMDD-<human>`, the name cut and a hash of it added where it would not fit.
    pub fn activity(human: &UserId, day: chrono::NaiveDate) -> Self {
        let prefix = format!("{ACTIVITY_PREFIX}{}-", day.format("%Y%m%d"));
        let id = format!("{prefix}{human}");
        if id.len() <= 64 {
            return Self(id);
        }
        // FNV-1a: stable across builds, unlike the std hasher.
        let hash = human
            .as_str()
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3));
        let keep = 64 - prefix.len() - 17;
        Self(format!("{prefix}{}-{hash:016x}", &human.as_str()[..keep]))
    }

    /// When the thread started, as its id tells: the time of a generated id ([`ThreadId::generate`], the id of a task's
    /// thread or of the post that starts one), the start of the day (UTC) of an activity thread's. None for any other
    /// id. The clock that made the id may differ from the stream's, so a thread's first message is stored at about
    /// this time, not exactly then.
    pub fn started_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        if let Some(day) = self.activity_day() {
            return Some(day.and_hms_opt(0, 0, 0)?.and_utc());
        }
        let (secs, nanos) = Uuid::parse_str(&self.0).ok()?.get_timestamp()?.to_unix();
        chrono::DateTime::from_timestamp(i64::try_from(secs).ok()?, nanos)
    }

    /// The day (UTC) an activity thread gathers the reports of.
    fn activity_day(&self) -> Option<chrono::NaiveDate> {
        if !self.is_activity() {
            return None;
        }
        chrono::NaiveDate::parse_from_str(self.0.get(ACTIVITY_PREFIX.len()..ACTIVITY_PREFIX.len() + 8)?, "%Y%m%d").ok()
    }

    /// Whether the thread gathers an assistant's reports to its human ([`ThreadId::activity`]).
    pub fn is_activity(&self) -> bool {
        self.0.strip_prefix(ACTIVITY_PREFIX).is_some_and(|rest| {
            rest.len() > 9 && rest.as_bytes()[8] == b'-' && rest[..8].bytes().all(|b| b.is_ascii_digit())
        })
    }
}

const ACTIVITY_PREFIX: &str = "acts-";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::p;

    #[test]
    fn worker_branch_round_trip() {
        let ant = "dev-a".parse().unwrap();
        let thread = ThreadId::generate();
        let branch = worker_branch(&ant, &thread);
        assert_eq!(branch, format!("ants/dev-a/{thread}"));
        assert_eq!(parse_worker_branch(&branch), Some((ant, thread)));
    }

    #[test]
    fn worker_branch_requires_two_valid_ids_and_exact_prefix() {
        for name in [
            "main",
            "refs/heads/ants/a/t",
            "ant/a/t",
            "ants/a",
            "ants//t",
            "ants/a/",
            "ants/A/t",
            "ants/a/b.c",
            "ants/a/t/more",
        ] {
            assert_eq!(parse_worker_branch(name), None, "{name}");
        }
    }

    #[test]
    fn ids_reject_subject_metacharacters() {
        for bad in ["", "a.b", "*", ">", "dev a", "Dev", "-dev", &"x".repeat(65)] {
            assert!(bad.parse::<UserId>().is_err(), "{bad:?} should be rejected");
        }
        assert_eq!(p("dev-b2").as_str(), "dev-b2");
        assert!(serde_json::from_str::<UserId>(r#""a.b""#).is_err());
    }

    #[test]
    fn run_ids_are_tokens_other_than_the_index_key() {
        let run = RunId::generate();
        assert_eq!(run.as_str().parse::<RunId>().unwrap(), run);
        for bad in [TRAIL_RUNS_INDEX, TRAIL_STEPS, TRAIL_STEPS_ON, "a.b", "", "-r"] {
            assert!(bad.parse::<RunId>().is_err(), "{bad:?} should be rejected");
        }
    }

    #[test]
    fn tip_ids_are_eight_of_lowercase_base32() {
        let tip = TipId::generate();
        assert_eq!(tip.as_str().parse::<TipId>().unwrap(), tip);
        assert_ne!(tip, TipId::generate());
        assert!("k3f9q2ab".parse::<TipId>().is_err(), "9 is no base32 digit");
        for bad in ["k3f7q2a", "k3f7q2abc", "K3F7Q2AB", "k3f7q2a1", "k3f7.2ab"] {
            assert!(bad.parse::<TipId>().is_err(), "{bad:?} should be rejected");
        }
    }

    #[test]
    fn generated_thread_ids_are_valid_tokens() {
        let t = ThreadId::generate();
        assert_eq!(t.as_str().parse::<ThreadId>().unwrap(), t);
    }

    #[test]
    fn a_thread_s_id_tells_when_it_started_if_it_is_time_ordered_or_an_activity_thread() {
        let before = chrono::Utc::now() - chrono::TimeDelta::seconds(1);
        let started = ThreadId::generate().started_at().unwrap();
        assert!(started > before && started <= chrono::Utc::now(), "{started}");
        let post = ThreadId::of_post("0190a3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b".parse().unwrap());
        assert_eq!(post.started_at().unwrap().to_rfc3339(), "2024-07-11T21:30:24.749+00:00");
        let day = chrono::NaiveDate::from_ymd_opt(2026, 11, 17).unwrap();
        let acts = ThreadId::activity(&p("alice"), day).started_at();
        assert_eq!(acts.unwrap().to_rfc3339(), "2026-11-17T00:00:00+00:00");
        for other in ["t1", "acts-x", "acts-20261399-alice", "9f1c3f3e-3f0e-4b8e-8f3e-0b8f3e3f0e3f"] {
            assert_eq!(other.parse::<ThreadId>().unwrap().started_at(), None, "{other}");
        }
    }

    #[test]
    fn activity_threads_are_one_per_human_and_day_and_valid_tokens() {
        let day = chrono::NaiveDate::from_ymd_opt(2026, 11, 17).unwrap();
        let alice = ThreadId::activity(&p("alice"), day);
        assert_eq!(alice.as_str(), "acts-20261117-alice");
        assert!(alice.is_activity());
        assert_ne!(alice, ThreadId::activity(&p("alice"), day.succ_opt().unwrap()));
        let (long, longer) = (p(&"h".repeat(64)), p(&format!("{}x", "h".repeat(63))));
        let (a, b) = (ThreadId::activity(&long, day), ThreadId::activity(&longer, day));
        assert_ne!(a, b);
        assert!(a.is_activity() && b.is_activity());
        assert_eq!(a.as_str().parse::<ThreadId>().unwrap(), a);
        assert!(!ThreadId::generate().is_activity());
        assert!(!"acts-x".parse::<ThreadId>().unwrap().is_activity());
    }

    #[test]
    fn machine_names_are_one_token() {
        for bad in ["", "a.b", "m*", ">", "dev a", "-m", "_m", &"x".repeat(65)] {
            assert!(bad.parse::<Machine>().is_err(), "{bad:?} should be rejected");
        }
        assert_eq!("Mac_mini-2".parse::<Machine>().unwrap().as_str(), "Mac_mini-2");
    }

    #[test]
    fn a_host_name_gives_a_machine_name() {
        for (hostname, machine) in [
            ("Quangs-MacBook.local\n", "Quangs-MacBook"),
            ("build box", "build-box"),
            ("_x.y", "x"),
            ("", "machine"),
            ("--", "machine"),
        ] {
            assert_eq!(Machine::from_hostname(hostname).as_str(), machine, "{hostname:?}");
        }
        assert_eq!(Machine::from_hostname(&"h".repeat(80)).as_str().len(), 64);
    }
}
