//! What the entries read tell of each thread ([`Facts`]): who said what to whom on it, what it is stuck on, the
//! questions to the human no answer was read to yet and the messages in the human's inbox, which its home
//! ([`crate::home`]) and a client's view of its threads derive what waits on the human from.

use std::collections::{BTreeMap, HashMap, HashSet};

use ants_proto::{Acting, ChannelId, EscalationReason, NoticeKind, Questions, ThreadId, UserId, Uuid};
use chrono::{DateTime, Utc};

use crate::entry::{Entry, Kind};
use crate::{inbox, sealed};

/// Something on a thread that may need the human: an escalation, a daemon's notice holding the thread or a dead letter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alert {
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub text: String,
    /// The dead letter it is, or a daemon's notice of giving up on a message tells of, by stream sequence.
    pub dead: Option<u64>,
}

/// A message on a thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Said {
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub from: UserId,
    pub to: UserId,
}

/// Questions to the human, asked in one message, no answer was read to yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked {
    /// The id of the questions' envelope, which an answer names.
    pub id: Uuid,
    /// The stream sequence of that envelope.
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub from: UserId,
    pub question: Questions,
}

/// A message to the human, in its inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inboxed {
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub kind: Kind,
    pub from: UserId,
    /// For whom `from` sent it, as the reader checked its claim.
    pub acting: Acting,
    pub channel: Option<ChannelId>,
    /// Its text, or what a sealed one not opened reads in its place ([`sealed::unopened_text`]).
    pub text: String,
}

impl Inboxed {
    /// Who it is from: the human its sender acts for, else its sender.
    pub fn speaker(&self) -> &UserId {
        acting_for(&self.acting).unwrap_or(&self.from)
    }
}

/// What a thread's entries tell of it.
#[derive(Debug, Default)]
pub struct Fact {
    /// Each user's last message, post or note on it, the human an assistant sent one for among them.
    pub(crate) sent: HashMap<UserId, u64>,
    /// Each user's last inbox message on it, by sequence and id.
    pub(crate) received: HashMap<UserId, (u64, Option<Uuid>)>,
    /// The last message each ant's prompt ended with no reply sent to ([`Kind::NoReply`]): answered all the same.
    pub(crate) ended: HashMap<UserId, Uuid>,
    /// The last escalation to each user, but for tool requests, which a client reads apart.
    pub(crate) escalated: HashMap<UserId, Alert>,
    /// The last notice of each ant whose harness could not serve, its messages waiting ([`waits`]), with the user it
    /// reached.
    pub(crate) waiting: HashMap<UserId, (UserId, Alert)>,
    /// Each user's last message, post or note on it, or prompt ended with no reply sent.
    pub(crate) answered: HashMap<UserId, u64>,
    /// The last message given up on.
    pub(crate) dead: Option<Alert>,
    /// The last daemon's notice of a task board to the human ([`NoticeKind::is_task`]): a task assigned to it, a stall
    /// that climbed to it, a board running empty.
    pub(crate) task: Option<(NoticeKind, Alert)>,
    /// The questions to the human no answer was read to yet.
    pub(crate) questions: Vec<Asked>,
    /// Each sender and recipient a message or escalation on it went between.
    between: HashSet<(UserId, UserId)>,
    /// Who posted on it to a channel.
    posted: HashSet<UserId>,
    /// The thread's owner, as the first entry naming one says.
    pub owner: Option<UserId>,
    /// The stream sequence of its last message, post or note read ([`Kind::reopens`]); 0 for none.
    pub last_reopening: u64,
    pub latest: Option<Said>,
    /// The turns left that its latest message, post or note carries.
    pub turns: Option<u32>,
    /// Who first messaged each user on it, in the order they were first messaged: who delegated to whom.
    pub asked: Vec<(UserId, UserId)>,
    /// The messages to the human.
    pub inbox: Vec<Inboxed>,
}

impl Fact {
    /// Whether `ant` is on the thread where a human, as `is_human` tells, reaches it: it posted there to a channel, or
    /// a message or escalation there went between it and a human. An ant only other ants messaged there is not, as a
    /// reply there goes to another ant.
    pub fn reaches(&self, ant: &UserId, is_human: impl Fn(&UserId) -> bool) -> bool {
        self.posted.contains(ant)
            || self.between.iter().any(|(from, to)| (from == ant && is_human(to)) || (to == ant && is_human(from)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FactKey(u64, Option<(Option<UserId>, Uuid)>);

/// What the entries read tell of each thread.
#[derive(Debug, Default)]
pub struct Facts {
    facts: HashMap<ThreadId, Fact>,
    rows: HashMap<ThreadId, BTreeMap<FactKey, Entry>>,
    #[cfg(test)]
    folds: HashMap<ThreadId, usize>,
    #[cfg(test)]
    folded_rows: HashMap<ThreadId, usize>,
}

impl Facts {
    /// Replace the facts of a thread from the rows that currently feed it.
    pub fn replace(&mut self, thread: &ThreadId, entries: &[Entry], me: &UserId) {
        let rows =
            entries.iter().filter(|entry| !entry.forged).map(|entry| (Self::key(entry), entry.clone())).collect();
        if self.rows.get(thread) == Some(&rows) {
            return;
        }
        if rows.is_empty() {
            self.rows.remove(thread);
            self.facts.remove(thread);
        } else {
            self.rows.insert(thread.clone(), rows);
            self.fold_thread(thread, me);
        }
    }

    /// Take in `entry`, read by `me`. A forged one tells nothing.
    pub fn add(&mut self, entry: &Entry, me: &UserId) {
        self.add_many(std::slice::from_ref(entry), me);
    }

    /// Take rows from any part in stream order, folding new rows in place and refolding once per thread for older rows.
    pub fn add_many(&mut self, entries: &[Entry], me: &UserId) {
        let mut touched = HashMap::<ThreadId, BTreeMap<FactKey, &Entry>>::new();
        for entry in entries.iter().filter(|entry| !entry.forged) {
            touched.entry(entry.thread_id.clone()).or_default().entry(Self::key(entry)).or_insert(entry);
        }
        for (thread, entries) in touched {
            let rows = self.rows.entry(thread.clone()).or_default();
            let last = rows.last_key_value().map(|(key, _)| key.clone());
            let mut older = false;
            let mut added = Vec::new();
            for (key, entry) in entries {
                if let std::collections::btree_map::Entry::Vacant(slot) = rows.entry(key.clone()) {
                    slot.insert(entry.clone());
                    older |= last.as_ref().is_some_and(|last| key < *last);
                    added.push(entry);
                }
            }
            if added.is_empty() {
                continue;
            }
            if older || last.is_none() {
                self.fold_thread(&thread, me);
            } else {
                let fact = self.facts.entry(thread.clone()).or_default();
                #[cfg(test)]
                {
                    *self.folded_rows.entry(thread).or_default() += added.len();
                }
                for entry in added {
                    Self::fold(fact, entry, me);
                }
            }
        }
    }

    fn key(entry: &Entry) -> FactKey {
        FactKey(entry.seq, entry.no_reply.as_ref().map(|end| (entry.from.clone(), end.message)))
    }

    fn fold_thread(&mut self, thread: &ThreadId, me: &UserId) {
        let mut fact = Fact::default();
        if let Some(rows) = self.rows.get(thread) {
            for row in rows.values() {
                Self::fold(&mut fact, row, me);
            }
            #[cfg(test)]
            {
                *self.folded_rows.entry(thread.clone()).or_default() += rows.len();
            }
        }
        self.facts.insert(thread.clone(), fact);
        #[cfg(test)]
        {
            *self.folds.entry(thread.clone()).or_default() += 1;
        }
    }

    fn fold(fact: &mut Fact, entry: &Entry, me: &UserId) {
        if fact.owner.is_none() {
            fact.owner.clone_from(&entry.owner);
        }
        if entry.kind.reopens() {
            fact.last_reopening = fact.last_reopening.max(entry.seq);
        }
        let alert = |dead| Alert { seq: entry.seq, at: entry.stored_at, text: entry.text.clone(), dead };
        if let (true, Some(from)) = (inbox::inboxed(entry, me), &entry.from) {
            fact.inbox.push(Inboxed {
                seq: entry.seq,
                at: entry.stored_at,
                kind: entry.kind,
                from: from.clone(),
                acting: entry.acting.clone(),
                channel: entry.channel.clone(),
                text: sealed::unopened_text(entry.sealed).map_or_else(|| entry.text.clone(), str::to_owned),
            });
        }
        if let Some(notice) = entry.notice
            && notice.is_task()
            && inbox::inboxed(entry, me)
        {
            fact.task = Some((notice, alert(None)));
            return;
        }
        if let Some(notice) = entry.notice {
            // A daemon's notice answers nothing: only one a human has to act on reaches the inbox, and only one holding
            // the thread counts, as what the thread is stuck on.
            if let (true, Some(to)) = (notice.needs_action(), &entry.to) {
                // The notice of giving up on a message follows its dead letter: with none read before it, the
                // letter was replayed or dropped already, and the thread is held no more.
                let gave_up = notice == NoticeKind::GaveUp && entry.in_reply_to.is_some();
                let dead = fact.dead.as_ref().filter(|_| gave_up).map(|d| d.seq);
                if let (true, Some(from)) = (waits(notice), &entry.from) {
                    fact.waiting.insert(from.clone(), (to.clone(), alert(None)));
                } else if notice.holds_thread() && (!gave_up || dead.is_some()) {
                    fact.escalated.insert(to.clone(), alert(dead));
                }
            }
            return;
        }
        if let Some(from) = &entry.from
            && matches!(entry.kind, Kind::Message | Kind::Post | Kind::Note)
        {
            fact.sent.entry(from.clone()).and_modify(|seq| *seq = (*seq).max(entry.seq)).or_insert(entry.seq);
            if let Some(human) = acting_for(&entry.acting) {
                fact.sent.entry(human.clone()).and_modify(|seq| *seq = (*seq).max(entry.seq)).or_insert(entry.seq);
            }
            fact.answered.entry(from.clone()).and_modify(|seq| *seq = (*seq).max(entry.seq)).or_insert(entry.seq);
            if entry.turns.is_some() && fact.last_reopening <= entry.seq {
                fact.turns = entry.turns;
            }
        }
        match (entry.kind, &entry.from, &entry.to) {
            (Kind::Message | Kind::Escalation, Some(from), Some(to)) => {
                fact.between.insert((from.clone(), to.clone()));
            }
            (Kind::Post, Some(from), _) => {
                fact.posted.insert(from.clone());
            }
            _ => {}
        }
        match (entry.kind, &entry.from, &entry.to) {
            (Kind::Message, Some(from), Some(to)) => {
                if !fact.asked.iter().any(|(_, asked)| asked == to) {
                    fact.asked.push((from.clone(), to.clone()));
                }
                if fact.received.get(to).is_none_or(|(seq, _)| *seq < entry.seq) {
                    fact.received.insert(to.clone(), (entry.seq, entry.id));
                }
                if fact.latest.as_ref().is_none_or(|said| said.seq < entry.seq) {
                    fact.latest =
                        Some(Said { seq: entry.seq, at: entry.stored_at, from: from.clone(), to: to.clone() });
                }
            }
            (Kind::Escalation, _, Some(to)) if entry.reason != Some(EscalationReason::Approval) => {
                fact.escalated.insert(to.clone(), alert(None));
            }
            (Kind::Dead, _, _) => fact.dead = Some(alert(Some(entry.seq))),
            (Kind::NoReply, Some(ant), _) => {
                if let Some(end) = &entry.no_reply
                    && fact.answered.get(ant).is_none_or(|seq| *seq <= entry.seq)
                {
                    fact.ended.insert(ant.clone(), end.message);
                }
                fact.answered.entry(ant.clone()).and_modify(|seq| *seq = (*seq).max(entry.seq)).or_insert(entry.seq);
            }
            _ => {}
        }
        if let Some(answer) = &entry.answer {
            fact.questions.retain(|q| q.id != answer.question);
        }
        if inbox::holds(entry, me)
            && let (Some(question), Some(id), Some(from)) = (&entry.question, entry.id, &entry.from)
        {
            let asked =
                Asked { id, seq: entry.seq, at: entry.stored_at, from: from.clone(), question: question.clone() };
            fact.questions.push(asked);
        }
    }

    pub fn get(&self, thread: &ThreadId) -> Option<&Fact> {
        self.facts.get(thread)
    }

    /// The threads any entry was read on.
    pub fn threads(&self) -> impl Iterator<Item = &ThreadId> {
        self.facts.keys()
    }
}

/// The human an act is for, when its claim stands.
fn acting_for(acting: &Acting) -> Option<&UserId> {
    match acting {
        Acting::For(human) => Some(human),
        Acting::Own | Acting::Forged(_) => None,
    }
}

/// Whether a notice of `kind` tells of an ant unable to serve, its harness or the thread's git worktree, its messages
/// waiting until it serves again.
pub fn waits(kind: NoticeKind) -> bool {
    matches!(
        kind,
        NoticeKind::SignedOut | NoticeKind::Quota | NoticeKind::Failing | NoticeKind::NoFallback | NoticeKind::Worktree
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(seq: u64, from: &str, to: &str) -> Entry {
        let mut entry =
            Entry::new(seq, DateTime::from_timestamp(seq as i64, 0).unwrap(), Kind::Message, "019a".parse().unwrap());
        entry.from = Some(from.parse().unwrap());
        entry.to = Some(to.parse().unwrap());
        entry
    }

    #[test]
    fn facts_recompute_in_sequence_order_for_every_arrival_order() {
        let me = "alice".parse().unwrap();
        let mut one = row(1, "alice", "dev-a");
        one.owner = Some("alice".parse().unwrap());
        let mut two = row(2, "dev-a", "alice");
        two.owner = Some("bob".parse().unwrap());
        let three = row(3, "dev-b", "alice");
        for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
            let mut facts = Facts::default();
            for index in order {
                facts.add([&one, &two, &three][index], &me);
            }
            let fact = facts.get(&one.thread_id).unwrap();
            assert_eq!(fact.inbox.iter().map(|row| row.seq).collect::<Vec<_>>(), [2, 3], "{order:?}");
            assert_eq!(fact.asked.iter().map(|(_, to)| to.as_str()).collect::<Vec<_>>(), ["dev-a", "alice"]);
            assert_eq!(fact.owner.as_ref().map(UserId::as_str), Some("alice"));
        }
    }

    #[test]
    fn batched_facts_fold_once_per_touched_thread_and_ignore_repeats_and_equal_replacements() {
        let me = "alice".parse().unwrap();
        let one = row(1, "alice", "dev-a");
        let two = row(2, "dev-a", "alice");
        let three = row(3, "dev-b", "alice");
        let mut other = row(4, "dev-a", "alice");
        other.thread_id = "019b".parse().unwrap();
        for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2]] {
            let mut facts = Facts::default();
            facts.add_many(&[one.clone(), other.clone()], &me);
            assert_eq!(facts.folds.get(&one.thread_id), Some(&1));
            assert_eq!(facts.folds.get(&other.thread_id), Some(&1));
            facts.add_many(&[one.clone(), other.clone()], &me);
            facts.replace(&one.thread_id, std::slice::from_ref(&one), &me);
            assert_eq!(facts.folds.get(&one.thread_id), Some(&1));
            let rows = [one.clone(), two.clone(), three.clone(), other.clone()];
            facts.add_many(&order.map(|i| rows[i].clone()), &me);
            assert_eq!(facts.folds.get(&one.thread_id), Some(&1));
            assert_eq!(facts.folds.get(&other.thread_id), Some(&1));
            assert_eq!(facts.get(&one.thread_id).unwrap().inbox.iter().map(|e| e.seq).collect::<Vec<_>>(), [2, 3]);
            facts.replace(&one.thread_id, &[three.clone(), one.clone(), two.clone()], &me);
            assert_eq!(facts.folds.get(&one.thread_id), Some(&1));
        }
    }

    #[test]
    fn in_order_adds_do_not_refold_and_an_older_row_refolds_once() {
        let me = "alice".parse().unwrap();
        let rows = (1..=100).map(|seq| row(seq, "dev-a", "alice")).collect::<Vec<_>>();
        let mut facts = Facts::default();
        facts.add(&rows[0], &me);
        for row in &rows[1..] {
            facts.add(row, &me);
        }
        assert_eq!(facts.folds.get(&rows[0].thread_id).copied().unwrap_or_default(), 1);
        facts.add_many(&rows[1..], &me);
        assert_eq!(facts.folds.get(&rows[0].thread_id).copied().unwrap_or_default(), 1);
        assert_eq!(facts.folded_rows.get(&rows[0].thread_id), Some(&100));
        let older = row(0, "alice", "dev-a");
        let another = row(101, "dev-a", "alice");
        facts.add_many(&[another, older.clone(), older], &me);
        assert_eq!(facts.folds.get(&rows[0].thread_id).copied().unwrap_or_default(), 2);
        assert_eq!(facts.folded_rows.get(&rows[0].thread_id), Some(&202));
        assert_eq!(facts.get(&rows[0].thread_id).unwrap().inbox.len(), 101);
    }
}
