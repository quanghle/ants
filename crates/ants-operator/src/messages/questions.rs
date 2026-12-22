//! The questions ants asked humans that no answer was read to, whatever their threads: found by the subjects of the
//! humans' inboxes and of what they and their assistants sent, not by reading every message of the window, which on a
//! colony with a large stream is more than a view can wait for. What `ants task show` tells of them.

use std::ops::ControlFlow;
use std::time::Duration;

use ants_client::inbox::parse;
use ants_client::questions::{Open, Unanswered};
use ants_daemon::stream::reading::{self, Reading};
use ants_proto::{Acting, UserId, subject};
use anyhow::{Context as _, Result};
use async_nats::jetstream;
use chrono::{DateTime, Utc};

use crate::connection::Nats;
use crate::people::behalf::Checker;
use crate::threads::thread;

/// The questions to `human` that no answer was read to, asked within `since` (everything the stream keeps for zero),
/// oldest first: those asked to the human, less those it or its assistant answered.
pub async fn open_for(
    js: &jetstream::Context,
    checker: &Checker,
    human: &UserId,
    since: Duration,
) -> Result<Vec<Open>> {
    let start = thread::window(since);
    let mut unanswered = Unanswered::default();
    let asked = async {
        let filter = subject::inbox_of(human);
        let mut read = Vec::new();
        reading::read_back(js, "", Reading::Gets, &filter, start, |seq, at, subject, payload| {
            if let Ok(envelope) = parse(subject, payload)
                && envelope.to == *human
            {
                read.push((seq, DateTime::<Utc>::from(at), envelope));
            }
            ControlFlow::Continue(())
        })
        .await
        .context("reading the questions to the human")?;
        anyhow::Ok(read)
    };
    let sent = async {
        let mut read = Vec::new();
        for who in std::iter::once(human.clone()).chain(checker.assistant(human).await) {
            let filter = subject::inbox_from(&who);
            reading::read_back(js, "", Reading::Gets, &filter, start, |_, _, subject, payload| {
                if let Ok(envelope) = parse(subject, payload)
                    && envelope.answer.is_some()
                {
                    read.push(envelope);
                }
                ControlFlow::Continue(())
            })
            .await
            .context("reading the answers of the human")?;
        }
        anyhow::Ok(read)
    };
    let (asked, sent) = futures::try_join!(asked, sent)?;
    for (seq, at, envelope) in &asked {
        unanswered.ask(*seq, *at, envelope);
    }
    for envelope in sent {
        let by = match checker.check(&envelope.from, envelope.on_behalf_of.as_ref()).await {
            Acting::For(human) => human,
            Acting::Own | Acting::Forged(_) => envelope.from.clone(),
        };
        unanswered.answer(&envelope, by);
    }
    Ok(unanswered.open())
}

/// [`open_for`] each of `humans`, their questions together, oldest first.
pub async fn open_for_all(
    js: &jetstream::Context,
    checker: &Checker,
    humans: impl IntoIterator<Item = &UserId>,
    since: Duration,
) -> Result<Vec<Open>> {
    let reads = humans.into_iter().map(|human| open_for(js, checker, human, since));
    let mut open: Vec<Open> = futures::future::try_join_all(reads).await?.into_iter().flatten().collect();
    open.sort_by_key(|o| (o.at, o.seq));
    Ok(open)
}

/// How far back the questions of a task's threads are looked for: a task's threads outlive a status line's window.
const TASK_SINCE: Duration = Duration::from_hours(24 * 30);

/// The open questions to any human of the bus, for the views of tasks; None when the CLI's credentials are an ant's,
/// which read no other inbox.
pub async fn open_for_humans(nats: &Nats<'_>, js: &jetstream::Context) -> Result<Option<Vec<Open>>> {
    if !nats.me.role.is_human() {
        return Ok(None);
    }
    let humans = crate::people::humans::load(js, &nats.me).await;
    open_for_all(js, &Checker::new(nats, js), humans.iter(), TASK_SINCE).await.map(Some)
}

#[cfg(test)]
mod tests {
    use ants_daemon::bus;
    use ants_proto::{Envelope, Pick, Question, Role, ThreadId};

    use super::*;
    use crate::test_support::Server;

    fn user(name: &str) -> UserId {
        name.parse().unwrap()
    }

    fn asking(thread: &ThreadId, ant: &str, human: &str, text: &str) -> Envelope {
        let question = Question::new(text, &["yes".to_owned(), "no".to_owned()], true).unwrap();
        Envelope::asking(thread.clone(), user(ant), user(human), question)
    }

    /// Runs as alice and the ants with their own credentials, so the reads are those the human's permissions allow.
    #[tokio::test]
    async fn the_questions_no_answer_was_stored_to_are_found_across_threads_without_reading_the_others() {
        let Some(server) = Server::start() else { return };
        let alice = user("alice");
        let creds = server.creds_as(&alice, Role::Human);
        let nats = Nats::new(&server.url, Some(&creds), None, None).unwrap();
        let (_, js) = nats.connect("test").await.unwrap();
        bus::ensure_stream(&js).await.unwrap();
        let (_, impa) = server.connect(&user("impa")).await;
        let (_, link) = server.connect(&user("link")).await;
        let (one, two, three) = (ThreadId::generate(), ThreadId::generate(), ThreadId::generate());
        let answered = asking(&one, "impa", "alice", "Ship it?");
        let waiting = asking(&two, "impa", "alice", "Which port?");
        let others = asking(&three, "link", "bob", "Not for alice");
        let noise = Envelope::on_thread(three.clone(), user("link"), user("impa"), "no question".to_owned());
        for (js, envelope) in [(&impa, &answered), (&impa, &waiting), (&link, &others), (&link, &noise)] {
            bus::publish(js, envelope).await.unwrap();
        }
        let answer = Envelope::answering(&answered, alice.clone(), vec![Pick::option(1)]).unwrap();
        bus::publish(&js, &answer).await.unwrap();

        let checker = Checker::new(&nats, &js);
        let open = open_for(&js, &checker, &alice, Duration::from_hours(1)).await.unwrap();
        assert_eq!(open.iter().map(|o| (o.id, o.thread.clone())).collect::<Vec<_>>(), [(waiting.id, two)]);
        assert_eq!(open[0].from, user("impa"));
        let all = open_for_all(&js, &checker, &[alice, user("bob")], Duration::from_hours(1)).await.unwrap();
        assert_eq!(all.iter().map(|o| o.id).collect::<Vec<_>>(), [waiting.id, others.id]);
    }
}
