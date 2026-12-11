//! The questions ants asked humans with ask_human that no answer was read to ([`Unanswered`]): taken from the messages
//! to a human and the answers from it, however they were read, not from every thread of the window. A reader that
//! knows which humans' questions it wants reads only those humans' inboxes and what they and their assistants sent,
//! which the stream finds by subject.

use std::collections::HashMap;

use ants_proto::{Envelope, Questions, Task, ThreadId, UserId, Uuid};
use chrono::{DateTime, Utc};
use serde::Serialize;

/// Questions to a human asked in one message, no answer read to them yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Open {
    /// The id of the message asking them, which an answer names and `ants answer` takes.
    pub id: Uuid,
    /// The stream sequence of that message.
    pub seq: u64,
    pub at: DateTime<Utc>,
    pub thread: ThreadId,
    /// The ant asking.
    pub from: UserId,
    /// The user asked: the human, or its assistant, which asks the human on only after a while.
    pub to: UserId,
    pub questions: Questions,
}

impl Open {
    /// What the questions ask in a line: the header or text of the first, and how many more follow.
    pub fn gist(&self) -> String {
        let Some(first) = self.questions.questions.first() else { return String::new() };
        let more = self.questions.questions.len() - 1;
        let more = if more == 0 { String::new() } else { format!(" (+{more} more)") };
        format!("{}{more}", first.header.as_deref().unwrap_or(&first.text))
    }
}

/// The questions of `open` asked on a thread of `task`: the thread of its attempt, and those it lists.
pub fn on_task<'a>(open: &'a [Open], task: &Task) -> Vec<&'a Open> {
    let attempt = task.attempt.as_ref().map(|a| &a.thread);
    open.iter().filter(|q| attempt == Some(&q.thread) || task.threads.iter().any(|t| t.thread == q.thread)).collect()
}

/// The valid questions and answers read, to tell which questions are open once all were read, in whatever order.
#[derive(Debug, Default)]
pub struct Unanswered {
    asked: Vec<(Open, Envelope)>,
    answers: HashMap<Uuid, Vec<(Envelope, UserId)>>,
}

impl Unanswered {
    /// Take in `envelope`, stored at `seq` at `at`, if it asks valid questions. Trust it only once its subject was
    /// checked ([`Envelope::check_subject`]).
    pub fn ask(&mut self, seq: u64, at: DateTime<Utc>, envelope: &Envelope) {
        let Some(questions) = envelope.asks() else { return };
        let open = Open {
            id: envelope.id,
            seq,
            at,
            thread: envelope.thread_id.clone(),
            from: envelope.from.clone(),
            to: envelope.to.clone(),
            questions: questions.clone(),
        };
        self.asked.push((open, Envelope { text: String::new(), ..envelope.clone() }));
    }

    /// Take in `envelope` if it carries an answer, `answerer` being who answers with it: the human its `on_behalf_of`
    /// names once that claim was verified, else its sender. Whether it answers valid questions is told once
    /// [`Unanswered::open`] knows them.
    pub fn answer(&mut self, envelope: &Envelope, answerer: UserId) {
        if let Some(answer) = &envelope.answer {
            self.answers
                .entry(answer.question)
                .or_default()
                .push((Envelope { text: String::new(), ..envelope.clone() }, answerer));
        }
    }

    /// The questions taken in that no answer taken in answers validly, oldest first.
    pub fn open(mut self) -> Vec<Open> {
        self.asked.sort_by_key(|(open, _)| open.seq);
        self.asked
            .into_iter()
            .filter(|(open, question)| {
                let answers = self.answers.get(&open.id).map_or(&[][..], Vec::as_slice);
                !answers.iter().any(|(answer, by)| answer.answers_as(question, by).is_some())
            })
            .map(|(open, _)| open)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{Pick, Question};

    use super::*;
    use crate::p;

    fn asking(thread: &ThreadId, from: &str, to: &str, text: &str) -> Envelope {
        let options = ["yes".to_owned(), "no".to_owned()];
        let question = Question::new(text, &options, true).unwrap();
        Envelope::asking(thread.clone(), p(from), p(to), question)
    }

    fn at(seq: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(seq, 0).unwrap()
    }

    #[test]
    fn a_question_is_open_until_a_valid_answer_to_it_is_read_whatever_the_order() {
        let thread = ThreadId::generate();
        let (first, second) = (asking(&thread, "impa", "quang", "Ship?"), asking(&thread, "impa", "quang", "Tag?"));
        let answer = Envelope::answering(&first, p("quang"), vec![Pick::option(1)]).unwrap();
        let mut read = Unanswered::default();
        read.answer(&answer, p("quang"));
        read.ask(7, at(7), &second);
        read.ask(3, at(3), &first);
        let open = read.open();
        assert_eq!(open.iter().map(|o| (o.id, o.seq)).collect::<Vec<_>>(), [(second.id, 7)]);
        assert_eq!((open[0].from.as_str(), open[0].to.as_str()), ("impa", "quang"));
    }

    #[test]
    fn an_answer_by_the_wrong_user_or_to_other_questions_answers_nothing() {
        let thread = ThreadId::generate();
        let asked = asking(&thread, "impa", "quang", "Ship?");
        let answer = Envelope::answering(&asked, p("quang"), vec![Pick::option(1)]).unwrap();
        let mut read = Unanswered::default();
        read.ask(1, at(1), &asked);
        read.answer(&answer, p("mallory"));
        let other = Envelope::answering(&asking(&thread, "impa", "quang", "Tag?"), p("quang"), vec![Pick::option(1)]);
        read.answer(&other.unwrap(), p("quang"));
        assert_eq!(read.open().len(), 1);
    }

    #[test]
    fn a_message_asking_nothing_valid_is_no_question() {
        let thread = ThreadId::generate();
        let mut plain = Envelope::on_thread(thread, p("impa"), p("quang"), "hello".to_owned());
        let mut read = Unanswered::default();
        read.ask(1, at(1), &plain);
        plain.question = Some(Questions { questions: Vec::new() });
        read.ask(2, at(2), &plain);
        assert!(read.open().is_empty());
    }
}
