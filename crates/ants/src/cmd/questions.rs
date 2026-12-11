//! `ants questions`: every question an ant asked the CLI's human that no answer was read to, across threads.

use std::time::Duration;

use ants_client::questions::Open;
use anyhow::Result;
use chrono::Utc;

use crate::connection::Nats;
use crate::messages::{inbox, questions};
use crate::people::behalf::Checker;
use crate::text::ago;
use crate::threads::thread;

/// `ants questions`: the open questions to the CLI's human asked within `since`, oldest first, as lines or JSON objects.
pub(crate) async fn run(nats: &Nats<'_>, since: Duration, json: bool) -> Result<()> {
    let js = thread::connect(nats).await?;
    let checker = Checker::new(nats, &js);
    let open = questions::open_for(&js, &checker, &nats.me.id, since).await?;
    if open.is_empty() && !json {
        println!("no open questions");
    }
    let now = Utc::now();
    for question in &open {
        println!("{}", if json { serde_json::to_string(question)? } else { render(question, now) });
    }
    Ok(())
}

/// A question as the terminal shows it: its message, thread, asker and age, then the questions with their options
/// numbered and the command that answers them.
fn render(open: &Open, now: chrono::DateTime<Utc>) -> String {
    let asked = format!(
        "● {} -> {} · {} · message {} · thread {}",
        open.from,
        open.to,
        ago(open.at, now),
        open.id,
        open.thread
    );
    let text = inbox::render_question(open.id, &open.questions, Vec::new());
    let text: Vec<String> = ants_proto::lines(&text).lines().map(|line| format!("  {line}")).collect();
    format!("{asked}\n{}", text.join("\n"))
}

#[cfg(test)]
mod tests {
    use ants_proto::{Question, Questions, ThreadId, Uuid};

    use super::*;

    #[test]
    fn a_question_shows_its_message_thread_asker_and_how_to_answer_it() {
        let question = Question::new("Which port?", &["80".to_owned(), "443".to_owned()], true).unwrap();
        let open = Open {
            id: Uuid::from_u128(9),
            seq: 3,
            at: "2026-12-01T10:00:00Z".parse().unwrap(),
            thread: ThreadId::generate(),
            from: "impa".parse().unwrap(),
            to: "quang".parse().unwrap(),
            questions: Questions { questions: vec![question] },
        };
        let text = render(&open, "2026-12-01T12:00:00Z".parse().unwrap());
        let head = format!("● impa -> quang · 2h ago · message {} · thread {}", open.id, open.thread);
        assert_eq!(text.lines().next(), Some(head.as_str()));
        assert!(text.contains(&format!("`ants answer {} N|TEXT`", open.id)), "{text}");
        assert!(text.lines().skip(1).all(|l| l.starts_with("  ")), "{text}");
    }
}
