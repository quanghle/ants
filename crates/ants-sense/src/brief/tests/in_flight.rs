//! Tests of the ant's other threads in flight in the brief: what each line tells, the asking thread left out, the
//! section's place and absence, sense_brief showing them, and their cut with the work sections over the budget.

use std::sync::Mutex;

use ants_proto::PlanStep;

use super::*;
use crate::{InFlight, Prompts};

/// The prompts the daemon tells in flight, the same for every ant asked of.
#[derive(Default)]
struct Running(Mutex<Vec<InFlight>>);

impl Prompts for Running {
    fn in_flight(&self, ant: &UserId) -> Vec<InFlight> {
        assert_eq!(ant.as_str(), "dev-a");
        self.0.lock().unwrap().clone()
    }
}

fn step(content: &str, status: &str) -> PlanStep {
    PlanStep { content: content.into(), status: status.into() }
}

fn prompt(thread: &str, from: &str, text: &str, started: &str, plan: Vec<PlanStep>) -> InFlight {
    InFlight {
        thread: thread.parse().unwrap(),
        from: from.parse().unwrap(),
        text: text.into(),
        started: started.parse().unwrap(),
        plan,
    }
}

/// sense with every section of a brief, telling `prompts` in flight.
async fn running(prompts: Vec<InFlight>) -> Sense {
    let (sense, _) = filled().await;
    sense.with_prompts(Arc::new(Running(Mutex::new(prompts))))
}

const HEADING: &str = "## Other threads in flight";

#[tokio::test]
async fn the_brief_lists_the_ant_s_other_threads_in_flight_after_the_handoffs_but_not_its_own() {
    let plan = vec![step("Read the issue", "completed"), step("Open the PR", "in_progress"), step("Ask", "pending")];
    let sense = running(vec![
        prompt(THIRD, "zelda", "Second   task\nnow yours", "2025-01-01T11:58:00Z", Vec::new()),
        prompt(OTHER, "zelda-squid-tests", "solid-squid-t6gn, now yours", "2025-01-01T11:59:23Z", plan),
        prompt(THREAD, "alice", "This very thread", "2025-01-01T11:59:50Z", Vec::new()),
    ])
    .await;
    let brief = session_brief(&sense, 12_000).await;
    let at = position(&brief, HEADING);
    assert!(position(&brief, "## Unacknowledged handoffs") < at && at < position(&brief, "## Memories"), "{brief}");
    let lines: Vec<_> = brief[at..].lines().skip(1).take_while(|line| line.starts_with("- thread ")).collect();
    assert_eq!(
        lines,
        [
            format!("- thread {THIRD}, for 2m, from zelda: \"Second task now yours\""),
            format!(
                "- thread {OTHER}, for 37s, from zelda-squid-tests: \"solid-squid-t6gn, now yours\"; at: Open the PR"
            ),
        ],
        "{brief}"
    );
    assert!(!brief.contains("This very thread"), "{brief}");
}

#[tokio::test]
async fn sense_brief_shows_the_threads_in_flight_as_they_are_when_called() {
    let prompts = Arc::new(Running::default());
    let (sense, _) = filled().await;
    let sense = sense.with_prompts(prompts.clone());
    let shown = async || call(&sense, brief, THREAD, json!({})).await.text;
    assert!(!shown().await.contains(HEADING), "none in flight, none shown");
    let done = vec![step("Write the fix", "completed"), step("Push it", "completed")];
    prompts.0.lock().unwrap().push(prompt(OTHER, "alice", "Fix the parser", "2025-01-01T09:55:00Z", done));
    let text = shown().await;
    position(&text, &format!("- thread {OTHER}, for 2h05m, from alice: \"Fix the parser\"; done: Push it"));
}

#[tokio::test]
async fn a_long_message_is_cut_to_its_start_and_many_threads_to_the_oldest() {
    let long = format!("Begin {}", "word ".repeat(100));
    let mut prompts = vec![prompt(OTHER, "alice", &long, "2024-12-30T09:00:00Z", Vec::new())];
    for i in 0..MAX_IN_FLIGHT {
        let thread = format!("019a7d2c-0000-7000-8000-0000000001{i:02}");
        prompts.push(prompt(&thread, "bob", &format!("Task {i}"), "2025-01-01T11:00:00Z", Vec::new()));
    }
    let brief = session_brief(&running(prompts).await, 12_000).await;
    let line = brief.lines().find(|line| line.contains(OTHER) && line.contains("Begin")).expect(&brief);
    assert!(line.contains("for 2d3h") && line.ends_with("…\""), "{line}");
    assert_eq!(line.split('"').nth(1).unwrap().chars().count(), crate::IN_FLIGHT_CHARS, "{line}");
    let task = |i: usize| format!("\"Task {i}\"");
    assert!(brief.contains(&task(MAX_IN_FLIGHT - 2)) && !brief.contains(&task(MAX_IN_FLIGHT - 1)), "{brief}");
    position(&brief[position(&brief, HEADING)..], &format!("{MORE}sense_brief"));
}

#[tokio::test]
async fn over_its_budget_the_brief_cuts_the_threads_in_flight_with_the_work() {
    let prompts: Vec<_> = (0..MAX_IN_FLIGHT)
        .map(|i| {
            let thread = format!("019a7d2c-0000-7000-8000-0000000001{i:02}");
            prompt(&thread, "bob", &format!("Task {i}: {}", "polish ".repeat(20)), "2025-01-01T11:00:00Z", Vec::new())
        })
        .collect();
    let sense = running(prompts).await;
    let full = session_brief(&sense, 64_000).await;
    let section = &full[position(&full, HEADING)..];
    let section = &section[..section.find("\n\n## ").unwrap()];
    let brief = session_brief(&sense, (full.len() - section.len() / 2) as u32).await;
    position(&brief, &format!("{MORE}sense_brief"));
    assert!(!brief.contains("Task 7"), "{brief}");
    position(&brief, "- sense_checkpoint: after each step");
}
