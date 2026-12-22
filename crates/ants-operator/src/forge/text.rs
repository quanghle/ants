//! A forge's pull request and merge queue as text for the pager: what a forge says is untrusted, so each text of it
//! is cleaned ([`clean`]) before it is shown.

use std::fmt::Write as _;

use chrono::DateTime;

use super::{Check, Comment, Found, PullDetails, QueueEntry};

/// Most characters of a pull request's or a comment's body shown; the rest is told by its count.
const BODY: usize = 2000;
/// Most comments and commits shown, the newest.
const MOST: usize = 50;

/// `text` with every control character but the line break and the tab dropped, and the characters that reorder what
/// is shown around them: a terminal escape sequence in a forge's text never reaches the terminal.
pub fn clean(text: &str) -> String {
    text.chars()
        .filter(|c| {
            matches!(c, '\n' | '\t')
                || !(c.is_control() || ('\u{202A}'..='\u{202E}').contains(c) || ('\u{2066}'..='\u{2069}').contains(c))
        })
        .collect()
}

/// `text` cleaned to one line, at most `max` characters.
fn line(text: &str, max: usize) -> String {
    let one: String = clean(text).split_whitespace().collect::<Vec<_>>().join(" ");
    shorten(&one, max)
}

fn shorten(text: &str, max: usize) -> String {
    if text.chars().count() <= max {
        return text.to_owned();
    }
    let kept: String = text.chars().take(max.saturating_sub(1)).collect();
    format!("{kept}…")
}

fn sha(sha: &str) -> String {
    clean(sha).chars().take(8).collect()
}

fn time(millis: i64) -> String {
    DateTime::from_timestamp_millis(millis)
        .map_or_else(|| "?".to_owned(), |t| t.format("%Y-%m-%d %H:%M UTC").to_string())
}

/// `text` cleaned, at most [`BODY`] characters, each line indented.
fn block(text: &str, indent: &str) -> String {
    let text = clean(text);
    let text = text.trim();
    let kept: String = text.chars().take(BODY).collect();
    let more = text.chars().count().saturating_sub(BODY);
    let mut out: String = kept.lines().map(|l| format!("{indent}{l}\n")).collect();
    if more > 0 {
        let _ = writeln!(out, "{indent}… {more} more characters");
    }
    out
}

fn checks(out: &mut String, checks: &[Check], indent: &str) {
    for check in checks {
        let _ = write!(out, "{indent}{} {}", line(&check.name, 60), line(&check.state, 20));
        if !check.summary.is_empty() {
            let _ = write!(out, " · {}", line(&check.summary, 100));
        }
        out.push('\n');
        for job in &check.jobs {
            let _ = write!(out, "{indent}  shard {} {}", job.shard, line(&job.state, 20));
            if let Some(runner) = job.runner.as_deref().filter(|r| !r.is_empty()) {
                let _ = write!(out, " on {}", line(runner, 40));
            }
            if !job.summary.is_empty() {
                let _ = write!(out, " · {}", line(&job.summary, 100));
            }
            out.push('\n');
        }
    }
}

fn entry(out: &mut String, entry: &QueueEntry, indent: &str) {
    let _ = write!(out, "{indent}position {} · {}", entry.position, line(&entry.state, 20));
    if entry.urgent {
        out.push_str(" · urgent");
    }
    let _ = writeln!(out, " · candidate {} on {}", sha(&entry.sha), sha(&entry.base));
    checks(out, &entry.checks, &format!("{indent}  "));
}

fn comment(out: &mut String, comment: &Comment) {
    let mut head = format!("{} {}", time(comment.created_at), line(&comment.author, 40));
    match comment.verdict.as_str() {
        "" => {}
        verdict => {
            let _ = write!(head, " · {} at {}", line(verdict, 20), sha(&comment.sha));
            if !comment.carried_to.is_empty() {
                let _ = write!(head, ", carried to {}", sha(&comment.carried_to));
            }
        }
    }
    if !comment.path.is_empty() {
        let _ = write!(head, " · {}:{}", line(&comment.path, 80), comment.line);
    }
    let _ = writeln!(out, "  {head}");
    out.push_str(&block(&comment.body, "    "));
}

/// The pull request `found` as text: its title and state, what blocks its merge, its queue entry, its checks by
/// shard, its conversation and its commits.
pub fn pull(found: &Found<PullDetails>) -> String {
    let p = &found.value;
    let mut out = String::new();
    let mut state = line(&p.state, 20);
    if p.draft {
        state.push_str(", draft");
    }
    let _ = writeln!(out, "{}/{}#{} [{state}]", clean(&found.account), clean(&found.repo), p.number);
    let _ = writeln!(out, "{}", line(&p.title, 200));
    let _ = writeln!(
        out,
        "by {} · {} into {} · opened {}",
        line(&p.author, 40),
        line(&p.head, 80),
        line(&p.base, 40),
        time(p.created_at)
    );
    if !p.task.is_empty() {
        let _ = writeln!(out, "task {}", line(&p.task, 60));
    }
    if !p.thread.is_empty() {
        let _ = writeln!(out, "thread {}", line(&p.thread, 60));
    }
    if !p.reviewers.trim().is_empty() {
        let _ = writeln!(out, "reviewers {}", line(&p.reviewers, 200));
    }
    if !p.merge_sha.is_empty() {
        let _ = writeln!(out, "merged as {}", sha(&p.merge_sha));
    }
    if !p.body.trim().is_empty() {
        out.push('\n');
        out.push_str(&block(&p.body, "  "));
    }

    out.push_str("\nBlocking the merge\n");
    if p.state != "open" {
        let _ = writeln!(out, "  nothing: it is {}", line(&p.state, 20));
    } else if p.blockers.is_empty() {
        out.push_str("  nothing\n");
    }
    for blocker in &p.blockers {
        let _ = writeln!(out, "  - {}", line(blocker, 200));
    }
    if p.trial_behind > 0 {
        let _ = writeln!(out, "  the trial base is {} behind", p.trial_behind);
    }

    out.push_str("\nQueue\n");
    match &p.queue {
        Some(queued) => entry(&mut out, queued, "  "),
        None if p.armed.is_empty() => out.push_str("  not in the queue, not armed\n"),
        None => {}
    }
    if !p.armed.is_empty() {
        let urgent = if p.urgent { " · urgent" } else { "" };
        let _ = writeln!(out, "  armed to {} by {}{urgent}", line(&p.armed, 20), line(&p.armed_by, 40));
    }

    let _ = write!(out, "\nChecks");
    if !p.ci.is_empty() {
        let _ = write!(out, " ({})", line(&p.ci, 20));
    }
    out.push('\n');
    if p.checks.is_empty() {
        out.push_str("  none\n");
    }
    checks(&mut out, &p.checks, "  ");

    let _ = writeln!(out, "\nConversation ({})", p.comments.len());
    let hidden = p.comments.len().saturating_sub(MOST);
    if hidden > 0 {
        let _ = writeln!(out, "  … {hidden} earlier comments not shown");
    }
    for c in p.comments.iter().skip(hidden) {
        comment(&mut out, c);
    }

    let _ = writeln!(out, "\nCommits ({})", p.commits.len());
    for commit in p.commits.iter().take(MOST) {
        let signature = match commit.signature.state.as_str() {
            "verified" => format!("verified {}", line(commit.signature.signer.as_deref().unwrap_or(""), 40)),
            "" => "?".to_owned(),
            other => line(other, 20),
        };
        let _ = writeln!(
            out,
            "  {} {} · {} · {}",
            sha(&commit.sha),
            line(&commit.subject, 100),
            line(&commit.author, 40),
            signature.trim()
        );
    }
    if p.commits.len() > MOST {
        let _ = writeln!(out, "  … {} more", p.commits.len() - MOST);
    }
    out
}

/// The merge queue `found` as text, front first.
pub fn queue(found: &Found<Vec<QueueEntry>>) -> String {
    let mut out = format!("Merge queue of {}/{}: ", clean(&found.account), clean(&found.repo));
    match found.value.len() {
        0 => out.push_str("empty\n"),
        n => {
            let _ = writeln!(out, "{n} pull request{}", if n == 1 { "" } else { "s" });
            for queued in &found.value {
                let _ = writeln!(out, "\n#{}", queued.number);
                entry(&mut out, queued, "  ");
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::forge::{Commit, Job, Signature};

    fn found<T>(value: T) -> Found<T> {
        Found { account: "quang".into(), repo: "ants".into(), value }
    }

    fn check(name: &str, state: &str) -> Check {
        Check {
            name: name.into(),
            state: state.into(),
            summary: "2 of 3 shards".into(),
            jobs: vec![Job {
                shard: 1,
                state: "running".into(),
                summary: String::new(),
                runner: Some("mini-1".into()),
            }],
        }
    }

    fn open_pull() -> PullDetails {
        PullDetails {
            number: 7,
            title: "ants chat: pull request view (ants-upj)".into(),
            body: "Shows it.\nSecond line.".into(),
            author: "ganondorf-cli".into(),
            reviewers: "rauru".into(),
            head: "ants/ganondorf-cli/01a2".into(),
            base: "main".into(),
            state: "open".into(),
            task: "ants-upj".into(),
            created_at: 1_765_000_000_000,
            ci: "running".into(),
            checks: vec![check("check", "running")],
            blockers: vec!["needs 1 more approval".into(), "check is running".into()],
            queue: Some(QueueEntry {
                position: 2,
                number: 7,
                state: "queued".into(),
                sha: "0123456789abcdef".into(),
                base: "fedcba9876543210".into(),
                ..QueueEntry::default()
            }),
            comments: vec![Comment {
                author: "rauru".into(),
                body: "Looks fine".into(),
                verdict: "approve".into(),
                sha: "0123456789abcdef".into(),
                created_at: 1_765_000_100_000,
                ..Comment::default()
            }],
            commits: vec![Commit {
                sha: "0123456789abcdef".into(),
                subject: "Add the view".into(),
                author: "ganondorf-cli".into(),
                signature: Signature { state: "verified".into(), signer: Some("ganondorf-cli".into()) },
            }],
            ..PullDetails::default()
        }
    }

    #[test]
    fn a_pull_request_shows_its_conversation_checks_queue_entry_and_blockers() {
        let text = pull(&found(open_pull()));
        for expected in [
            "quang/ants#7 [open]",
            "ants chat: pull request view (ants-upj)",
            "task ants-upj",
            "reviewers rauru",
            "Blocking the merge\n  - needs 1 more approval\n  - check is running",
            "position 2 · queued · candidate 01234567 on fedcba98",
            "Checks (running)\n  check running · 2 of 3 shards\n    shard 1 running on mini-1",
            "Conversation (1)",
            "rauru · approve at 01234567\n    Looks fine",
            "01234567 Add the view · ganondorf-cli · verified ganondorf-cli",
        ] {
            assert!(text.contains(expected), "{expected:?} in\n{text}");
        }
    }

    #[test]
    fn a_pull_request_not_open_blocks_nothing_and_one_not_queued_says_so() {
        let merged = PullDetails { state: "merged".into(), blockers: vec![], queue: None, ..open_pull() };
        let text = pull(&found(merged));
        assert!(text.contains("nothing: it is merged") && text.contains("not in the queue, not armed"), "{text}");
        let clear = PullDetails { blockers: vec![], ..open_pull() };
        assert!(pull(&found(clear)).contains("Blocking the merge\n  nothing\n"));
    }

    #[test]
    fn what_a_forge_says_is_cleaned_of_control_characters_and_reordering_ones() {
        let mut p = open_pull();
        p.title = "t\u{1b}[31mred\u{7}\u{202E}gnp".into();
        p.body = "line\u{1b}]0;title\u{7}\nnext".into();
        p.comments[0].body = "\u{9b}31m x".into();
        let text = pull(&found(p));
        assert!(!text.chars().any(|c| c.is_control() && c != '\n'), "{text:?}");
        assert!(!text.contains('\u{202E}'));
        assert!(text.contains("t[31mredgnp"), "the text stays, its escape goes: {text}");
    }

    #[test]
    fn a_long_body_is_cut_and_the_comments_beyond_the_newest_fifty_are_counted() {
        let mut p = open_pull();
        p.body = "x".repeat(BODY + 30);
        p.comments = (0..60).map(|n| Comment { author: format!("a{n}"), ..Comment::default() }).collect();
        let text = pull(&found(p));
        assert!(text.contains("… 30 more characters") && text.contains("… 10 earlier comments not shown"), "{text}");
        assert!(text.contains(" a59") && !text.contains(" a9\n"));
    }

    #[test]
    fn the_queue_lists_each_pull_request_front_first_or_says_it_is_empty() {
        let first =
            QueueEntry { position: 1, number: 4, state: "running".into(), urgent: true, ..QueueEntry::default() };
        let text = queue(&found(vec![first, QueueEntry { position: 2, number: 7, ..QueueEntry::default() }]));
        assert!(text.starts_with("Merge queue of quang/ants: 2 pull requests"), "{text}");
        assert!(text.find("#4").unwrap() < text.find("#7").unwrap());
        assert!(text.contains("position 1 · running · urgent"));
        assert_eq!(queue(&found(vec![])), "Merge queue of quang/ants: empty\n");
    }
}
