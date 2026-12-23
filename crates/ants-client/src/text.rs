//! The words an entry is noted with: a verdict, an escalation, how long a tool call took, the questions a message asks,
//! and an excerpt of what someone else wrote; tables and relative times shared by human-facing clients.

use std::time::Duration;

use ants_proto::{AdminOp, AdminOrderItem, Escalation, Questions, UserId, Verdict};
use chrono::{DateTime, Utc};

/// `rows` as columns two spaces apart, each as wide as its widest cell, without trailing blanks.
pub fn columns(rows: &[impl AsRef<[String]>]) -> String {
    column_lines(rows).join("\n")
}

/// The lines of [`columns`], one per row, for a table with other lines between its rows.
pub fn column_lines(rows: &[impl AsRef<[String]>]) -> Vec<String> {
    let mut widths: Vec<usize> = Vec::new();
    for row in rows {
        let row = row.as_ref();
        widths.resize(widths.len().max(row.len()), 0);
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.chars().count());
        }
    }
    let line = |row: &[String]| {
        let cells: Vec<String> = row.iter().zip(&widths).map(|(cell, &width)| format!("{cell:width$}")).collect();
        cells.join("  ").trim_end().to_owned()
    };
    rows.iter().map(|row| line(row.as_ref())).collect()
}

/// Time from `then` to `now`, zero when a clock is ahead.
pub fn since(then: DateTime<Utc>, now: DateTime<Utc>) -> Duration {
    (now - then).to_std().unwrap_or_default()
}

/// `duration` in its largest whole unit: `7s`, `3m`, `2h`, `5d`.
pub fn short(duration: Duration) -> String {
    let secs = duration.as_secs();
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m", secs / 60),
        3600..86_400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86_400),
    }
}

/// `then` from `now`, such as `5s ago`.
pub fn ago(then: DateTime<Utc>, now: DateTime<Utc>) -> String {
    format!("{} ago", short(since(then, now)))
}

/// The history as a table, with relative sent times as of `now` and one safe line per order.
pub fn admin_order_table(orders: &[AdminOrderItem], now: DateTime<Utc>) -> String {
    let mut rows = vec![["SENT", "ADMIN", "MACHINE", "ORDER", "STATE"].map(str::to_owned)];
    rows.extend(orders.iter().map(|order| {
        let state = match &order.reason {
            Some(reason) => format!("{}: {}", order.state.as_str(), ants_proto::one_line(reason, usize::MAX)),
            None => order.state.as_str().to_owned(),
        };
        let sent = order.sent_at.map_or_else(|| "-".to_owned(), |at| ago(at, now));
        [sent, admin_order_by(order), order.machine.to_string(), admin_order_what(order), state]
    }));
    columns(&rows)
}

/// Who sent an order: the admin, or `<human> via <assistant>`.
pub fn admin_order_by(order: &AdminOrderItem) -> String {
    match (&order.admin, &order.on_behalf_of) {
        (Some(admin), Some(human)) => format!("{human} via {admin}"),
        (Some(admin), None) => admin.to_string(),
        (None, _) => "-".to_owned(),
    }
}

/// What an order does as its machine sees it, on one safe line; a move is one order to two machines.
pub fn admin_order_what(order: &AdminOrderItem) -> String {
    let text = match &order.op {
        Some(AdminOp::Move { to, check: false, .. }) if *to == order.machine => "move here".to_owned(),
        Some(AdminOp::Move { to, check: true, .. }) if *to == order.machine => "check a move here".to_owned(),
        Some(op) => op.describe(),
        None => "-".to_owned(),
    };
    ants_proto::one_line(&text, usize::MAX)
}

/// How a verdict is printed.
pub fn spelling(verdict: Verdict) -> &'static str {
    match verdict {
        Verdict::AllowOnce => "allow-once",
        Verdict::AllowAlways => "allow-always",
        Verdict::Reject => "reject",
    }
}

/// How long a tool call took: `840ms`, `2.1s`, `3m`.
pub fn took(ms: u64) -> String {
    match ms {
        0..1000 => format!("{ms}ms"),
        1000..60_000 => format!("{:.1}s", Duration::from_millis(ms).as_secs_f64()),
        _ => ants_proto::duration::format(Duration::from_millis(ms)),
    }
}

/// An escalation in one line: `escalation level 1, turn_budget: dev-a stuck on t1, leader lead, visited dev-a > lead`.
pub fn escalation_note(x: &Escalation) -> String {
    let reason = match x.request_id {
        Some(id) => format!("{} {}/{id}", x.reason.as_str(), x.stuck),
        None => x.reason.as_str().to_owned(),
    };
    let visited = x.visited.iter().map(UserId::as_str).collect::<Vec<_>>().join(" > ");
    let (level, stuck, thread, leader) = (x.level, &x.stuck, &x.thread_id, &x.leader);
    let away = x.away.as_ref().map_or_default(|a| format!(", relayed while {} is away: answer {}", a.human, a.ant));
    format!("escalation level {level}, {reason}: {stuck} stuck on {thread}, leader {leader}, visited {visited}{away}")
}

/// The first line of `text`, words someone else wrote, cut to `max` characters, `…` marking what is left out: tabs
/// as spaces, control characters and those reordering text left out ([`ants_proto::lines`]).
pub fn excerpt(text: &str, max: usize) -> String {
    let text = ants_proto::lines(text);
    let line = text.lines().next().unwrap_or("");
    let mut out: String = line.chars().take(max).collect();
    if out.len() < text.len() {
        out.push('…');
    }
    out
}

/// What `questions` ask in a line: the first question's text, and how many more follow.
pub fn asking(questions: &Questions) -> String {
    let first = questions.questions.first().map_or("", |q| q.text.as_str());
    match questions.questions.len() {
        0 | 1 => first.to_owned(),
        n => format!("{first} (+{} more)", n - 1),
    }
}

#[cfg(test)]
mod tests {
    use ants_proto::{AdminOrder, AdminOutcome, OrderState};
    use chrono::{TimeDelta, Utc};

    use super::*;

    #[test]
    fn admin_order_table_keeps_moves_and_assistants_distinct_in_shared_columns() {
        let now = Utc::now();
        let mut order = AdminOrder::new(
            crate::p("helper"),
            "source".parse().unwrap(),
            crate::p("worker"),
            AdminOp::Move {
                to: "target".parse().unwrap(),
                settings: Default::default(),
                check: true,
                ignore_missing: false,
            },
            "",
        )
        .on_behalf(Some(crate::p("alice")));
        order.sent_at = now - TimeDelta::seconds(125);
        let source = AdminOrderItem::pending(order.clone(), order.machine.clone(), order.ant.clone());
        let target = AdminOrderItem::pending(order.clone(), "target".parse().unwrap(), order.ant.clone());
        let outcome = AdminOutcome::of(&order, OrderState::Refused, Some("no\nroute\u{1b}".into()), None);
        let table = admin_order_table(&[source, target, outcome.into()], now);
        assert_eq!(
            table.lines().map(|line| line.split_whitespace().collect::<Vec<_>>().join(" ")).collect::<Vec<_>>(),
            [
                "SENT ADMIN MACHINE ORDER STATE",
                "2m ago alice via helper source check a move to target pending",
                "2m ago alice via helper target check a move here pending",
                "2m ago alice via helper source check a move to target refused: no route",
            ]
        );
        assert_eq!(ago(now + TimeDelta::seconds(1), now), "0s ago");
        assert_eq!(
            column_lines(&[vec!["one".to_owned()], vec!["two".to_owned(), "wide".to_owned()]]),
            ["one", "two  wide"]
        );
    }
}
