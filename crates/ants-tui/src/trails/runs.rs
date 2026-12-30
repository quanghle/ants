//! Shared trail run grammar.
use std::str::FromStr;

/// The public run listing in columns, shared with chat.
pub fn table(runs: &[ants_proto::TrailRun], now: chrono::DateTime<chrono::Utc>) -> String {
    table_with(runs, now, None)
}

/// A table with an optional rating column supplied by either host.
pub fn table_with(
    runs: &[ants_proto::TrailRun],
    now: chrono::DateTime<chrono::Utc>,
    rating: Option<&dyn Fn(&ants_proto::TrailRun) -> String>,
) -> String {
    let mut rows = vec![
        ["RUN", "TRAIL", "CONDUCTOR", "OWNER", "STATE", "PHASE", "STEPS", "TURNS", "STARTED", "ENDED"]
            .map(str::to_owned)
            .to_vec(),
    ];
    if rating.is_some() {
        rows[0].push("RATED".into());
    }
    for run in runs {
        let trail = if run.route.len() > 1 {
            run.legs_text()
        } else if run.route.is_empty() && run.goal.is_some() {
            "goal".into()
        } else {
            run.first_trail().map_or_else(|| "inline".to_owned(), ToString::to_string)
        };
        let state = run
            .navigation
            .as_ref()
            .filter(|_| !run.finished())
            .map_or_else(|| run.state.name().to_owned(), |nav| format!("{} ({})", run.state.name(), nav.kind.as_str()));
        let mut row = vec![
            run.run.to_string(),
            trail,
            run.conductor.to_string(),
            run.owner.as_ref().map_or_else(|| "-".into(), ToString::to_string),
            state,
            run.phase.as_deref().map_or_else(|| "-".into(), |p| ants_proto::one_line(p, 30)),
            format!("{}/{}", run.steps, run.limits.steps),
            format!("{}/{}", run.turns, run.limits.turns),
            crate::text::ago(run.started_at, now),
            run.ended_at.map_or_else(|| "-".into(), |at| crate::text::ago(at, now)),
        ];
        if let Some(rating) = rating {
            row.push(rating(run));
        }
        rows.push(row);
    }
    crate::text::columns(&rows)
}

/// The public trail run detail without a bus-only journal or rating read.
pub fn render(run: &ants_proto::TrailRun) -> String {
    let mut lines = vec![format!(
        "run {} of {}",
        run.run,
        run.first_trail().map_or_else(|| "an inline script".to_owned(), |trail| format!("trail {trail}"))
    )];
    lines.push(format!("conductor {}, on thread {}", run.conductor, run.thread));
    if let Some(owner) = &run.owner {
        lines.push(format!("owner {owner}"));
    }
    if let Some(goal) = &run.goal {
        lines.push(format!("goal: {goal}"));
    }
    lines.push(format!("state: {}", run.state.name()));
    if let Some(phase) = &run.phase {
        lines.push(format!("phase: {phase}"));
    }
    lines.push(format!(
        "steps: {}/{}; turns: {}/{}; {} steps at once",
        run.steps, run.limits.steps, run.turns, run.limits.turns, run.limits.concurrency
    ));
    lines.push(format!("started {}; updated {}", run.started_at.to_rfc3339(), run.updated_at.to_rfc3339()));
    if let Some(at) = run.ended_at {
        lines.push(format!("ended {}", at.to_rfc3339()));
    }
    if !run.route.is_empty() {
        lines.push(format!("route: {}", run.legs_text()));
    }
    if let Some(parent) = &run.parent {
        lines.push(format!("child run answering call {} of run {}", parent.call, parent.run));
    }
    lines.join("\n")
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pick(String);

impl Pick {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn starts(&self, run: &ants_proto::RunId) -> bool {
        run.as_str().starts_with(&self.0)
    }
}

impl FromStr for Pick {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.to_ascii_lowercase();
        if s.is_empty() || s.len() > 36 || !s.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
            return Err("a run's id, or a unique start of one, is hex digits and '-'".to_owned());
        }
        Ok(Self(s))
    }
}

impl std::fmt::Display for Pick {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_detail_prints_the_owner_once_and_does_not_invent_one() {
        let mut run = serde_json::from_value::<ants_proto::TrailRun>(serde_json::json!({
            "run": ants_proto::Uuid::new_v4(), "conductor": "dev", "route": [], "thread": ants_proto::ThreadId::generate(),
            "origin": {"by": {"kind": "human", "user": "alice"}}, "limits": ants_proto::TrailLimits::default(),
            "state": "running", "steps": 0, "turns": 0, "started_at": chrono::Utc::now(), "updated_at": chrono::Utc::now()
        })).unwrap();
        run.owner = Some("alice".parse().unwrap());
        let text = render(&run);
        assert_eq!(text.matches("owner").count(), 1, "{text}");
        assert_eq!(text.matches("alice").count(), 1, "{text}");
        run.owner = None;
        let text = render(&run);
        assert!(!text.contains("owner"), "{text}");
    }
}
