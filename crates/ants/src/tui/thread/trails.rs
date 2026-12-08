//! The trail runs reporting on a thread, as its side panel lists them: each run's latest moves, its wait on its
//! navigator, and its phases, with the steps of those it is at, who answers each and what that ant does now, and the
//! runs started for a step under it.

use ants_client::trails::{MAX_NESTED, Phase, Reached, Run, Step, waits};
use ants_proto::{NavigationWait, RunEnd, StepStage, ThreadId};
use chrono::{DateTime, Utc};
use ratatui::style::{Color, Style};
use ratatui::text::{Line, Span};
use unicode_width::UnicodeWidthStr as _;

use super::conversation::busy;
use crate::text::{one_line, short, since};
use crate::tui::model::Data;
use crate::tui::style;

/// How many of the steps ended in a phase show, the latest.
const ENDED_STEPS: usize = 4;
/// How many ended runs show, the latest.
const ENDED_RUNS: usize = 3;
/// How many of the moves of a run going on show, the latest: where each led, who made it and why.
const MOVES: usize = 3;

/// A line of the panel, and the thread a click on it opens.
pub(super) type Row = (Line<'static>, Option<ThreadId>);

/// The runs reporting on `thread` in lines of `width` columns: those going on, then the latest that ended.
pub(super) fn rows(data: &Data, thread: &ThreadId, now: DateTime<Utc>, width: usize) -> Vec<Row> {
    let mut section = Section { data, now, width, seen: Vec::new(), rows: Vec::new() };
    section.thread(thread, 0, 0);
    section.rows
}

/// The runs going on that report on `thread`, each with its phase and how many of its steps run: `review: check, 2
/// running`.
pub(super) fn brief(data: &Data, thread: &ThreadId) -> Vec<String> {
    let steps = data.trails.steps(thread);
    let going = data.trails.runs(thread).iter().filter(|run| run.ended.is_none());
    going
        .map(|run| {
            let phase = run.phase.as_ref().map_or_default(|phase| format!(": {}", one_line(phase, 40)));
            let running =
                steps.iter().filter(|s| s.run == run.run && s.conductor == run.conductor && s.waits()).count();
            let navigator = run.waits.as_ref().map_or_default(|wait| {
                format!(", waits on navigator {} ({})", wait.navigation.navigator, waits::marker(wait))
            });
            format!("◆ {}{phase}, {running} running{navigator}", run.trail)
        })
        .collect()
}

struct Section<'a> {
    data: &'a Data,
    now: DateTime<Utc>,
    width: usize,
    /// The threads listed, each once.
    seen: Vec<ThreadId>,
    rows: Vec<Row>,
}

impl Section<'_> {
    /// The runs reporting on `thread`, `depth` runs deep and `indent` columns in.
    fn thread(&mut self, thread: &ThreadId, indent: usize, depth: usize) {
        if depth >= MAX_NESTED || self.seen.contains(thread) {
            return;
        }
        self.seen.push(thread.clone());
        let trails = &self.data.trails;
        let (going, ended): (Vec<&Run>, Vec<&Run>) = trails.runs(thread).iter().partition(|run| run.ended.is_none());
        for run in going {
            let name = vec![
                Span::styled("◆ ", Style::new().fg(Color::Cyan)),
                Span::styled(run.trail.clone(), Style::new().bold()),
                Span::styled(format!(" · {}", run.conductor), Style::new().fg(Color::Magenta)),
            ];
            self.row(indent, name, &self.age(run.started_at), None);
            for line in &run.moves[run.moves.len().saturating_sub(MOVES)..] {
                self.row(indent + 2, vec![Span::styled(one_line(line, 200), style::dim())], "", None);
            }
            if let Some(wait) = &run.waits {
                self.navigation(wait, indent + 2);
            }
            for phase in run.outline(trails.steps(thread)) {
                self.phase(&phase, indent + 2, depth);
            }
        }
        if depth > 0 {
            return;
        }
        for run in &ended[ended.len().saturating_sub(ENDED_RUNS)..] {
            let (mark, how, tone) = match run.ended {
                Some(RunEnd::Failed) => ("✕", "failed", Style::new().fg(style::ERROR)),
                Some(RunEnd::Stopped) => ("■", "stopped", Style::new().fg(style::WARNING)),
                _ => ("✓", "done", Style::new().fg(style::CONNECTED)),
            };
            let name = vec![
                Span::styled(format!("{mark} "), tone),
                Span::styled(format!("{} · {}", run.trail, run.conductor), style::dim()),
            ];
            self.row(indent, name, how, None);
        }
    }

    fn phase(&mut self, phase: &Phase, indent: usize, depth: usize) {
        let Phase { name, reached, steps, queued } = phase;
        let failed = steps.iter().filter(|step| step.stage == StepStage::Failed).count();
        let inner = match name {
            None => indent,
            Some(name) => {
                let (mark, tone) = match reached {
                    Reached::Passed if failed > 0 => ("✕", Style::new().fg(style::ERROR)),
                    Reached::Passed => ("✓", Style::new().fg(style::CONNECTED)),
                    Reached::Current => ("▸", Style::new().fg(Color::Cyan)),
                    Reached::ToCome => ("○", style::dim()),
                };
                let text = if *reached == Reached::Current { Style::new() } else { style::dim() };
                let counted = match (steps.len(), reached) {
                    (0, _) | (_, Reached::Current) => String::new(),
                    (n, _) if failed > 0 => format!("{failed} of {n} failed"),
                    (1, _) => "1 step".to_owned(),
                    (n, _) => format!("{n} steps"),
                };
                let name = vec![Span::styled(format!("{mark} "), tone), Span::styled(one_line(name, 60), text)];
                self.row(indent, name, &counted, None);
                indent + 2
            }
        };
        if name.is_some() && *reached != Reached::Current {
            return;
        }
        let ended = steps.iter().filter(|step| !step.waits()).count();
        let mut folded = ended.saturating_sub(ENDED_STEPS);
        if folded > 0 {
            self.row(inner, vec![Span::styled(format!("· {folded} more ended"), style::dim())], "", None);
        }
        for step in steps {
            if !step.waits() && folded > 0 {
                folded -= 1;
                continue;
            }
            self.step(step, inner, depth);
        }
        if *queued > 0 {
            self.row(inner, vec![Span::styled(format!("· {queued} queued"), style::dim())], "", None);
        }
    }

    /// The run's wait on its navigator: who and why, since when, and how the navigator stands unless woken.
    fn navigation(&mut self, wait: &NavigationWait, indent: usize) {
        let row = vec![
            Span::styled("⇢ ", Style::new().fg(style::PENDING)),
            Span::styled(wait.navigation.navigator.to_string(), Style::new().fg(Color::Magenta)),
            Span::raw(format!(" {}", waits::why(wait))),
        ];
        self.row(indent, row, &self.age(wait.navigation.since), None);
        if !wait.navigation.woken || wait.navigation.detour.is_some() {
            self.row(indent + 2, vec![Span::styled(waits::woken(wait), style::dim())], "", None);
        }
    }

    fn step(&mut self, step: &Step, indent: usize, depth: usize) {
        let human = self.data.is_human(&step.to);
        let (mark, tone) = match step.stage {
            StepStage::Started if !human => ("◐", busy()),
            StepStage::Started | StepStage::Asked => ("?", Style::new().fg(style::PENDING)),
            StepStage::Answered => ("✓", Style::new().fg(style::CONNECTED)),
            StepStage::Failed => ("✕", Style::new().fg(style::ERROR)),
            StepStage::Dropped => ("–", style::dim()),
        };
        let age = if step.waits() { self.age(step.at) } else { String::new() };
        let room = self.width.saturating_sub(indent + 2 + if age.is_empty() { 0 } else { age.len() + 1 });
        // The label gives way to the ant's name, up to half the line.
        let ant = style::fit(step.to.as_str(), room / 2);
        let label = step.label.as_ref().map_or_else(|| format!("step {}", step.call), |label| one_line(label, 60));
        let label = style::fit(&label, room.saturating_sub(ant.width() + 1));
        let row = vec![
            Span::styled(format!("{mark} "), tone),
            Span::raw(format!("{label} ")),
            Span::styled(ant, Style::new().fg(Color::Magenta)),
        ];
        self.row(indent, row, &age, Some(&step.thread));
        if !step.waits() {
            return;
        }
        let doing = match step.stage {
            StepStage::Asked => Some("waiting on a human".to_owned()),
            _ => self.data.live.progress.get(&step.thread).and_then(|p| p.status.of(&step.to)),
        };
        if let Some(doing) = doing {
            self.row(indent + 2, vec![Span::styled(one_line(&doing, 200), style::dim())], "", Some(&step.thread));
        }
        self.thread(&step.thread, indent + 2, depth + 1);
    }

    fn age(&self, at: DateTime<Utc>) -> String {
        short(since(at, self.now))
    }

    /// A row of `spans` `indent` columns in, cut to leave room for `end` at the right edge, opening `opens`.
    fn row(&mut self, indent: usize, mut spans: Vec<Span<'static>>, end: &str, opens: Option<&ThreadId>) {
        spans.insert(0, Span::raw(" ".repeat(indent)));
        let end_room = if end.is_empty() { 0 } else { end.width() + 1 };
        let mut line = style::clip(Line::from(spans), self.width.saturating_sub(end_room));
        if !end.is_empty() {
            let pad = self.width.saturating_sub(line.width() + end.width());
            line.spans.push(Span::styled(format!("{}{end}", " ".repeat(pad)), style::dim()));
        }
        self.rows.push((style::clip(line, self.width), opens.cloned()));
    }
}
