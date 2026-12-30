//! Shared trail grammar for saved.
use ants_proto::SavedTrail;
use chrono::{DateTime, Utc};
use std::fmt::Write as _;

/// The trail's meta and script as a human reads it.
pub fn render(trail: &SavedTrail, now: DateTime<Utc>) -> String {
    let mut out = format!("trail {}\n", trail.name);
    let at = trail.saved_at.with_timezone(&chrono::Local).format("%Y-%m-%d %H:%M");
    let _ = write!(
        out,
        "saved for the colony by {} {} ago ({at})",
        trail.saved_by,
        crate::text::short(crate::text::since(trail.saved_at, now))
    );
    if let Some(run) = &trail.saved_from {
        let _ = write!(out, ", from run {run}");
    }
    out.push('\n');
    if !trail.description.is_empty() {
        let _ = writeln!(out, "description: {}", ants_proto::one_line(&trail.description, usize::MAX));
    }
    if !trail.phases.is_empty() {
        let _ = writeln!(out, "phases: {}", ants_proto::one_line(&trail.phases.join(", "), usize::MAX));
    }
    places(&mut out, &trail.places);
    out.push('\n');
    out.push_str(&trail.script);
    if !trail.script.ends_with('\n') {
        out.push('\n');
    }
    out
}

/// The trail's places in order, including the outcomes of an unnamed start.
pub fn places(out: &mut String, places: &[ants_proto::TrailPlace]) {
    if let Some(first) = places.first() {
        if first.at.is_none() {
            if !first.spec.outcomes.is_empty() {
                out.push_str("outcomes:\n");
            }
            for (outcome, meaning) in &first.spec.outcomes {
                let _ = writeln!(out, "  {outcome}: {}", ants_proto::one_line(meaning, usize::MAX));
            }
        } else {
            out.push_str("places:\n");
            for (i, place) in places.iter().enumerate() {
                let marks = [(i == 0, "start"), (place.freehand(), "freehand")]
                    .into_iter()
                    .filter_map(|(yes, mark)| yes.then_some(mark))
                    .collect::<Vec<_>>();
                let marks = if marks.is_empty() { String::new() } else { format!(" ({})", marks.join(", ")) };
                let _ = writeln!(
                    out,
                    "  {}{marks}: {}",
                    place.at.as_deref().unwrap_or_default(),
                    ants_proto::one_line(&place.spec.description, usize::MAX)
                );
                if let Some(takes) = &place.spec.takes {
                    let _ = writeln!(out, "    takes: {}", ants_proto::one_line(takes, usize::MAX));
                }
                if !place.spec.outcomes.is_empty() {
                    out.push_str("    outcomes:\n");
                }
                for (outcome, meaning) in &place.spec.outcomes {
                    let _ = writeln!(out, "      {outcome}: {}", ants_proto::one_line(meaning, usize::MAX));
                }
                if let Some(freehand) = &place.spec.freehand {
                    out.push_str("    instructions:\n");
                    for line in freehand.lines() {
                        let _ = writeln!(
                            out,
                            "      {}",
                            line.chars().filter(|&c| c == '\t' || !c.is_control()).collect::<String>()
                        );
                    }
                }
            }
        }
    }
}
