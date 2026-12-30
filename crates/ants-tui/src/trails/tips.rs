//! Shared trail grammar for tips.
use ants_proto::TipBoard;
use chrono::{DateTime, Utc};
use std::fmt::Write as _;

/// A public tip list in ranked order, including votes and status.
pub fn render(
    tips: &[ants_proto::RankedTip],
    name: &ants_proto::TrailName,
    key: Option<&str>,
    all: bool,
    now: DateTime<Utc>,
) -> String {
    let mut rows = vec![["TIP", "KEY", "WRITER", "VOTES", "STATUS", "WRITTEN"].map(str::to_owned).to_vec()];
    for tip in tips {
        let mut status = tip.status.clone();
        if tip.older_script {
            status.push_str(", older script");
        }
        let key = tip.tip.tip_key.as_deref().map_or_else(|| "trail-wide".into(), |key| ants_proto::one_line(key, 40));
        rows.push(vec![
            tip.tip.id.to_string(),
            key,
            tip.tip.writer.to_string(),
            format!("+{} ~{} !{}", tip.helpful, tip.stale, tip.wrong),
            status,
            crate::text::ago(tip.tip.written_at, now),
        ]);
    }
    let key_label = key.map(|key| ants_proto::one_line(key, 40));
    let mut out = if tips.is_empty() {
        match key_label {
            Some(key) => format!("no live tips under key {key} on trail {name}"),
            None => format!("no live tips on trail {name}"),
        }
    } else {
        let live = tips.iter().filter(|tip| tip.live).count();
        let retired = tips.len() - live;
        let suffix = if all && retired > 0 { format!(", {retired} retired") } else { String::new() };
        let live = match live {
            0 => "no live tips".into(),
            1 => "1 live tip".into(),
            n => format!("{n} live tips"),
        };
        let key = key_label.map_or_else(String::new, |key| format!(", key {key}"));
        format!("trail {name}{key}: {live}{suffix}")
    };
    out.push('\n');
    if !tips.is_empty() {
        out.push('\n');
        let table = crate::text::columns(&rows);
        let mut lines = table.lines();
        let _ = writeln!(out, "{}", lines.next().unwrap_or_default());
        for (line, tip) in lines.zip(tips) {
            let _ = writeln!(out, "{line}");
            for line in tip.tip.text.lines().filter(|line| !line.trim().is_empty()) {
                let _ = writeln!(out, "  {}", ants_proto::one_line(line, ants_proto::MAX_TIP_TEXT));
            }
        }
    }
    out
}

/// The shared tip table for a board with public or bus-sourced vote evidence.
pub fn board_render(
    board: &TipBoard,
    key: Option<&str>,
    all: bool,
    script: Option<&str>,
    now: DateTime<Utc>,
) -> String {
    let mut ranked = board.ranked(now, script);
    ranked.retain(|r| key.is_none_or(|key| r.tip.tip_key.as_deref() == Some(key)));
    let name = board.trail();
    let key_label = key.map(|key| ants_proto::one_line(key, 40));
    let mut out = if ranked.is_empty() {
        match key_label {
            Some(key) => format!("no tips under key {key} on trail {name}"),
            None => format!("no tips on trail {name}"),
        }
    } else {
        let live = ranked.iter().filter(|tip| tip.status.is_live()).count();
        let retired = ranked.len() - live;
        let suffix = match retired {
            0 => String::new(),
            n if all => format!(", {n} retired"),
            n => format!(", {n} retired, which --all lists"),
        };
        let live = match live {
            0 => "no live tips".into(),
            1 => "1 live tip".into(),
            n => format!("{n} live tips"),
        };
        let key = key_label.map_or_else(String::new, |key| format!(", key {key}"));
        format!("trail {name}{key}: {live}{suffix}")
    };
    out.push('\n');
    if !all {
        ranked.retain(|r| r.status.is_live());
    }
    if ranked.is_empty() {
        return out;
    }
    out.push('\n');
    let mut rows = vec![["TIP", "KEY", "WRITER", "VOTES", "STATUS", "WRITTEN"].map(str::to_owned).to_vec()];
    for tip in &ranked {
        let mut status = tip.status.to_string();
        if tip.older_script {
            status.push_str(", older script");
        }
        let key = tip.tip.tip_key.as_deref().map_or_else(|| "trail-wide".into(), |key| ants_proto::one_line(key, 40));
        rows.push(vec![
            tip.tip.id.to_string(),
            key,
            tip.tip.writer.to_string(),
            format!("+{} ~{} !{}", tip.tally.helpful, tip.tally.stale, tip.tally.wrong),
            status,
            crate::text::ago(tip.tip.written_at, now),
        ]);
    }
    let table = crate::text::columns(&rows);
    let mut lines = table.lines();
    let _ = writeln!(out, "{}", lines.next().unwrap_or_default());
    for (line, tip) in lines.zip(&ranked) {
        let _ = writeln!(out, "{line}");
        for line in tip.tip.text.lines().filter(|line| !line.trim().is_empty()) {
            let _ = writeln!(out, "  {}", ants_proto::one_line(line, ants_proto::MAX_TIP_TEXT));
        }
    }
    out
}
