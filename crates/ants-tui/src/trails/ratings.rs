//! Shared text for ratings read from the public trails routes.

use ants_proto::{RatingSummary, TrailRating};
use chrono::{DateTime, Utc};
use std::fmt::Write as _;

pub fn section(summary: &RatingSummary, now: DateTime<Utc>) -> String {
    let mut out = format!("\nratings: {}\n", summary.counts);
    for rating in &summary.latest {
        let _ = writeln!(
            out,
            "  {} run {} by {} {} ago  task: {}  why: {}",
            rating.outcome,
            rating.run,
            rating.conductor,
            crate::text::short(crate::text::since(rating.at, now)),
            ants_proto::one_line(&rating.task, 80),
            ants_proto::one_line(&rating.why, 120)
        );
    }
    out
}

pub fn of_run_section(ratings: &[TrailRating], now: DateTime<Utc>) -> String {
    let mut out = String::from("\nratings:\n");
    for rating in ratings {
        let _ = writeln!(
            out,
            "  {} {} {} ago  task: {}  why: {}",
            rating.trail,
            rating.outcome,
            crate::text::short(crate::text::since(rating.at, now)),
            ants_proto::one_line(&rating.task, ants_proto::MAX_RATING_TASK),
            ants_proto::one_line(&rating.why, ants_proto::MAX_RATING_WHY)
        );
    }
    out
}
