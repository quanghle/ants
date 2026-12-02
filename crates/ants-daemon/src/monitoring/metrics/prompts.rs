//! Per-ant prompt attempt outcomes and latency histograms, independent of published progress and stored timelines.

use std::sync::Arc;
use std::time::Duration;

use ants_proto::UserId;

use super::{Ant, Exposition, Kind};
use crate::sync::MutexExt as _;

/// Why an attempt ended. A completed harness turn can succeed without sending a reply.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Outcome {
    Succeeded,
    Failed,
    Cancelled,
    Capped,
    Interrupted,
}

const OUTCOMES: [&str; 5] = ["succeeded", "failed", "cancelled", "capped", "interrupted"];

/// Common boundaries for both histograms, in seconds; the final bucket includes all longer attempts.
const BUCKETS: [(f64, &str); 14] = [
    (0.05, "0.05"),
    (0.1, "0.1"),
    (0.25, "0.25"),
    (0.5, "0.5"),
    (1.0, "1"),
    (2.5, "2.5"),
    (5.0, "5"),
    (10.0, "10"),
    (30.0, "30"),
    (60.0, "60"),
    (120.0, "120"),
    (300.0, "300"),
    (600.0, "600"),
    (1800.0, "1800"),
];

#[derive(Clone, Default)]
pub(super) struct Prompts {
    outcomes: [u64; OUTCOMES.len()],
    duration: Histogram,
    first_output: Histogram,
}

impl Prompts {
    pub(super) fn record(&mut self, outcome: Outcome, duration: Duration, first_output: Option<Duration>) {
        self.outcomes[outcome as usize] += 1;
        self.duration.record(duration);
        if let Some(duration) = first_output {
            self.first_output.record(duration);
        }
    }
}

#[derive(Clone, Default)]
struct Histogram {
    buckets: [u64; BUCKETS.len() + 1],
    sum: f64,
}

impl Histogram {
    fn record(&mut self, duration: Duration) {
        let seconds = duration.as_secs_f64();
        self.buckets[BUCKETS.partition_point(|(upper, _)| *upper < seconds)] += 1;
        self.sum += seconds;
    }

    fn render(&self, out: &mut Exposition, name: &str, ant: &str) {
        let bucket = format!("{name}_bucket");
        let mut count = 0;
        for (upper, n) in BUCKETS.into_iter().map(|(_, label)| label).chain(["+Inf"]).zip(self.buckets) {
            count += n;
            out.sample(&bucket, &[("ant", ant), ("le", upper)], count as f64);
        }
        out.sample(&format!("{name}_sum"), &[("ant", ant)], self.sum);
        out.sample(&format!("{name}_count"), &[("ant", ant)], count as f64);
    }
}

pub(super) fn render(out: &mut Exposition, serving: &[(UserId, Arc<Ant>)]) {
    let samples: Vec<_> =
        serving.iter().map(|(ant, counters)| (ant.as_str(), counters.ended.locked().clone())).collect();
    let name = "ants_prompt_outcomes_total";
    out.family(name, Kind::Counter, "Prompt attempts by how the harness run ended.");
    for (ant, prompts) in &samples {
        for (outcome, n) in OUTCOMES.into_iter().zip(prompts.outcomes) {
            out.sample(name, &[("ant", ant), ("outcome", outcome)], n as f64);
        }
    }
    let duration = "ants_prompt_duration_seconds";
    out.family(duration, Kind::Histogram, "Wall time of an ended prompt attempt, from getting a harness slot.");
    for (ant, prompts) in &samples {
        prompts.duration.render(out, duration, ant);
    }
    let first = "ants_prompt_first_output_seconds";
    out.family(
        first,
        Kind::Histogram,
        "Wall time to the first nonempty agent reply text, from getting a harness slot.",
    );
    for (ant, prompts) in &samples {
        prompts.first_output.render(out, first, ant);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latencies_are_cumulative_and_attempts_without_output_have_no_first_output_sample() {
        let ant = Arc::new(Ant::default());
        ant.prompt_ended(Outcome::Succeeded, Duration::from_secs(2), Some(Duration::from_millis(250)));
        ant.prompt_ended(Outcome::Failed, Duration::from_secs(1), None);
        ant.prompt_ended(Outcome::Capped, Duration::from_secs(3600), None);
        let mut out = Exposition::default();
        render(&mut out, &[("speedy".parse().unwrap(), ant)]);
        let text = out.into_string();
        for line in [
            "# TYPE ants_prompt_duration_seconds histogram",
            "ants_prompt_duration_seconds_bucket{ant=\"speedy\",le=\"0.5\"} 0",
            "ants_prompt_duration_seconds_bucket{ant=\"speedy\",le=\"1\"} 1",
            "ants_prompt_duration_seconds_bucket{ant=\"speedy\",le=\"2.5\"} 2",
            "ants_prompt_duration_seconds_bucket{ant=\"speedy\",le=\"+Inf\"} 3",
            "ants_prompt_duration_seconds_sum{ant=\"speedy\"} 3603",
            "ants_prompt_duration_seconds_count{ant=\"speedy\"} 3",
            "ants_prompt_first_output_seconds_bucket{ant=\"speedy\",le=\"0.1\"} 0",
            "ants_prompt_first_output_seconds_bucket{ant=\"speedy\",le=\"0.25\"} 1",
            "ants_prompt_first_output_seconds_count{ant=\"speedy\"} 1",
            "ants_prompt_outcomes_total{ant=\"speedy\",outcome=\"succeeded\"} 1",
            "ants_prompt_outcomes_total{ant=\"speedy\",outcome=\"failed\"} 1",
        ] {
            assert!(text.lines().any(|sample| sample == line), "missing {line}\n{text}");
        }
    }
}
