//! The owner-account CI recurrence snapshot and its evidence checks.

use std::collections::BTreeSet;

use chrono::{DateTime, TimeDelta, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use super::{ForgeError, ForgeMeta, ForgeRun, ForgeRunUrl, is_name, is_run_id, is_source, origin_ok};

pub const CI_RECURRENCE_SCHEMA_VERSION: u32 = 1;
pub const CI_RECURRENCE_MAX_BYTES: usize = 128 * 1024;
pub const CI_RECURRENCE_MAX_GROUPS: usize = 128;
pub const CI_RECURRENCE_MAX_REPRESENTATIVES: usize = 4;

/// The collector generation is a positive counter, durable per source and advanced at reset or cutover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiCapability {
    pub schema_version: u32,
    pub generation: u64,
}

impl ForgeCiCapability {
    fn supported(self) -> bool {
        self.schema_version == CI_RECURRENCE_SCHEMA_VERSION && self.generation > 0
    }
}

// Capture the optional field before decoding numbers so a bad capability cannot disable existing waits.
pub(super) fn capability<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ForgeCiCapability>, D::Error> {
    let raw = Box::<RawValue>::deserialize(d)?;
    let json = raw.get();
    Ok(json
        .trim_start()
        .starts_with('{')
        .then(|| serde_json::from_str::<ForgeCiCapability>(json).ok())
        .flatten()
        .filter(|cap| cap.supported()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiRecurrence {
    pub schema_version: u32,
    pub generation: u64,
    pub source: String,
    pub base_url: String,
    pub repo: String,
    #[serde(deserialize_with = "capture_time")]
    pub at: DateTime<Utc>,
    #[serde(deserialize_with = "capture_time")]
    pub window_start: DateTime<Utc>,
    #[serde(deserialize_with = "capture_time")]
    pub window_end: DateTime<Utc>,
    pub completeness: ForgeCiCompleteness,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub groups_truncated: bool,
    pub groups: Vec<ForgeCiGroup>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeCiCompleteness {
    Complete,
    Incomplete,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiGroupId {
    pub check: String,
    pub test_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    pub shard: u32,
    pub signal: ForgeCiSignal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ForgeCiBudget>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeCiSignal {
    TestFailure,
    BudgetOverrun,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiBudget {
    pub limit_us: u64,
    pub comparison: ForgeCiComparison,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeCiComparison {
    Lt,
    Le,
}

impl ForgeCiBudget {
    fn passes(self, elapsed_us: u64) -> bool {
        match self.comparison {
            ForgeCiComparison::Lt => elapsed_us < self.limit_us,
            ForgeCiComparison::Le => elapsed_us <= self.limit_us,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiGroup {
    #[serde(flatten)]
    pub id: ForgeCiGroupId,
    pub executed_samples: u32,
    pub failed_samples: u32,
    pub exclusions: ForgeCiExclusions,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<ForgeCiPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure: Option<ForgeCiPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_pass: Option<ForgeCiPosition>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_pass: Option<ForgeCiPosition>,
    pub representatives: Vec<ForgeCiRepresentative>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub independent_failure_witnesses: Option<[u8; 2]>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiExclusions {
    pub infrastructure: u32,
    pub manual_retry: u32,
    pub automatic_retry: u32,
    pub reused: u32,
    pub unmeasured: u32,
    pub unknown: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiPosition {
    /// The forge-assigned order within this generation. End times remain observational.
    pub execution_order: u64,
    #[serde(deserialize_with = "capture_time")]
    pub ended_at: DateTime<Utc>,
}

/// One canonical initial execution. Excluded rows are represented solely in the exclusion counts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiRepresentative {
    pub run_id: String,
    pub attempt: u32,
    pub origin: ForgeCiOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull: Option<u64>,
    pub lineage: ForgeCiLineage,
    pub runner: String,
    pub head: String,
    pub tested_sha: String,
    #[serde(flatten)]
    pub position: ForgeCiPosition,
    pub outcome: ForgeCiOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub measurement: Option<ForgeCiMeasurement>,
    /// A canonical run URL attested by the forge. Readers can recheck it against the live run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeCiOrigin {
    Trial,
    MergeQueue,
    Main,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeCiLineage {
    /// A known independent, nonstacked pull. The tested SHA belongs exclusively to it in the full cohort.
    IndependentExclusive,
    Other,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ForgeCiOutcome {
    Pass,
    Fail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ForgeCiMeasurement {
    Duration { elapsed_us: u64 },
}

/// The accepted snapshot watermark scoped to one repository and source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ForgeCiWatermark {
    pub generation: u64,
    pub entry_put_at: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
}

/// Trusted inputs supplied by the reader from NATS and the authorized led-board mapping.
#[derive(Debug, Clone, Copy)]
pub struct ForgeCiCoverage<'a> {
    pub active_source: &'a str,
    pub meta: &'a ForgeMeta,
    pub meta_put_at: DateTime<Utc>,
    pub entry_put_at: DateTime<Utc>,
    pub nats_now: DateTime<Utc>,
    pub authorized_led_board: bool,
    /// An explicit cutover bound for this generation on the forge capture clock, when available.
    pub cutover_at: Option<DateTime<Utc>>,
    /// Optional snapshot expiry threshold measured from the NATS put time.
    pub max_entry_age: Option<TimeDelta>,
    /// Reserved for coverage of foreign boards if a later revision extends beyond the owner account.
    pub foreign_board_watermark: Option<DateTime<Utc>>,
    /// Previous accepted watermark for this repository and source, if recorded.
    pub previous: Option<ForgeCiWatermark>,
}

impl ForgeCiRecurrence {
    pub(super) fn check(&self, account: &str, repo: &str) -> Result<(), ForgeError> {
        if !self.capability().supported() {
            return Err(misfit("unsupported schema version or generation"));
        }
        if !is_name(account)
            || !is_name(repo)
            || self.repo.split_once('/') != Some((account, repo))
            || !bounded(&self.repo, 257)
            || !bounded(&self.source, 128)
            || !is_source(&self.source)
            || !bounded(&self.base_url, 512)
            || !origin_ok(&self.base_url)
        {
            return Err(misfit("invalid repository, source or origin"));
        }
        if self.window_start >= self.window_end
            || self.window_end > self.at
            || self.reason.as_ref().is_some_and(|reason| !bounded(reason, 512))
            || self.groups.len() > CI_RECURRENCE_MAX_GROUPS
        {
            return Err(misfit("invalid window, reason or group count"));
        }
        let mut groups = BTreeSet::new();
        for group in &self.groups {
            if !groups.insert(&group.id) {
                return Err(misfit("duplicate group"));
            }
            if self.completeness == ForgeCiCompleteness::Complete && group.exclusions.unknown != 0 {
                return Err(misfit("unclassified observations in a complete snapshot"));
            }
            group.check(self)?;
        }
        Ok(())
    }

    fn capability(&self) -> ForgeCiCapability {
        ForgeCiCapability { schema_version: self.schema_version, generation: self.generation }
    }

    fn contains(&self, position: ForgeCiPosition) -> bool {
        position.execution_order > 0 && (self.window_start..self.window_end).contains(&position.ended_at)
    }

    /// Return the watermark when a decoded snapshot agrees with the active forge and is covered at the reader's NATS
    /// time. An unchanged current watermark can be re-evaluated. An older put, older generation, conflicting
    /// equal-time watermark or regressing window within a generation provides no evidence.
    pub fn covered(&self, coverage: ForgeCiCoverage<'_>) -> Option<ForgeCiWatermark> {
        let ForgeCiCoverage {
            active_source,
            meta,
            meta_put_at,
            entry_put_at,
            nats_now,
            authorized_led_board,
            cutover_at,
            max_entry_age,
            foreign_board_watermark,
            previous,
        } = coverage;
        let (account, _) = self.repo.split_once('/')?;
        let age = nats_now - meta_put_at;
        let watermark = ForgeCiWatermark { generation: self.generation, entry_put_at, window_end: self.window_end };
        if self.source != active_source
            || self.base_url != meta.base_url
            || account != meta.account
            || !self.capability().supported()
            || meta.ci_recurrence != Some(self.capability())
            || cutover_at.is_some_and(|cutover| self.window_start < cutover)
            || max_entry_age.is_some_and(|max_age| nats_now - entry_put_at >= max_age)
            || !authorized_led_board
            || age < TimeDelta::zero()
            || age >= TimeDelta::minutes(5)
            || meta.covered > meta_put_at
            || entry_put_at >= meta.covered
            || foreign_board_watermark.is_some_and(|required| {
                meta.boards_covered.is_none_or(|covered| covered <= required || covered > meta_put_at)
            })
            || previous.is_some_and(|previous| {
                self.generation < previous.generation
                    || entry_put_at < previous.entry_put_at
                    || (entry_put_at == previous.entry_put_at && watermark != previous)
                    || (self.generation == previous.generation && self.window_end < previous.window_end)
            })
            || self.completeness != ForgeCiCompleteness::Complete
            || self.groups_truncated
        {
            return None;
        }
        Some(watermark)
    }

    /// Find affirmative clearance evidence after the recorded failure in the same generation. Apply the active forge
    /// and board coverage checks before using the returned evidence.
    pub fn clearance_pass(
        &self,
        id: &ForgeCiGroupId,
        failure_generation: u64,
        failure_order: u64,
    ) -> Option<&ForgeCiRepresentative> {
        if self.generation != failure_generation
            || self.completeness != ForgeCiCompleteness::Complete
            || self.groups_truncated
        {
            return None;
        }
        let group = self.groups.iter().find(|group| &group.id == id)?;
        if group.executed_samples == 0 || group.failed_samples != 0 {
            return None;
        }
        group
            .representatives
            .iter()
            .filter(|row| row.outcome == ForgeCiOutcome::Pass && row.position.execution_order > failure_order)
            .max_by_key(|row| row.position.execution_order)
    }

    /// Check the optional reference against the active, live ForgeRun supplied by the reader.
    pub fn live_run_url<'a>(&self, row: &'a ForgeCiRepresentative, run: &ForgeRun) -> Option<&'a str> {
        let url = row.run_url.as_deref()?;
        (self.valid_run_url(row, url)
            && run.url == url
            && run.source == self.source
            && run.base_url == self.base_url
            && run.repo == self.repo
            && run.run_id == row.run_id
            && run.sha == row.tested_sha
            && run.pull == row.pull)
            .then_some(url)
    }

    fn valid_run_url(&self, row: &ForgeCiRepresentative, url: &str) -> bool {
        bounded(url, 1024)
            && ForgeRunUrl::parse(url).is_some_and(|parsed| {
                parsed.to_string() == url
                    && parsed.origin == self.base_url
                    && parsed.run_id == row.run_id
                    && self.repo.split_once('/') == Some((parsed.account.as_str(), parsed.repo.as_str()))
            })
    }
}

impl ForgeCiGroup {
    fn check(&self, snapshot: &ForgeCiRecurrence) -> Result<(), ForgeError> {
        let budget = match (self.id.signal, self.id.budget) {
            (ForgeCiSignal::TestFailure, None) => None,
            (ForgeCiSignal::BudgetOverrun, Some(budget)) if budget.limit_us > 0 => Some(budget),
            _ => return Err(misfit("invalid signal or budget")),
        };
        let passes = self
            .executed_samples
            .checked_sub(self.failed_samples)
            .ok_or_else(|| misfit("more failures than executions"))?;
        if !bounded(&self.id.check, 128)
            || !bounded(&self.id.test_id, 512)
            || self.id.variant.as_ref().is_some_and(|variant| !bounded(variant, 128))
            || self.representatives.len() > CI_RECURRENCE_MAX_REPRESENTATIVES
            || self.representatives.len() as u32 > self.executed_samples
        {
            return Err(misfit("invalid group identity or representative count"));
        }

        check_range(snapshot, self.first_failure, self.last_failure, self.failed_samples)?;
        check_range(snapshot, self.first_pass, self.last_pass, passes)?;
        let mut failure_orders = extrema_orders(self.first_failure, self.last_failure);
        let mut pass_orders = extrema_orders(self.first_pass, self.last_pass);
        let mut runs = BTreeSet::new();
        let mut representative_orders = BTreeSet::new();
        for row in &self.representatives {
            let (first, last, orders) = match row.outcome {
                ForgeCiOutcome::Pass => (self.first_pass, self.last_pass, &mut pass_orders),
                ForgeCiOutcome::Fail => (self.first_failure, self.last_failure, &mut failure_orders),
            };
            if !row.fits(snapshot, budget)
                || !runs.insert(&row.run_id)
                || !representative_orders.insert(row.position.execution_order)
                || !first.zip(last).is_some_and(|(first, last)| fits_range(row.position, first, last))
            {
                return Err(misfit("invalid or duplicate representative"));
            }
            orders.insert(row.position.execution_order);
        }
        check_sample_orders(&failure_orders, &pass_orders, self.failed_samples, passes)?;

        if let Some([left, right]) = self.independent_failure_witnesses {
            let Some(a) = self.representatives.get(usize::from(left)) else {
                return Err(misfit("witness index out of range"));
            };
            let Some(b) = self.representatives.get(usize::from(right)) else {
                return Err(misfit("witness index out of range"));
            };
            if left == right || a.pull == b.pull || a.tested_sha == b.tested_sha || !self.witness(a) || !self.witness(b)
            {
                return Err(misfit("failure witnesses are not independent"));
            }
        }
        Ok(())
    }

    fn witness(&self, row: &ForgeCiRepresentative) -> bool {
        row.outcome == ForgeCiOutcome::Fail
            && row.lineage == ForgeCiLineage::IndependentExclusive
            && self.representatives.iter().all(|other| other.tested_sha != row.tested_sha || other.pull == row.pull)
    }
}

impl ForgeCiRepresentative {
    fn fits(&self, snapshot: &ForgeCiRecurrence, budget: Option<ForgeCiBudget>) -> bool {
        let comparable = match (budget, self.measurement) {
            (None, None) => true,
            (Some(budget), Some(ForgeCiMeasurement::Duration { elapsed_us })) => {
                budget.passes(elapsed_us) == (self.outcome == ForgeCiOutcome::Pass)
            }
            _ => false,
        };
        comparable
            && snapshot.contains(self.position)
            && bounded(&self.run_id, 128)
            && is_run_id(&self.run_id)
            && self.attempt == 1
            && self.pull != Some(0)
            && (self.origin != ForgeCiOrigin::Main || self.pull.is_none())
            && (self.lineage != ForgeCiLineage::IndependentExclusive || self.pull.is_some())
            && bounded(&self.runner, 128)
            && sha(&self.head)
            && sha(&self.tested_sha)
            && self.run_url.as_ref().is_none_or(|url| snapshot.valid_run_url(self, url))
    }
}

fn check_range(
    snapshot: &ForgeCiRecurrence,
    first: Option<ForgeCiPosition>,
    last: Option<ForgeCiPosition>,
    count: u32,
) -> Result<(), ForgeError> {
    match (first, last) {
        (None, None) if count == 0 => Ok(()),
        (Some(first), Some(last))
            if count > 0
                && snapshot.contains(first)
                && snapshot.contains(last)
                && if count == 1 {
                    first == last
                } else {
                    last.execution_order.saturating_sub(first.execution_order) >= u64::from(count - 1)
                } =>
        {
            Ok(())
        }
        _ => Err(misfit("invalid occurrence range")),
    }
}

fn extrema_orders(first: Option<ForgeCiPosition>, last: Option<ForgeCiPosition>) -> BTreeSet<u64> {
    [first, last].into_iter().flatten().map(|position| position.execution_order).collect()
}

fn check_sample_orders(
    failures: &BTreeSet<u64>,
    passes: &BTreeSet<u64>,
    failed_samples: u32,
    passed_samples: u32,
) -> Result<(), ForgeError> {
    if !failures.is_disjoint(passes) {
        return Err(misfit("failure and pass reuse an execution order"));
    }
    let failed_samples = u64::from(failed_samples);
    let passed_samples = u64::from(passed_samples);
    if failures.len() as u64 > failed_samples
        || passes.len() as u64 > passed_samples
        || order_slots(failures, passes) < failed_samples
        || order_slots(passes, failures) < passed_samples
    {
        return Err(misfit("sample counts contradict known execution orders"));
    }

    // Within overlapping ranges, both outcomes also compete for the unassigned orders.
    if let (Some(&first_fail), Some(&last_fail), Some(&first_pass), Some(&last_pass)) =
        (failures.first(), failures.last(), passes.first(), passes.last())
        && first_fail <= last_pass
        && first_pass <= last_fail
        && failed_samples + passed_samples > last_fail.max(last_pass) - first_fail.min(first_pass) + 1
    {
        return Err(misfit("sample counts exceed shared execution orders"));
    }
    Ok(())
}

fn order_slots(orders: &BTreeSet<u64>, occupied: &BTreeSet<u64>) -> u64 {
    orders
        .first()
        .zip(orders.last())
        .map_or(0, |(&first, &last)| last - first + 1 - occupied.range(first..=last).count() as u64)
}

fn fits_range(position: ForgeCiPosition, first: ForgeCiPosition, last: ForgeCiPosition) -> bool {
    (first.execution_order..=last.execution_order).contains(&position.execution_order)
        && (position.execution_order != first.execution_order || position == first)
        && (position.execution_order != last.execution_order || position == last)
}

fn capture_time<'de, D: Deserializer<'de>>(d: D) -> Result<DateTime<Utc>, D::Error> {
    let value = String::deserialize(d)?;
    let time = DateTime::parse_from_rfc3339(&value).map_err(serde::de::Error::custom)?;
    if time.offset().local_minus_utc() != 0 {
        return Err(serde::de::Error::custom("expected a UTC capture time"));
    }
    Ok(time.to_utc())
}

fn bounded(value: &str, limit: usize) -> bool {
    !value.trim().is_empty() && value.len() <= limit && !value.chars().any(char::is_control)
}

fn sha(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn misfit(reason: &str) -> ForgeError {
    ForgeError::Misfit(format!("CI recurrence: {reason}"))
}
