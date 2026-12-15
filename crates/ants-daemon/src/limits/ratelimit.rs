//! Provider limits a harness runs into: a rate limit or an overloaded provider, which passes within minutes, an
//! exhausted quota, which may take hours or a plan change, and a model the provider says is not available, which
//! usually comes back within minutes too. A message that meets one waits in hand, spending no attempt, and is tried
//! again after a backoff, sooner when the error says when; an exhausted quota is told to a human once until a message
//! gets past it, and a model not available is told on the thread once, then escalated once if it stays so for
//! [`MODEL_ESCALATE_AFTER`].

use std::fmt;
use std::sync::Mutex;
use std::time::Duration;

use ants_proto::{Envelope, Escalation, EscalationReason, HarnessLimit, LimitKind};
use chrono::{DateTime, Utc};
use tokio::time::Instant;

use crate::harness::Harness;
use crate::limits::fallback::OutageNotice;
use crate::sync::MutexExt as _;

/// Phrases of a harness's error or stderr, lowercase, that mean a rate limit or an overloaded provider, whatever the
/// harness; a definition adds its own ([`Harness::rate_limited`]).
const RATE_LIMITED_TEXTS: &[&str] = &[
    "rate limit",
    "rate_limit",
    "rate-limit",
    "ratelimit",
    "rate exceeded",
    "too many requests",
    "overloaded",
    "resource_exhausted",
    "resource exhausted",
    "exhausted your capacity",
    "capacity constraints",
    "is at capacity",
    "experiencing high load",
];

/// Phrases that mean an exhausted quota or usage allowance, whatever the harness; a definition adds its own
/// ([`Harness::quota_exhausted`]).
const QUOTA_TEXTS: &[&str] = &[
    "insufficient_quota",
    "quota exceeded",
    "quota_exceeded",
    "exceeded your current quota",
    "exceeded your quota",
    "out of quota",
    "no quota",
    "usage limit",
    "hit your limit",
    "spending limit",
    "spend limit",
    "credit balance is too low",
    "out of credits",
];

/// Phrases, lowercase, that say something "is not available" or the like: a model unavailable when `model` comes
/// shortly before one ([`MODEL_REACH`]); a definition adds phrases that need no `model` ([`Harness::model_unavailable`]).
/// The model not existing, or the account having no access to it, says none of these: that is a failure to fix in the
/// ant's settings, not a wait.
const UNAVAILABLE_TEXTS: &[&str] = &[
    "is not available",
    "isn't available",
    "is unavailable",
    "is currently unavailable",
    "is temporarily unavailable",
    "not currently available",
    "is not currently available",
    "unavailable at this time",
    "model_not_available",
];

/// How many bytes before a phrase of [`UNAVAILABLE_TEXTS`] the word `model` may stand.
const MODEL_REACH: usize = 80;

/// HTTP statuses of a rate limit and of an overloaded provider, counted only after a word that makes them one
/// ([`STATUS_WORDS`]), so that a number in a path or a timestamp is none.
const STATUSES: &[&str] = &["429", "529"];
const STATUS_WORDS: &[&str] = &["status", "status code", "status_code", "error", "code", "http", "rejected"];

/// Phrases after which an error may say how long to wait, as `30`, `23.4s`, `2h27m3s` or `4 days 20 hours`.
const HINTS: &[&str] = &[
    "retry-after",
    "retry after",
    "retry_after",
    "retryafter",
    "retrydelay",
    "retry_delay",
    "retry in",
    "try again in",
    "reset after",
    "resets after",
    "reset in",
    "resets in",
];

/// An exhausted quota said to be back within this long is waited for quietly, as a rate limit.
const SHORT_QUOTA: Duration = Duration::from_mins(5);

/// The longest wait a hint is read as.
const MAX_HINT: Duration = Duration::from_hours(7 * 24);

/// How a harness that ends a failed prompt as a reply, not an ACP error, starts each piece of it: Copilot CLI's
/// `Error:` and `Info:` lines, Antigravity's `⚠ API error` ones, an `API Error:`.
const ERROR_MARKERS: &[&str] = &["Error:", "API Error:", "Info:", "⚠"];

/// The longest piece of a reply read as an error rather than as part of an answer.
const ERROR_CHARS: usize = 4096;

fn fallback_outage(kind: LimitKind) -> Option<&'static str> {
    match kind {
        LimitKind::Quota => Some("out of quota"),
        LimitKind::ModelUnavailable => Some("without its model"),
        _ => None,
    }
}

/// The most of what the harness said that a notice quotes.
const DETAIL_CHARS: usize = 500;

/// A session or prompt a harness turned away for a provider limit. Nothing ran, unless the prompt streamed work first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limited {
    pub harness: String,
    pub kind: LimitKind,
    /// How long the error says to wait, if it says.
    pub retry_after: Option<Duration>,
    /// What the harness said.
    pub detail: String,
}

impl fmt::Display for Limited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            LimitKind::Quota => write!(f, "{} is out of quota: {}", self.harness, self.detail),
            LimitKind::OpenFiles => {
                write!(f, "{} cannot start, the daemon out of open files: {}", self.harness, self.detail)
            }
            LimitKind::ModelUnavailable => write!(f, "{}'s model is not available: {}", self.harness, self.detail),
            _ => write!(f, "{} is rate limited: {}", self.harness, self.detail),
        }
    }
}

impl std::error::Error for Limited {}

/// What `detail`, an error from `harness`, says of a provider limit, if it reports one.
pub fn classify(harness: &Harness, detail: &str) -> Option<Limited> {
    let text = detail.to_lowercase().replace('\u{2019}', "'");
    let says = |common: &[&str], own: &[String]| {
        common.iter().any(|phrase| text.contains(phrase))
            || own.iter().any(|phrase| text.contains(&phrase.trim().to_lowercase()))
    };
    let quota = says(QUOTA_TEXTS, &harness.quota_exhausted);
    if !quota && !says(RATE_LIMITED_TEXTS, &harness.rate_limited) && !has_status(&text) {
        let own = harness.model_unavailable.iter().any(|phrase| text.contains(&phrase.trim().to_lowercase()));
        return (own || model_unavailable(&text)).then(|| Limited {
            harness: harness.name().to_owned(),
            kind: LimitKind::ModelUnavailable,
            retry_after: retry_after(&text, Utc::now()),
            detail: detail.to_owned(),
        });
    }
    let retry_after = retry_after(&text, Utc::now());
    let kind = if quota && retry_after.is_none_or(|wait| wait > SHORT_QUOTA) {
        LimitKind::Quota
    } else {
        LimitKind::RateLimit
    };
    Some(Limited { harness: harness.name().to_owned(), kind, retry_after, detail: detail.to_owned() })
}

/// Whether `text`, lowercase, says the model is not available: `model` a little before one of [`UNAVAILABLE_TEXTS`].
fn model_unavailable(text: &str) -> bool {
    UNAVAILABLE_TEXTS.iter().any(|phrase| {
        text.match_indices(phrase).any(|(at, _)| {
            let mut from = at.saturating_sub(MODEL_REACH);
            while !text.is_char_boundary(from) {
                from += 1;
            }
            text[from..at].contains("model")
        })
    })
}

/// Whether `chunk`, a piece of a streamed reply, reads as a harness's error or notice rather than as part of an answer:
/// short and starting with one of [`ERROR_MARKERS`]. A reply made only of such pieces is the harness's report of a
/// failed prompt.
pub fn is_error_chunk(chunk: &str) -> bool {
    let chunk = chunk.trim_start();
    ERROR_MARKERS.iter().any(|marker| chunk.starts_with(marker)) && chunk.chars().nth(ERROR_CHARS).is_none()
}

/// The answer of `reply`, a reply whose first `notices` bytes are pieces read as the harness's errors or notices
/// ([`is_error_chunk`]) and whose rest holds prose: the prose alone when the last of those pieces ends a line, or ends a
/// sentence the prose does not go on with on the same line, as the retry notices Copilot CLI and Antigravity stream
/// before an attempt that succeeds do; else the whole reply, an answer that opens with an error line of its own.
pub fn strip_notices(reply: &str, notices: usize) -> &str {
    let Some((lead, rest)) = reply.split_at_checked(notices) else { return reply };
    let ends_line = lead.ends_with('\n');
    let ends_sentence = lead.ends_with(['.', '!', '?']) && !rest.starts_with([' ', '\t']);
    if !lead.is_empty() && !rest.trim().is_empty() && (ends_line || ends_sentence) { rest.trim_start() } else { reply }
}

/// Whether `text` holds a rate-limit status as a whole number after a word such as `error` or `status`.
fn has_status(text: &str) -> bool {
    STATUSES.iter().any(|status| {
        text.match_indices(status).any(|(at, _)| {
            let (before, after) = (&text[..at], &text[at + status.len()..]);
            let whole = !before.ends_with(|c: char| c.is_alphanumeric() || c == '.')
                && !after.starts_with(|c: char| c.is_alphanumeric());
            let word = before.trim_end_matches(|c: char| c.is_whitespace() || ":\"'(=[".contains(c));
            whole && STATUS_WORDS.iter().any(|w| word.ends_with(w))
        })
    })
}

/// How long `text`, lowercase, says to wait: a duration after a hint ([`HINTS`]), else a reset time as Unix seconds
/// after `|` (`usage limit reached|1767225600`), at most [`MAX_HINT`].
fn retry_after(text: &str, now: DateTime<Utc>) -> Option<Duration> {
    let hinted = HINTS.iter().flat_map(|hint| text.match_indices(hint).map(|(at, _)| &text[at + hint.len()..]));
    let wait = hinted.filter_map(duration_at).next().or_else(|| {
        text.match_indices('|').find_map(|(at, _)| {
            let digits = &text[at + 1..];
            let digits = &digits[..digits.find(|c: char| !c.is_ascii_digit()).unwrap_or(digits.len())];
            let reset = DateTime::from_timestamp(digits.parse().ok().filter(|_| digits.len() == 10)?, 0)?;
            Some((reset - now).to_std().unwrap_or_default())
        })
    })?;
    Some(wait.min(MAX_HINT))
}

/// The duration `text` starts with, past any punctuation: numbers each followed by a unit, or one bare number of
/// seconds.
fn duration_at(text: &str) -> Option<Duration> {
    let mut rest = text.trim_start_matches(|c: char| !c.is_alphanumeric());
    let mut seconds = None;
    loop {
        let number = &rest[..rest.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(rest.len())];
        let Ok(n) = number.trim_end_matches('.').parse::<f64>() else { break };
        let after = rest[number.len()..].trim_start();
        let unit = &after[..after.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(after.len())];
        let scale = match unit {
            "" if seconds.is_none() => 1.0,
            "ms" | "msec" | "millisecond" | "milliseconds" => 0.001,
            "s" | "sec" | "secs" | "second" | "seconds" => 1.0,
            "m" | "min" | "mins" | "minute" | "minutes" => 60.0,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3600.0,
            "d" | "day" | "days" => 86_400.0,
            _ => break,
        };
        seconds = Some(seconds.unwrap_or(0.0) + n * scale);
        if unit.is_empty() {
            break;
        }
        rest = after[unit.len()..].trim_start_matches([' ', ',']);
        rest = rest.strip_prefix("and ").unwrap_or(rest);
    }
    Duration::try_from_secs_f64(seconds?).ok()
}

/// How long messages wait after a limit: `first` after the first one since a message got past it, doubling with each
/// one after, at most `max`. A hint the error gives replaces the doubling, within the same bounds.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    pub first: Duration,
    pub max: Duration,
}

impl Backoff {
    fn wait(&self, hits: u32, hint: Option<Duration>) -> Duration {
        let doubled = || self.first.saturating_mul(2u32.saturating_pow(hits.saturating_sub(1)));
        hint.unwrap_or_else(doubled).clamp(self.first.min(Duration::from_secs(1)), self.max)
    }
}

/// The backoff of each kind of limit.
#[derive(Debug, Clone, Copy)]
pub struct Backoffs {
    pub rate_limit: Backoff,
    pub quota: Backoff,
    pub model: Backoff,
    /// How long after the first report of a model not available a human is told, once, that it lasts.
    pub model_escalate_after: Duration,
}

impl Backoffs {
    fn of(&self, kind: LimitKind) -> &Backoff {
        match kind {
            LimitKind::Quota => &self.quota,
            LimitKind::ModelUnavailable => &self.model,
            _ => &self.rate_limit,
        }
    }
}

/// How long a model not available holds the messages before a human is told that it lasts.
pub const MODEL_ESCALATE_AFTER: Duration = Duration::from_hours(1);

/// 30 s doubling to 10 min for a rate limit, 15 min doubling to 2 h for an exhausted quota, 1 min doubling to 10 min
/// for a model not available.
pub const BACKOFFS: Backoffs = Backoffs {
    rate_limit: Backoff { first: Duration::from_secs(30), max: Duration::from_mins(10) },
    quota: Backoff { first: Duration::from_mins(15), max: Duration::from_hours(2) },
    model: Backoff { first: Duration::from_mins(1), max: Duration::from_mins(10) },
    model_escalate_after: MODEL_ESCALATE_AFTER,
};

/// Whether messages wait out a provider limit, and since when the harness has reported limits.
#[derive(Default)]
pub struct Throttle(Mutex<Period>);

#[derive(Default)]
struct Period {
    blocking: Option<LimitWait>,
    quota: Option<LimitWait>,
    model: Option<LimitWait>,
    /// When the first limit came since a message got past one.
    since: Option<DateTime<Utc>>,
    /// The waits since then, each a step of the backoff.
    hits: u32,
    /// A human has been told of an exhausted quota, or the thread of a model not available, since then.
    told: bool,
    /// A human has been told since then that a model stays not available.
    escalated: bool,
}

#[derive(Clone, Copy)]
struct LimitWait {
    kind: LimitKind,
    deadline: Instant,
    until: DateTime<Utc>,
}

impl Period {
    fn current(&self) -> Option<LimitWait> {
        self.blocking.or(self.quota).or(self.model)
    }

    fn waits(&self) -> impl Iterator<Item = LimitWait> {
        [self.blocking, self.quota, self.model].into_iter().flatten()
    }

    fn shown(&self) -> Option<HarnessLimit> {
        let wait = self.current()?;
        Some(HarnessLimit { kind: wait.kind, since: self.since?, until: wait.until })
    }
}

/// How a limit holds the messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hold {
    /// What the colony entry shows.
    pub shown: HarnessLimit,
    /// When the reported limit can be retried, independently of the other wait.
    pub reported_until: DateTime<Utc>,
    /// When the wait that blocks fallbacks ends, if any.
    pub blocked_until: Option<DateTime<Utc>>,
    /// Whether a human is to be told of it: an exhausted quota, or a model not available, first since a message got
    /// past a limit.
    pub tell: bool,
    /// Whether a human is to be told that a model has stayed not available past [`Backoffs::model_escalate_after`], once.
    pub escalate: bool,
}

impl Throttle {
    /// Blocking limits, quota and model outages wait independently. A retry hint can extend an active wait.
    pub fn hit(&self, limited: &Limited, backoffs: &Backoffs) -> Hold {
        let mut period = self.period();
        let (now, wall) = (Instant::now(), Utc::now());
        let since = *period.since.get_or_insert(wall);
        if period.waits().all(|wait| wait.deadline <= now) {
            period.hits += 1;
        }
        let kind = limited.kind;
        let delay = backoffs.of(kind).wait(period.hits, limited.retry_after);
        let slot = match kind {
            LimitKind::Quota => &mut period.quota,
            LimitKind::ModelUnavailable => &mut period.model,
            _ => &mut period.blocking,
        };
        let next = LimitWait {
            kind,
            deadline: now + delay,
            until: wall + chrono::Duration::from_std(delay).unwrap_or(chrono::Duration::MAX),
        };
        let wait = match *slot {
            Some(wait) if wait.deadline > now && (limited.retry_after.is_none() || wait.deadline >= next.deadline) => {
                LimitWait { kind, ..wait }
            }
            _ => next,
        };
        *slot = Some(wait);
        let tell = matches!(limited.kind, LimitKind::Quota | LimitKind::ModelUnavailable)
            && !std::mem::replace(&mut period.told, true);
        let lasting = (wall - since).to_std().is_ok_and(|held| held >= backoffs.model_escalate_after);
        let escalate =
            limited.kind == LimitKind::ModelUnavailable && lasting && !std::mem::replace(&mut period.escalated, true);
        Hold {
            shown: period.shown().expect("the reported wait is active"),
            reported_until: wait.until,
            blocked_until: period.blocking.map(|wait| wait.until),
            tell,
            escalate,
        }
    }

    /// Whether the primary harness is held.
    pub fn is_held(&self) -> bool {
        self.period().current().is_some()
    }

    /// Rate limits and open-file exhaustion hold both messages and task dispatch.
    pub fn blocks_fallbacks(&self) -> bool {
        self.period().blocking.is_some()
    }

    /// Why prompts may go to a fallback during the current wait.
    pub fn outage(&self) -> Option<&'static str> {
        let period = self.period();
        if period.blocking.is_some() {
            return None;
        }
        fallback_outage(period.current()?.kind)
    }

    /// The next time a limit can lift, even when another wait remains.
    pub fn until(&self) -> Option<Instant> {
        let period = self.period();
        period.waits().map(|wait| wait.deadline).min()
    }

    /// Remove elapsed waits and return the limit that still governs admission for the colony entry.
    pub fn lift(&self) -> Option<HarnessLimit> {
        let mut period = self.period();
        let now = Instant::now();
        period.blocking = period.blocking.filter(|wait| wait.deadline > now);
        period.quota = period.quota.filter(|wait| wait.deadline > now);
        period.model = period.model.filter(|wait| wait.deadline > now);
        period.shown()
    }

    /// Telling a human failed: the next limit of the same kind tries again.
    pub fn untold(&self) {
        self.period().told = false;
    }

    /// Telling a human that a model stays not available failed: the next limit tries again.
    pub fn unescalated(&self) {
        self.period().escalated = false;
    }

    /// A message was handled without a limit: the next one starts the backoff over and is told again.
    pub fn settled(&self) {
        let mut period = self.period();
        if period.current().is_none() {
            *period = Period::default();
        }
    }

    fn period(&self) -> std::sync::MutexGuard<'_, Period> {
        self.0.locked()
    }
}

/// The most of what the harness said that a notice quotes, cut with an ellipsis.
fn excerpt(detail: &str) -> String {
    let mut excerpt: String = detail.trim().chars().take(DETAIL_CHARS).collect();
    if detail.trim().chars().nth(DETAIL_CHARS).is_some() {
        excerpt.push('…');
    }
    excerpt
}

/// `span` as a notice says it: `2 h`, `10 min`, else as Rust shows it.
fn span(span: Duration) -> String {
    match span.as_secs() {
        s if s >= 3600 && s % 3600 == 0 => format!("{} h", s / 3600),
        s if s >= 60 && s % 60 == 0 => format!("{} min", s / 60),
        _ => format!("{span:?}"),
    }
}

fn outage_messages(to: &OutageNotice<'_>, hold: &Hold, back: &str, waiting: impl FnOnce(String) -> String) -> String {
    if let Some(until) = hold.blocked_until {
        if until >= hold.reported_until {
            return waiting(until.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        }
        if let Some(fallbacks) = to.meanwhile(back) {
            let until = until.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            return format!("Until {until}, messages wait without spending attempts. {fallbacks}");
        }
    } else if let Some(fallbacks) = to.meanwhile(back) {
        return fallbacks;
    }
    waiting(hold.reported_until.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}

/// The notice `to` the owner of the thread whose message found the quota of the ant's harness exhausted
/// ([`OutageNotice`]) that messages wait, or go to the ant's fallbacks ([`crate::limits::fallback`]), and when the harness is
/// tried again, at most `max` apart.
pub fn notice(to: &OutageNotice<'_>, limited: &Limited, hold: &Hold, max: Duration) -> Envelope {
    let (ant, machine) = (to.ant, to.machine);
    let detail = excerpt(&limited.detail);
    let harness = &limited.harness;
    let until = hold.reported_until.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let max = span(max);
    let back = format!("{harness} once its quota is back, tried at {until}, then at most {max} apart");
    let meanwhile = outage_messages(to, hold, &back, |until| {
        format!(
            "Messages to {ant} wait meanwhile, spending no attempts; they are tried again at {until}, then at most \
             {max} apart until the quota is back."
        )
    });
    let text = format!(
        "[ants] {ant} cannot answer{own}: harness {harness} on {machine} is out of quota ({detail}).\n{meanwhile} \
         Raising the provider plan's limit, or a quota reset, lets them through.",
        own = to.own(),
    );
    to.with_text(text).as_notice(ants_proto::NoticeKind::Quota)
}

/// The notice `to` the owner of the thread whose message found the ant's model not available ([`OutageNotice`]), that
/// messages wait, spending no attempts, and when the model is tried again, at most `max` apart. With `escalate`, the
/// hold having lasted past its limit (`held` long), it carries a level-0 `harness` escalation, so `ants webhook serve`
/// pushes it, and says a human has to look at the model.
pub fn model_notice(to: &OutageNotice<'_>, limited: &Limited, hold: &Hold, max: Duration, escalate: bool) -> Envelope {
    let (ant, machine) = (to.ant, to.machine);
    let (detail, harness) = (excerpt(&limited.detail), &limited.harness);
    let until = hold.reported_until.to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let max = span(max);
    let back = format!("{harness} once its model answers, tried at {until}, then at most {max} apart");
    let meanwhile = outage_messages(to, hold, &back, |until| {
        format!(
            "Messages to {ant} wait meanwhile, spending no attempts; they are tried again at {until}, then at most {max} apart until the model answers."
        )
    });
    let text = if escalate {
        let held = (Utc::now() - hold.shown.since).to_std().unwrap_or_default();
        let held = span(Duration::from_secs(held.as_secs() / 60 * 60));
        format!(
            "[ants] {ant} has been held for its model for {held}: harness {harness} on {machine} still reports it not \
             available ({detail}).\n{meanwhile} Check that the model is still offered to the account, or change the model in {ant}'s settings.",
        )
    } else {
        format!(
            "[ants] {ant} is held for its model: harness {harness} on {machine} reports its model not available \
             ({detail}).\n{meanwhile}",
        )
    };
    let notice = to.with_text(text).as_notice(ants_proto::NoticeKind::ModelUnavailable);
    let level0 = escalate.then(|| {
        Escalation::new_from(
            ant.clone(),
            to.envelope.thread_id.clone(),
            EscalationReason::Harness,
            notice.creator.as_ref(),
        )
    });
    notice.with_escalation(level0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::Harnesses;

    /// The kind of limit a detail classifies as, and when to retry.
    type Classified = Option<(LimitKind, Option<Duration>)>;

    fn classified(harness: &str, detail: &str) -> Classified {
        let harness = Harnesses::builtin().get(harness).unwrap();
        classify(&harness, detail).map(|l| (l.kind, l.retry_after))
    }

    /// Claude's adapter's ACP error, as its `Display` shows it: the message, then the data.
    fn acp_error(message: &str, kind: &str) -> String {
        format!("Internal error: {message}: {{\n  \"errorKind\": \"{kind}\"\n}}")
    }

    /// One attempt of Antigravity's reply when Gemini answers 429, as `agy` 1.5.8 streams it.
    fn gemini_429(attempt: u32, retry: &str, quota_id: &str, delay: &str) -> String {
        format!(
            "\n⚠ API error (attempt {attempt}): Error 429, Message: You exceeded your current quota, please check \
             your plan and billing details. For more information on this error, head to: \
             https://ai.google.dev/gemini-api/docs/rate-limits.\n* Quota exceeded for metric: \
             generativelanguage.googleapis.com/generate_content_free_tier_requests, limit: 10, model: \
             gemini-2.5-pro\nPlease retry in {retry}., Status: RESOURCE_EXHAUSTED, Details: \
             [map[@type:type.googleapis.com/google.rpc.QuotaFailure violations:[map[quotaDimensions:map[location:global \
             model:gemini-2.5-pro] quotaId:{quota_id} \
             quotaMetric:generativelanguage.googleapis.com/generate_content_free_tier_requests quotaValue:10]]] \
             map[@type:type.googleapis.com/google.rpc.Help links:[map[description:Learn more about Gemini API quotas \
             url:https://ai.google.dev/gemini-api/docs/rate-limits]]] map[@type:type.googleapis.com/google.rpc.RetryInfo \
             retryDelay:{delay}]]\n"
        )
    }

    const AGY_TERMINATED: &str = "\n⚠ Agent execution terminated due to error.\n";

    /// Copilot CLI's last reply chunk when every retry of a prompt failed.
    fn copilot_failed(waited: &str, last: &str) -> String {
        format!(
            "Error: Failed to get response from the AI model; retried 5 times (total retry wait time: {waited} \
             seconds) Last error: {last}"
        )
    }

    /// Check that each case's detail, as its harness said it, classifies as expected.
    fn assert_classified<const N: usize>(cases: [(&str, String, Classified); N]) {
        for (harness, detail, expected) in cases {
            assert_eq!(classified(harness, &detail), expected, "{detail}");
        }
    }

    fn secs(s: u64) -> Option<Duration> {
        Some(Duration::from_secs(s))
    }

    /// What Claude's adapter said when a fake provider turned its prompts away (claude-agent-acp 0.106.0 with Claude
    /// Code 2.1.325).
    #[test]
    fn claude_provider_limits_are_told_apart_from_other_errors() {
        use LimitKind::{Quota, RateLimit};
        assert_classified([
            (
                "claude",
                acp_error(
                    "API Error: Repeated 529 Overloaded errors. The API is at capacity — this is usually temporary. Try \
                     again in a moment. If it persists, check your inference gateway (127.0.0.1:18765).",
                    "server_error",
                ),
                Some((RateLimit, None)),
            ),
            (
                "claude",
                acp_error(
                    "API Error: Request rejected (429) · This request would exceed the rate limit for your \
                     organization (00000000-0000-0000-0000-000000000000) of 50,000 input tokens per minute. For \
                     details, refer to: https://docs.claude.com/en/api/rate-limits. You can see the response headers \
                     for current usage. Please reduce the prompt length or the maximum tokens requested, or try again \
                     later.",
                    "rate_limit",
                ),
                Some((RateLimit, None)),
            ),
            (
                "claude",
                acp_error(
                    "API Error: Request rejected (429) · This request would exceed your account's rate limit. Please \
                     try again later.",
                    "rate_limit",
                ),
                Some((RateLimit, None)),
            ),
            (
                "claude",
                acp_error("You've hit your 5-hour limit · resets 6:43am (Asia/Tokyo)", "rate_limit"),
                Some((Quota, None)),
            ),
            (
                "claude",
                acp_error("You\u{2019}ve reached your Fable limit for this week.", "rate_limit"),
                Some((Quota, None)),
            ),
            ("claude", acp_error("Credit balance is too low", "billing_error"), Some((Quota, None))),
            ("claude", acp_error("spend limit reached · resets Aug 8", "billing_error"), Some((Quota, None))),
            ("claude", "Claude AI usage limit reached|4102444800".to_owned(), Some((Quota, Some(MAX_HINT)))),
            ("claude", acp_error("API Error: 500 Internal server error", "server_error"), None),
        ]);
    }

    /// What Copilot CLI said when a fake provider turned its prompts away (Copilot CLI 1.0.112), and what its runtime
    /// says of GitHub's limits.
    #[test]
    fn copilot_provider_limits_are_told_apart_from_other_errors() {
        use LimitKind::{Quota, RateLimit};
        assert_classified([
            (
                "copilot",
                format!("Info: Request failed due to a transient API error. Retrying...{}", copilot_failed("16.07", "529 Overloaded")),
                Some((RateLimit, None)),
            ),
            (
                "copilot",
                copilot_failed(
                    "108.55",
                    "429 Rate limit reached for gpt-5 in organization org-test on tokens per min (TPM): Limit 30000, \
                     Used 29000, Requested 2000. Please try again in 20s. Visit \
                     https://platform.openai.com/account/rate-limits to learn more.",
                ),
                Some((RateLimit, secs(20))),
            ),
            (
                "copilot",
                copilot_failed(
                    "56.70",
                    "429 You exceeded your current quota, please check your plan and billing details. For more \
                     information on this error, read the docs: \
                     https://platform.openai.com/docs/guides/error-codes/api-errors.",
                ),
                Some((Quota, None)),
            ),
            (
                "copilot",
                "You've hit the rate limit for this model. Please switch models or wait for your limit to reset (current \
                 limit resets in ~12 minutes)."
                    .to_owned(),
                Some((RateLimit, secs(12 * 60))),
            ),
            (
                "copilot",
                "You've reached your weekly rate limit. (current limit resets in ~2 days)".to_owned(),
                Some((Quota, secs(2 * 86_400))),
            ),
            ("copilot", "You've reached the spending limit for this session. Start a new session to continue.".to_owned(), Some((Quota, None))),
            ("copilot", "You've used all your Copilot Free chat requests for the month.".to_owned(), Some((Quota, None))),
            ("copilot", "No remaining quota for premium requests".to_owned(), Some((Quota, None))),
            ("copilot", copilot_failed("3.20", "500 Internal Server Error"), None),
            ("copilot", "Error: insufficient_quota; retry-after: 30".to_owned(), Some((RateLimit, secs(30)))),
            ("copilot", "Internal error: connection reset by peer".to_owned(), None),
            ("copilot", "Process exited: 2026-11-15T03:51:14.529 read line 429 of /src/429/main.rs".to_owned(), None),
        ]);
    }

    /// What codex 0.172.0 says, as codex-acp passes it on, when an API key, project or organization reached its spend
    /// limit.
    #[test]
    fn codex_spend_limits_are_quotas() {
        use LimitKind::Quota;
        assert_classified([
            ("codex", "Your API organization has reached its spend limit.".to_owned(), Some((Quota, None))),
            ("codex", "Your API key has reached its spend limit.".to_owned(), Some((Quota, None))),
        ]);
    }

    /// What agy said when a fake provider turned its prompts away (agy 1.5.8).
    #[test]
    fn antigravity_provider_limits_are_told_apart_from_other_errors() {
        use LimitKind::{Quota, RateLimit};
        let agy = |retry, quota_id, delay| {
            let mut reply: String = (1..=8).map(|n| gemini_429(n, retry, quota_id, delay)).collect();
            reply.push_str(AGY_TERMINATED);
            reply
        };
        assert_classified([
            (
                "antigravity",
                agy("23.4s", "GenerateRequestsPerMinutePerProjectPerModel-FreeTier", "23s"),
                Some((RateLimit, secs(23))),
            ),
            (
                "antigravity",
                agy("7h3m2s", "GenerateRequestsPerDayPerProjectPerModel-FreeTier", "25382s"),
                Some((Quota, secs(25_382))),
            ),
            (
                "antigravity",
                format!(
                    "{}{AGY_TERMINATED}",
                    "\n⚠ API error (attempt 1): Error 503, Message: The model is overloaded. Please try again later., \
                     Status: UNAVAILABLE, Details: []\n"
                ),
                Some((RateLimit, None)),
            ),
            (
                "antigravity",
                "You have exhausted your capacity on this model. Your quota will reset after 2h27m3s.".to_owned(),
                Some((RateLimit, secs(2 * 3600 + 27 * 60 + 3))),
            ),
            ("antigravity", "Your AI credits balance is too low to continue.".to_owned(), Some((Quota, None))),
        ]);
    }

    /// A reply is read as the harness's error only when every piece of it is an error or notice line, so an answer
    /// that discusses rate limits stays an answer.
    #[test]
    fn error_lines_are_told_from_answers() {
        let errors = [
            "Info: Request failed due to a transient API error. Retrying...".to_owned(),
            copilot_failed("16.07", "529 Overloaded"),
            gemini_429(1, "23.4s", "GenerateRequestsPerMinutePerProjectPerModel-FreeTier", "23s"),
            AGY_TERMINATED.to_owned(),
            "API Error: Request rejected (429)".to_owned(),
        ];
        for chunk in &errors {
            assert!(is_error_chunk(chunk), "{chunk}");
        }
        // An answer streams in pieces, few of which start like an error line.
        for chunk in ["Error", ": a rate limit of 429 means", "The API returned `Error: 429 Too Many Requests`"] {
            assert!(!is_error_chunk(chunk), "{chunk}");
        }
        assert!(!is_error_chunk(&format!("Error: {}", "rate limit ".repeat(ERROR_CHARS))), "too long for an error");
    }

    /// Retry notices before an answer are dropped from it, as `copilot` 1.0.112 and `agy` 1.5.8 stream them when a
    /// later attempt succeeds; an answer that opens with an error line of its own is left whole.
    #[test]
    fn retry_notices_are_dropped_from_answers() {
        let strip = |pieces: &[&str]| {
            let notices = pieces[..pieces.len() - 1].concat().len();
            strip_notices(&pieces.concat(), notices).to_owned()
        };
        let retrying = "Info: Request failed due to a transient API error. Retrying...";
        let gemini = gemini_429(1, "1.0s", "PerMinute", "1s");
        assert_eq!(strip(&[retrying, "Hello there."]), "Hello there.");
        assert_eq!(strip(&[retrying, retrying, "\n\nHello there."]), "Hello there.");
        assert_eq!(strip(&[&gemini, &gemini_429(2, "1.0s", "PerMinute", "1s"), "Hello there."]), "Hello there.");
        for answer in [
            ["Error:", " handling in Rust uses Result."],
            ["Error: handl", "ing in Rust uses Result."],
            ["Error: the build failed.", " The linker is missing."],
            ["Error: the build failed", "\nThe linker is missing."],
        ] {
            assert_eq!(strip(&answer), answer.concat(), "{answer:?}");
        }
    }

    #[test]
    fn a_model_the_provider_says_is_not_available_is_told_from_one_that_does_not_exist() {
        let model = |detail: &str| classified("copilot", detail).map(|(kind, _)| kind);
        let unavailable = Some(LimitKind::ModelUnavailable);
        assert_eq!(model("Execution failed: Model \"claude-opus-5.5\" is not available."), unavailable);
        assert_eq!(model("Error: The model `gpt-5` is currently unavailable. Try again later."), unavailable);
        assert_eq!(model("Error: Model claude-opus-5.5 isn't available right now, retry in 90s"), unavailable);
        assert_eq!(
            classified("copilot", "Model gpt-5 is not available. retry in 90s"),
            Some((LimitKind::ModelUnavailable, Some(Duration::from_secs(90))))
        );
        for failure in [
            "Execution failed: Model \"nope\" does not exist",
            "Error: unknown model nope",
            "The model `nope` was not found or you do not have access to it",
            "Error: tool `lint` is not available",
            "Error: the build is not available because the model of the sandbox is unrelated to a very long stretch of text that goes on",
        ] {
            assert_eq!(model(failure), None, "{failure}");
        }
        assert_eq!(model("Model overloaded: model is not available, 529 Overloaded"), Some(LimitKind::RateLimit));
    }

    #[test]
    fn a_definition_adds_its_own_phrases() {
        let defined = crate::harness::parse_definitions(
            "[harnesses.custom]\ncommand = \"x\"\nrate_limited = [\"Slow Down\"]\nquota_exhausted = [\"plan cap\"]\n\
             model_unavailable = [\"Brain Down\"]",
        )
        .unwrap();
        let harnesses = Harnesses::builtin().define(defined).unwrap();
        let custom = harnesses.get("custom").unwrap();
        assert_eq!(classify(&custom, "please SLOW DOWN").map(|l| l.kind), Some(LimitKind::RateLimit));
        assert_eq!(classify(&custom, "plan cap reached").map(|l| l.kind), Some(LimitKind::Quota));
        assert_eq!(classify(&custom, "the brain down").map(|l| l.kind), Some(LimitKind::ModelUnavailable));
        let copilot = harnesses.get("copilot").unwrap();
        assert_eq!(classify(&copilot, "please slow down"), None, "only the defining harness's phrases");
        assert_eq!(classify(&copilot, "the brain down"), None);
    }

    #[test]
    fn durations_are_read_in_their_common_forms() {
        let at = |text: &str| duration_at(text).map(|d| d.as_secs_f64());
        assert_eq!(at(": 30\n"), Some(30.0));
        assert_eq!(at(" 23.5s."), Some(23.5));
        assert_eq!(at(" 500ms"), Some(0.5));
        assert_eq!(at(" 1h 30m and 5 seconds"), Some(5405.0));
        assert_eq!(at(" a moment"), None);
        assert_eq!(at(" 3pm"), None);
        let now = "2026-01-01T00:00:00Z".parse().unwrap();
        assert_eq!(retry_after("limit reached|1767229200", now), Some(Duration::from_secs(3600)));
        assert_eq!(retry_after("retry in 30 days", now), Some(MAX_HINT));
    }

    fn expire_wait(throttle: &Throttle) {
        let mut period = throttle.period();
        let Period { blocking, quota, model, .. } = &mut *period;
        for wait in [blocking, quota, model].into_iter().flatten() {
            wait.deadline = Instant::now();
        }
    }

    #[test]
    fn waits_double_to_their_cap_and_a_quota_is_told_once() {
        let backoffs = Backoffs {
            rate_limit: Backoff { first: Duration::from_secs(30), max: Duration::from_secs(100) },
            quota: Backoff { first: Duration::from_secs(600), max: Duration::from_secs(3600) },
            model: Backoff { first: Duration::from_secs(60), max: Duration::from_secs(600) },
            model_escalate_after: Duration::from_secs(3600),
        };
        let limited = |kind, retry_after| Limited { harness: "h".to_owned(), kind, retry_after, detail: String::new() };
        let rate = limited(LimitKind::RateLimit, None);
        let throttle = Throttle::default();
        let waited = |hold: &Hold| (hold.shown.until - Utc::now()).num_seconds();

        let first = throttle.hit(&rate, &backoffs);
        assert!(throttle.is_held() && !first.tell, "a rate limit is waited out quietly");
        assert!(throttle.outage().is_none(), "a rate limit sends nothing to a fallback");
        assert!((28..=30).contains(&waited(&first)), "{first:?}");
        assert_eq!(throttle.hit(&rate, &backoffs).shown.until, first.shown.until, "met while waiting: no new step");
        let hinted = throttle.hit(&limited(LimitKind::RateLimit, Some(Duration::from_secs(50))), &backoffs);
        assert!((48..=50).contains(&waited(&hinted)), "a later hint waits longer");
        assert!(throttle.lift().is_some(), "not yet");

        let lifted = |throttle: &Throttle| {
            expire_wait(throttle);
            assert!(throttle.lift().is_none() && !throttle.is_held());
        };
        lifted(&throttle);
        assert!((58..=60).contains(&waited(&throttle.hit(&rate, &backoffs))), "doubled");
        lifted(&throttle);
        assert!((98..=100).contains(&waited(&throttle.hit(&rate, &backoffs))), "at most the cap");

        lifted(&throttle);
        let quota = limited(LimitKind::Quota, None);
        let out = throttle.hit(&quota, &backoffs);
        assert!(out.tell && out.shown.kind == LimitKind::Quota && out.shown.since == first.shown.since);
        assert!(throttle.outage() == Some("out of quota"));
        assert!((3598..=3600).contains(&waited(&out)), "the fourth step, at most the quota's cap");
        assert!(!throttle.hit(&quota, &backoffs).tell, "told once");
        throttle.untold();
        assert!(throttle.hit(&quota, &backoffs).tell, "telling failed: tell again");

        throttle.settled();
        assert!(throttle.is_held(), "a message handled while waiting ends nothing");
        lifted(&throttle);
        assert!(throttle.outage().is_none());
        throttle.settled();
        let again = throttle.hit(&quota, &backoffs);
        assert!(again.tell && again.shown.since > first.shown.since, "a new period, told again");
        assert!((598..=600).contains(&waited(&again)), "the backoff starts over");
    }

    #[test]
    fn a_model_not_available_is_told_on_its_thread_once_and_escalated_once_past_its_limit() {
        let backoffs = Backoffs {
            rate_limit: Backoff { first: Duration::from_secs(30), max: Duration::from_secs(100) },
            quota: Backoff { first: Duration::from_secs(600), max: Duration::from_secs(3600) },
            model: Backoff { first: Duration::from_secs(60), max: Duration::from_secs(600) },
            model_escalate_after: Duration::from_secs(3600),
        };
        let model = Limited {
            harness: "h".to_owned(),
            kind: LimitKind::ModelUnavailable,
            retry_after: None,
            detail: String::new(),
        };
        let throttle = Throttle::default();
        let waited = |hold: &Hold| (hold.shown.until - Utc::now()).num_seconds();
        let lifted = |throttle: &Throttle| {
            expire_wait(throttle);
            assert!(throttle.lift().is_none());
        };

        let first = throttle.hit(&model, &backoffs);
        assert!(first.tell && !first.escalate, "told on the thread when the hold starts");
        assert_eq!(throttle.outage(), Some("without its model"));
        assert!((58..=60).contains(&waited(&first)), "{first:?}");
        for step in [120, 240, 480, 600, 600] {
            lifted(&throttle);
            let hold = throttle.hit(&model, &backoffs);
            assert!(!hold.tell && !hold.escalate, "told once, not yet lasting");
            assert!((step - 2..=step).contains(&waited(&hold)), "{step}: {hold:?}");
        }

        throttle.0.locked().since = Some(Utc::now() - chrono::Duration::minutes(61));
        lifted(&throttle);
        let lasting = throttle.hit(&model, &backoffs);
        assert!(!lasting.tell && lasting.escalate, "lasting past the limit: escalated");
        lifted(&throttle);
        assert!(!throttle.hit(&model, &backoffs).escalate, "once");
        throttle.unescalated();
        lifted(&throttle);
        assert!(throttle.hit(&model, &backoffs).escalate, "telling failed: again");

        lifted(&throttle);
        throttle.settled();
        let again = throttle.hit(&model, &backoffs);
        assert!(again.tell && !again.escalate, "a message got past it: a new hold, told on its thread again");
    }
}
