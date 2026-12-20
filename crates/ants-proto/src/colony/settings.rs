//! The colony's settings ([`ColonySettings`]): what holds for every ant of the colony, one record under
//! [`COLONY_SETTINGS_KEY`] of [`COLONY_SETTINGS_BUCKET`], which humans put by compare-and-set and every ant's daemon
//! reads. Made to hold later colony settings too: a reader takes a field it does not know as an addition, and a field
//! left out stands for its default.

use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::UserId;
#[cfg(doc)]
use crate::{COLONY_SETTINGS_BUCKET, COLONY_SETTINGS_KEY};

/// Whether the task attempts of ants need a trail: the colony's setting ([`ColonySettings::trails`]) and each ant's own
/// `trails` key. An attempt needs one only while every switch says [`TrailRule::Required`], the default; any one saying
/// [`TrailRule::Optional`] exempts it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TrailRule {
    #[default]
    Required,
    Optional,
}

impl TrailRule {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Required => "required",
            Self::Optional => "optional",
        }
    }

    pub fn is_required(self) -> bool {
        self == Self::Required
    }
}

impl fmt::Display for TrailRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TrailRule {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "required" => Ok(Self::Required),
            "optional" => Ok(Self::Optional),
            other => Err(format!("invalid trail rule {other:?}: use required or optional")),
        }
    }
}

/// The colony's settings, under [`COLONY_SETTINGS_KEY`] of [`COLONY_SETTINGS_BUCKET`]: written only by humans, read by
/// every ant's daemon. A bus without the record, or without the bucket, has every setting at its default. Readers
/// should treat unknown fields as additions, not errors.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct ColonySettings {
    /// Whether the task attempts of every ant need a trail: [`TrailRule::Optional`] exempts them all, whatever each
    /// ant's own key says.
    #[serde(default)]
    pub trails: TrailRule,
    /// The ant that navigates every trail run of the colony, choosing where a run goes at its forks, working its
    /// freehand places and deciding the route changes its trail puts to a navigator, in place of each run's conductor;
    /// none, the default, leaves each run to its conductor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub navigator: Option<UserId>,
    /// The human who last changed the record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<UserId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
}

impl ColonySettings {
    /// The record stored as `bytes`.
    pub fn read(bytes: &[u8]) -> Result<Self, serde_json::Error> {
        serde_json::from_slice(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trails_are_required_unless_the_record_says_optional() {
        assert_eq!(ColonySettings::read(b"{}").unwrap().trails, TrailRule::Required);
        let optional = ColonySettings::read(br#"{"trails":"optional","later":1}"#).unwrap();
        assert_eq!(optional.trails, TrailRule::Optional, "an unknown field is an addition");
        assert!(ColonySettings::read(br#"{"trails":"sometimes"}"#).is_err());
        let written = serde_json::to_value(ColonySettings { trails: TrailRule::Optional, ..Default::default() });
        assert_eq!(written.unwrap(), serde_json::json!({"trails": "optional"}));
        let navigated = ColonySettings::read(br#"{"navigator":"lead"}"#).unwrap();
        assert_eq!(navigated.navigator, Some("lead".parse().unwrap()));
        assert_eq!(ColonySettings::read(b"{}").unwrap().navigator, None, "no navigator unless named");
    }

    #[test]
    fn a_trail_rule_parses_as_it_is_written() {
        for rule in [TrailRule::Required, TrailRule::Optional] {
            assert_eq!(rule.as_str().parse::<TrailRule>(), Ok(rule));
        }
        assert!("Required".parse::<TrailRule>().is_err());
    }
}
