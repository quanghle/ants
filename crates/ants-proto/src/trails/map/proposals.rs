//! The paving and pruning proposals of an ant's dreams on the map ([`MapProposals`]), as humans see them: its last
//! dream's findings on the map still open, unanswered or deferred, and those on trails humans saved that it proposed to
//! humans, as the colony's navigator, kept while they rest on the same ground. The ant's daemon puts them in
//! [`TRAIL_MAP_BUCKET`] under the ant's own key as they change ([`MapProposals::key`]); `ants trail map` lists those
//! touching the places it shows. Only the ant that dreamed answers them; humans act on them with their own commands.

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[cfg(doc)]
use crate::TRAIL_MAP_BUCKET;
use crate::{Error, Place, UserId, trail_map_proposals_key};

/// Most proposals an ant's [`MapProposals`] hold.
pub const MAX_MAP_PROPOSALS: usize = 20;
/// Most places a proposal names.
pub const MAX_PROPOSAL_PLACES: usize = 20;
/// Most characters of a proposal's summary and of its reason.
pub const MAX_PROPOSAL_TEXT: usize = 500;

/// What a proposal on the map asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProposalKind {
    /// Script a freehand place, or code a route as a scripted trail.
    Pave,
    /// Merge two places alike.
    MergePlaces,
    /// Drop places no run enters, or edges fading out of the map.
    UnusedPlaces,
}

impl ProposalKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pave => "pave",
            Self::MergePlaces => "merge_places",
            Self::UnusedPlaces => "unused_places",
        }
    }
}

impl fmt::Display for ProposalKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Where a proposal stands with the ant that dreamed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProposalState {
    /// Offered by its last dream, not answered yet.
    Open,
    /// Deferred by the ant, offered again by its next dream.
    Deferred,
    /// On a trail a human saved, which only humans change: the ant, the colony's navigator, applied it by proposing it
    /// to humans, its reason saying how.
    Proposed,
}

impl ProposalState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Deferred => "deferred",
            Self::Proposed => "proposed",
        }
    }
}

impl fmt::Display for ProposalState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A finding of an ant's dream on the map, as humans see it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MapProposal {
    /// The finding's id, `<dream>.<n>`, which the ant answers it by.
    pub finding: String,
    pub kind: ProposalKind,
    /// The places it touches.
    pub places: Vec<Place>,
    /// What it proposes, in a line.
    pub summary: String,
    pub state: ProposalState,
    /// The ant's reason when it deferred or proposed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// When it was offered, or proposed to humans.
    pub since: DateTime<Utc>,
    /// Whether it is on a trail a human saved, offered to the colony's navigator: only humans change that trail.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub humans: bool,
}

impl MapProposal {
    /// Whether it touches `place`.
    pub fn touches(&self, place: &Place) -> bool {
        self.places.contains(place)
    }

    fn check(&self) -> Result<(), Error> {
        let number = |n: &str| n.parse::<u64>().is_ok_and(|_| n.bytes().all(|b| b.is_ascii_digit()));
        if !self.finding.split_once('.').is_some_and(|(dream, n)| number(dream) && number(n)) {
            return Err(Error::InvalidMapRecord(format!("{:?} is no finding's id", self.finding)));
        }
        if self.places.len() > MAX_PROPOSAL_PLACES {
            return Err(Error::InvalidMapRecord(format!("a proposal names at most {MAX_PROPOSAL_PLACES} places")));
        }
        let long = |text: &str| text.chars().count() > MAX_PROPOSAL_TEXT;
        if long(&self.summary) || self.reason.as_deref().is_some_and(long) {
            return Err(Error::InvalidMapRecord(format!(
                "a proposal's summary and reason have at most {MAX_PROPOSAL_TEXT} characters"
            )));
        }
        Ok(())
    }
}

/// The proposals on the map of an ant's dreams in [`TRAIL_MAP_BUCKET`], under [`MapProposals::key`]: put anew by its
/// daemon as they change, an empty list once none is left.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MapProposals {
    pub ant: UserId,
    /// The number of the ant's last dream.
    pub dream: u64,
    /// When they were put.
    pub at: DateTime<Utc>,
    pub proposals: Vec<MapProposal>,
}

impl MapProposals {
    /// Its key in [`TRAIL_MAP_BUCKET`] ([`trail_map_proposals_key`]).
    pub fn key(&self) -> String {
        trail_map_proposals_key(&self.ant)
    }

    /// Check that it is stored under its own key, with at most [`MAX_MAP_PROPOSALS`] proposals, each within its bounds.
    pub fn check_key(&self, key: &str) -> Result<(), Error> {
        if key != self.key() {
            return Err(Error::ForeignMapRecord { key: self.key(), at: key.to_owned() });
        }
        self.check()
    }

    /// Check its bounds: at most [`MAX_MAP_PROPOSALS`] proposals, each naming a finding by its id, at most
    /// [`MAX_PROPOSAL_PLACES`] places and texts of at most [`MAX_PROPOSAL_TEXT`] characters.
    pub fn check(&self) -> Result<(), Error> {
        if self.proposals.len() > MAX_MAP_PROPOSALS {
            return Err(Error::InvalidMapRecord(format!("an ant has at most {MAX_MAP_PROPOSALS} proposals")));
        }
        self.proposals.iter().try_for_each(MapProposal::check)
    }
}
