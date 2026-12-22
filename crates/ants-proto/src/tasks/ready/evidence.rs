//! Attribute the selected live edges to the records that made their current facts true.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sha2::{Digest as _, Sha256};

use super::{Edge, TaskSet, live_wait, needs_review_wait, review_wait_matches};
use crate::{TaskEvent, TaskId};

/// Which live graph relation the traversal selected between two tasks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitEdgeKind {
    /// The source task declares a blocks dependency on the target.
    Blocks,
    /// The target is an open child that blocks the source task's readiness.
    Child,
    /// The target is a review child answering the source task's current review wait.
    ReviewWait,
    /// The source task waits for the target task to close.
    TaskWait,
    /// The source task waits on the target task's unlanded result pull request.
    ResultPull,
}

/// The records that established one participating edge, with the active wait’s attribution where applicable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitEdgeEvidence {
    pub from: TaskId,
    pub to: TaskId,
    pub kind: WaitEdgeKind,
    /// The later of the two source records’ event times.
    pub at: DateTime<Utc>,
    /// The source task record that established its current side of this edge.
    pub from_revision: u64,
    /// The target task record that established its current side of this edge.
    pub to_revision: u64,
    pub pull_request: Option<String>,
    pub head: Option<String>,
    pub fence: Option<u64>,
}

/// The stable incident and episode identities and their source-derived attribution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitCycleEvidence {
    pub incident_id: String,
    pub episode_id: String,
    pub event_at: DateTime<Utc>,
    /// In canonical path order.
    pub edges: Vec<WaitEdgeEvidence>,
}

/// A representative live cycle from the snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitCycle {
    /// Starts and ends at the lexicographically smallest id string.
    pub path: Vec<TaskId>,
    /// None if a source required to attribute the episode is unknown.
    pub evidence: Option<WaitCycleEvidence>,
}

impl TaskSet {
    /// Attribute each representative live cycle to complete, revision-matched histories, oldest record first.
    /// Return the canonical path even when a participating source is missing or fails to replay to the snapshot.
    pub fn wait_cycle_evidence<'a>(
        &self,
        now: DateTime<Utc>,
        history: impl Fn(&TaskId) -> Option<&'a [(u64, TaskEvent)]>,
    ) -> Vec<WaitCycle> {
        self.wait_cycle_edges(now)
            .into_iter()
            .map(|mut edges| {
                let first = edges.iter().enumerate().min_by_key(|(_, edge)| edge.from.as_str()).unwrap().0;
                edges.rotate_left(first);
                let attributed = edges
                    .iter()
                    .map(|edge| self.edge_evidence(edge, now, history(&edge.from)?, history(&edge.to)?))
                    .collect::<Option<Vec<_>>>();
                let path = Edge::path(edges);
                let evidence = attributed.map(|edges| WaitCycleEvidence::new(&path, edges));
                WaitCycle { path, evidence }
            })
            .collect()
    }

    fn edge_evidence(
        &self,
        edge: &Edge,
        now: DateTime<Utc>,
        from_history: &[(u64, TaskEvent)],
        to_history: &[(u64, TaskEvent)],
    ) -> Option<WaitEdgeEvidence> {
        let from = self.get(&edge.from)?;
        let to = self.get(&edge.to)?;
        let wait = live_wait(from, now);
        let review = to.review.as_ref();
        let result = to.unlanded_result();
        let result_key = result.filter(|_| edge.kind == WaitEdgeKind::ResultPull).map(|url| self.pull_key(url));
        let from_source = from.source_since(from_history, |past| {
            if past.state.is_closed() {
                return false;
            }
            match edge.kind {
                WaitEdgeKind::Blocks => past.blockers().any(|id| id == &edge.to),
                WaitEdgeKind::Child => review.is_none() || !needs_review_wait(past, to),
                WaitEdgeKind::ReviewWait => live_wait(past, now) == wait && needs_review_wait(past, to),
                WaitEdgeKind::TaskWait => live_wait(past, now) == wait,
                WaitEdgeKind::ResultPull => {
                    live_wait(past, now) == wait
                        && past.unlanded_result().is_none_or(|own| Some(self.pull_key(own)) != result_key)
                }
            }
        })?;
        let to_source = to.source_since(to_history, |past| {
            if past.state.is_closed() {
                return false;
            }
            match edge.kind {
                WaitEdgeKind::Blocks | WaitEdgeKind::TaskWait => true,
                WaitEdgeKind::Child => past.parents().contains(&edge.from),
                WaitEdgeKind::ReviewWait => past.review.as_ref().is_some_and(|past_review| {
                    review_wait_matches(wait, past_review, from, self.children(&from.id).filter_map(|id| self.get(id)))
                }),
                WaitEdgeKind::ResultPull => {
                    past.unlanded_result().is_some_and(|url| Some(self.pull_key(url)) == result_key)
                }
            }
        })?;
        let (pull_request, head) = match edge.kind {
            WaitEdgeKind::ResultPull => (result.map(str::to_owned), None),
            WaitEdgeKind::ReviewWait => {
                let review = review?;
                (review.pull_request.clone(), review.head.clone())
            }
            _ => (None, None),
        };
        let fence = match edge.kind {
            WaitEdgeKind::ResultPull | WaitEdgeKind::ReviewWait | WaitEdgeKind::TaskWait => Some(wait?.fence),
            _ => None,
        };
        Some(WaitEdgeEvidence {
            from: from.id.clone(),
            to: to.id.clone(),
            kind: edge.kind,
            at: from_source.1.max(to_source.1),
            from_revision: from_source.0,
            to_revision: to_source.0,
            pull_request,
            head,
            fence,
        })
    }
}

impl WaitCycleEvidence {
    fn new(path: &[TaskId], edges: Vec<WaitEdgeEvidence>) -> Self {
        let chain = path.iter().map(TaskId::as_str).collect::<Vec<_>>().join("->");
        let incident_id = format!("wait_cycle:{chain}");
        let event_at = edges.iter().map(|edge| edge.at).max().expect("a cycle has an edge");
        let mut anchors: Vec<_> = edges
            .iter()
            .map(|edge| {
                (
                    edge.from.as_str(),
                    edge.to.as_str(),
                    edge.kind,
                    edge.at.timestamp_micros(),
                    edge.from_revision,
                    edge.to_revision,
                )
            })
            .collect();
        anchors.sort_unstable();
        let encoded = serde_json::to_vec(&(&incident_id, anchors)).expect("serializable cycle identity");
        let episode_id = Sha256::digest(encoded)[..8].iter().map(|byte| format!("{byte:02x}")).collect();
        Self { incident_id, episode_id, event_at, edges }
    }
}
