//! What the task log stores of milestones and focus (`docs/design/milestones.md` §2.2, §2.3): each message of a
//! milestone's key ([`MilestoneRecord`]) and of the focus key ([`FocusRecord`]) holds its change beside the state it
//! left, so a reader takes a key's last message alone. A change that leaves other keys to change records them as
//! pending on the milestone ([`Pending`]) in the same message, and the keeper settles them, each once, before it
//! answers or decides anything else ([`super::MilestoneChange::Settled`]).

use serde::{Deserialize, Serialize};

use super::state::{FocusTable, Milestone};
use super::{FocusEvent, MilestoneEvent, MilestoneId};
use crate::{BoardPrefix, TaskDraft, TaskId, TaskRefusal};

/// A message of a milestone's key ([`MilestoneId::key`]): its change, the milestone as it left it, and what changes of
/// other keys are still to make.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct MilestoneRecord {
    pub event: MilestoneEvent,
    pub milestone: Milestone,
    /// What the changes of this milestone left to do on other keys, oldest first, until settled.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending: Vec<Pending>,
}

/// A message of [`super::FOCUS_KEY`]: its change and every board's focus as it left it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FocusRecord {
    pub event: FocusEvent,
    pub table: FocusTable,
}

/// Changes of other keys the milestone's record at `origin_seq` left to make: settled together, once each.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Pending {
    pub origin_seq: u64,
    pub ops: Vec<PendingOp>,
}

/// One change of another key a milestone's change leaves to make.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum PendingOp {
    /// Focus `boards` on the milestone, each of them that focuses on none then.
    AutoFocus { boards: Vec<BoardPrefix> },
    /// Leave `boards` focused on none, each of them that focuses on the milestone then.
    ClearFocus { boards: Vec<BoardPrefix> },
    /// Record `tasks` arriving in milestone `to`, carried over by the record at the origin.
    CarryIn { to: MilestoneId, tasks: Vec<TaskId> },
    /// Create these follow-up tasks, each under the id allotted it before the origin was stored, so no other task
    /// takes it and a retry creates none twice.
    CreateFollowUps {
        follow_ups: Vec<FollowUpSpec>,
        /// The late merge whose resolution asked for them; none for a removal's.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        late_merge: Option<LateMergeRef>,
    },
}

/// A follow-up task to create under `id`, allotted before the origin was stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct FollowUpSpec {
    pub id: TaskId,
    pub draft: TaskDraft,
}

/// A follow-up task a milestone change asked for that the keeper could not create, and why: left for repair or a
/// human to make.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SkippedFollowUp {
    pub id: TaskId,
    pub refusal: TaskRefusal,
}

/// What a close as a duplicate leaves to change on other keys (`docs/design/milestones.md` §2.3, close as duplicate):
/// planned before the close was stored ([`crate::plan_duplicate_close`]), carried by the close's event and by the
/// duplicate ([`crate::Task::pending_duplicate`]) until the keeper records them settled
/// ([`crate::TaskChange::DuplicateSettled`]), each made once, in order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct PendingDuplicate {
    /// The original the duplicate's dependents and milestone follow.
    pub original: TaskId,
    /// The sequence of the close: the pending changes of all keys are made in the order of the changes leaving them.
    pub close_seq: u64,
    /// The changes of the duplicate's dependents and open parents, each moving a dependency on it onto the original.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub moves: Vec<DuplicateMove>,
    /// The change of the duplicate's milestone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub milestone: Option<DuplicateMilestoneMove>,
}

/// A change of task `task` a close as a duplicate leaves to make.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DuplicateMove {
    pub task: TaskId,
    pub change: crate::TaskChange,
}

/// The change of milestone `milestone` a close as a duplicate leaves to make, planned on its record at `read_seq`: made
/// only while the milestone is still as it was.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct DuplicateMilestoneMove {
    pub milestone: MilestoneId,
    pub read_seq: u64,
    pub change: super::MilestoneChange,
}

/// A change a close as a duplicate left to make that the log refused when the keeper came to make it, and why: not
/// made, left for repair or a human.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct SkippedMove {
    pub of: MovedKey,
    pub refusal: TaskRefusal,
}

/// The key a change of a close as a duplicate is of.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MovedKey {
    Task(TaskId),
    Milestone(MilestoneId),
}

/// The exposure of a removed task whose late merge a resolution decided.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct LateMergeRef {
    pub task: TaskId,
    pub removal_seq: u64,
}

impl MilestoneRecord {
    /// The record `value` holds, of milestone `milestone`'s key at stream sequence `seq`: the milestone's
    /// [`Milestone::last_seq`] is settled to it, as a writer cannot know the sequence its message gets.
    pub fn read(value: &[u8], milestone: &MilestoneId, seq: u64) -> Result<Self, String> {
        let mut record: Self = serde_json::from_slice(value).map_err(|e| e.to_string())?;
        if record.event.milestone != *milestone || record.milestone.id != *milestone {
            return Err(format!("a record of {} on the key of {milestone}", record.milestone.id));
        }
        record.milestone.last_seq = seq;
        Ok(record)
    }
}

impl FocusRecord {
    /// The record `value` holds at stream sequence `seq`, its table's [`FocusTable::last_seq`] settled to it.
    pub fn read(value: &[u8], seq: u64) -> Result<Self, String> {
        let mut record: Self = serde_json::from_slice(value).map_err(|e| e.to_string())?;
        record.table.last_seq = seq;
        Ok(record)
    }
}
