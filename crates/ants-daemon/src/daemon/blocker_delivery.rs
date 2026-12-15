//! Keeper intake and acknowledgement for an ant's blocker digest wake.

use ants_proto::{Requester, TaskOp, TaskOutcome, TaskRequest, Uuid};
use anyhow::{Context as _, Result};

use super::{Inbox, Incoming};

#[derive(Debug)]
pub(super) struct BlockerKeeperUnavailable;

impl std::fmt::Display for BlockerKeeperUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the task keeper could not complete blocker digest delivery")
    }
}

impl std::error::Error for BlockerKeeperUnavailable {}

impl Incoming {
    fn blocker_wake(&self) -> Option<&str> {
        let envelope = &self.envelope;
        if self.post.is_some() || envelope.wake_provider() != Some(crate::provider::ANTS) {
            return None;
        }
        envelope.wake_id().filter(|id| id.starts_with("blocker-batch:"))
    }

    pub(super) fn blocker_batch(&self) -> Option<&str> {
        let envelope = &self.envelope;
        let id = self.blocker_wake()?;
        let (recipient, nonce) = id.strip_prefix("blocker-batch:")?.split_once(':')?;
        (recipient == envelope.to.as_str()
            && envelope.id.get_version_num() == 7
            && envelope.thread_id == crate::tasks::leads::digest_thread(&envelope.to)
            && Uuid::parse_str(nonce).is_ok_and(|uuid| uuid.get_version_num() == 7 && uuid.to_string() == nonce))
        .then_some(id)
    }
}

impl Inbox<'_> {
    /// Returns false when a digest cannot run, including a superseded or invalid wake.
    pub(super) async fn take_blocker_batch(&self, incoming: &mut Incoming) -> Result<bool> {
        let Some(batch_id) = incoming.blocker_batch() else {
            return Ok(incoming.blocker_wake().is_none());
        };
        let message_id = incoming.envelope.id;
        match self.blocker_order(TaskOp::TakeBlockerBatch { batch_id: batch_id.to_owned(), message_id }).await? {
            Some(TaskOutcome::BatchAccepted { prompt_text, .. }) => {
                incoming.envelope.text = prompt_text;
                Ok(true)
            }
            None | Some(TaskOutcome::BatchSuperseded) => Ok(false),
            Some(outcome) => {
                tracing::error!(?outcome, "the task keeper returned an unexpected blocker intake outcome");
                Ok(false)
            }
        }
    }

    /// Settle after a successful turn, including when only the stored answer marker remains.
    pub(super) async fn settle_blocker_batch(&self, incoming: &Incoming) -> Result<()> {
        let Some(batch_id) = incoming.blocker_batch() else { return Ok(()) };
        self.end_blocker_batch(TaskOp::SettleBlockerBatch {
            batch_id: batch_id.to_owned(),
            message_id: incoming.envelope.id,
        })
        .await
    }

    /// Release a batch whose wake will be withdrawn or buried.
    pub(super) async fn abandon_blocker_batch(&self, incoming: &Incoming) -> Result<()> {
        let Some(batch_id) = incoming.blocker_batch() else { return Ok(()) };
        self.end_blocker_batch(TaskOp::AbandonBlockerBatch {
            batch_id: batch_id.to_owned(),
            message_id: incoming.envelope.id,
        })
        .await
    }

    async fn end_blocker_batch(&self, op: TaskOp) -> Result<()> {
        if let Some(outcome) = self.blocker_order(op).await?
            && !matches!(outcome, TaskOutcome::LedgerUpdated | TaskOutcome::BatchSuperseded)
        {
            tracing::error!(?outcome, "the task keeper returned an unexpected blocker delivery outcome");
        }
        Ok(())
    }

    /// A missing or refusing keeper ends handling of this wake. Transport and storage errors are retryable.
    async fn blocker_order(&self, op: TaskOp) -> Result<Option<TaskOutcome>> {
        let Some(keeper) = &self.keeping else {
            tracing::warn!("ignoring a blocker wake on a daemon without a task keeper");
            return Ok(None);
        };
        let outcome = keeper
            .ask(&TaskRequest::new(&Requester::Ant(self.ant.clone()), op))
            .await
            .context(BlockerKeeperUnavailable)?
            .context(BlockerKeeperUnavailable)?;
        if let TaskOutcome::Refused { refusal } = outcome {
            tracing::warn!(?refusal, "the task keeper refused a blocker wake operation");
            return Ok(None);
        }
        Ok(Some(outcome))
    }
}
