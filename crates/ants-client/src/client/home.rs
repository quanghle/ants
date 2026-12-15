//! Read-only inputs for a web device's implementation of [`crate::home::Source`].

use ants_proto::{
    AssistantRecord, DEVICES_BUCKET, Reminders, THREADS_BUCKET, ThreadDone, ThreadId, ThreadMarks, UserId,
    assistant_grant_key, assistant_record_key, assisted_marks_key, assisted_reminders_key, done_key, marks_key,
    reminders_key, revoked_device_key,
};
use chrono::{DateTime, Utc};
use serde::de::DeserializeOwned;

use super::{Client, Error, requests};

impl Client {
    async fn home_entry<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, Error> {
        const WHAT: &str = "reading thread state for home";
        if !self.capabilities().home_read {
            return Err(Error::invalid(WHAT, "renew web credentials to read home counts"));
        }
        let get = requests::kv_get(self.domain(), THREADS_BUCKET, key);
        let answer = self.request(WHAT, get).await?;
        requests::kv_entry(WHAT, answer)?
            .value
            .map(|bytes| serde_json::from_slice(&bytes).map_err(|e| Error::malformed(WHAT, e)))
            .transpose()
    }

    // Routing falls back to the messenger on any grant read failure. Home must distinguish an unavailable
    // verification from a confirmed absence, or a partial count can look complete.
    async fn home_assistant(&self) -> Result<Option<UserId>, Error> {
        const WHAT: &str = "verifying the assistant for home";
        let human = &self.session.human;
        let answer = self.request(WHAT, requests::grant_get(self.domain(), human)).await?;
        let value = requests::kv_entry(WHAT, answer)?.value;
        let Some(account) = self.session.account.as_deref() else {
            return match value {
                Some(_) => Err(Error::invalid(WHAT, "missing account for grant verification")),
                None => Ok(None),
            };
        };
        let now = Utc::now();
        let assistant = self
            .home_grants
            .borrow_mut()
            .apply(&assistant_grant_key(human), value.as_deref(), account, now)
            .and_then(|applied| applied.after);
        let Some(assistant) = assistant else { return Ok(None) };
        let get = |key: String| self.request(WHAT, requests::kv_get(self.domain(), DEVICES_BUCKET, &key));
        let answer = get(assistant_record_key(&assistant)).await?;
        let Some(value) = requests::kv_entry(WHAT, answer)?.value else { return Ok(None) };
        let Ok(record) = serde_json::from_slice::<AssistantRecord>(&value) else { return Ok(None) };
        let timestamp = u64::try_from(now.timestamp()).unwrap_or_default();
        let Ok(user) = record.verify(&assistant, [account], timestamp) else { return Ok(None) };
        if user.assistant_of().as_ref() != Some(human) {
            return Ok(None);
        }
        let answer = get(revoked_device_key(&user.public_key)).await?;
        Ok(requests::kv_entry(WHAT, answer)?.value.is_none().then_some(assistant))
    }

    /// The human's pins and archives, including marks from the currently designated assistant.
    pub async fn thread_marks(&self) -> Result<ThreadMarks, Error> {
        let human = &self.session.human;
        let marks: ThreadMarks = self.home_entry(&marks_key(human)).await?.unwrap_or_default();
        let Some(assistant) = self.home_assistant().await? else { return Ok(marks) };
        let assisted = self.home_entry(&assisted_marks_key(human, &assistant)).await?.unwrap_or_default();
        if self.home_grants.borrow().designated(human) == Some(&assistant) {
            return Ok(marks.with_assisted(&assisted));
        }
        Ok(marks)
    }

    /// The human's reminders and snoozes for [`crate::home::Source::reminders`]. Only snoozes count from
    /// the currently designated assistant.
    pub async fn reminders(&self, now: DateTime<Utc>) -> Result<Reminders, Error> {
        let human = &self.session.human;
        let mut reminders: Reminders = self.home_entry(&reminders_key(human)).await?.unwrap_or_default();
        let Some(assistant) = self.home_assistant().await? else { return Ok(reminders) };
        let assisted: Reminders =
            self.home_entry(&assisted_reminders_key(human, &assistant)).await?.unwrap_or_default();
        if self.home_grants.borrow().designated(human) == Some(&assistant) {
            reminders.snoozed = reminders.snoozed.with_assisted(&assisted.snoozed, now);
        }
        Ok(reminders)
    }

    /// Current done state. Compare with [`crate::facts::Fact::last_reopening`] using [`ThreadDone::holds`] for
    /// [`crate::home::Source::done`].
    pub async fn thread_done(&self, thread: &ThreadId) -> Result<Option<ThreadDone>, Error> {
        let done: Option<ThreadDone> = self.home_entry(&done_key(thread)).await?;
        Ok(done.filter(|d| d.thread_id == *thread))
    }
}
