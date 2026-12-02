//! An ant's sense log, read and written by the daemon serving the ant ([`AntLog`]).

use std::path::PathBuf;

use ants_proto::{Machine, SenseId, UserId};
use chrono::Utc;
use serde_json::{Value, json};

use super::{
    Anchor, AppendError, Chain, ChainStatus, Event, EventLog, IMPORTED, LogError, Position, RENAMED, Signer, Stored,
    Verdict, Verifier, VerifyError,
};

/// Messages read at once.
const READ_BATCH: usize = 256;
/// How often [`AntLog::append`] tries while other writers keep appending.
pub const APPEND_TRIES: usize = 10;
/// How long a kept [`ChainStatus`] that only its time would change stays unwritten.
pub const STATUS_REFRESH: chrono::TimeDelta = chrono::TimeDelta::minutes(10);

/// A message of the log and the event it holds, verified.
#[derive(Debug, Clone, PartialEq)]
pub struct Checked {
    pub stored: Stored,
    pub event: Event,
}

/// The log of sense identity `sense` of an ant, in `log`: read in order and verified with `verifier` ([`Chain`]), and
/// appended to with events signed by `signer` that chain to the last read. With a home, what it verified is kept there
/// ([`ChainStatus`]), and the furthest event verified before is expected to be found unchanged.
pub struct AntLog<L, S, V> {
    log: L,
    signer: S,
    verifier: V,
    machine: Machine,
    chain: Chain,
    home: Option<PathBuf>,
    /// The status last kept in the home.
    kept: Option<ChainStatus>,
    /// A position resumed from that does not tell the JWT in force nor what fills the log ([`Position::whole`]): the
    /// log is read again from its start up to it before reading on or appending ([`AntLog::recount`]).
    uncounted: Option<Position>,
}

impl<L, S, V> AntLog<L, S, V> {
    pub fn chain(&self) -> &Chain {
        &self.chain
    }
}

impl<L: EventLog, S: Signer, V: Verifier> AntLog<L, S, V> {
    /// The log of `sense`, the identity of `ant`, served on `machine`, its status kept in `home`, the ant's home, if
    /// any. Reads nothing yet: [`AntLog::catch_up`] does.
    pub fn new(
        log: L,
        signer: S,
        verifier: V,
        sense: SenseId,
        ant: UserId,
        machine: Machine,
        home: Option<PathBuf>,
    ) -> Result<Self, LogError> {
        let kept = match &home {
            Some(home) => match super::read_status(home) {
                Ok(kept) => kept,
                Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                    tracing::warn!(home = %home.display(), error = %e, "the sense chain status kept is unreadable");
                    None
                }
                Err(e) => return Err(LogError::integrity(format!("reading the chain status: {e}"))),
            },
            None => None,
        };
        let seen = kept.as_ref().filter(|status| status.sense == sense).and_then(|status| status.seen.clone());
        let chain = Chain::new(sense, ant, seen);
        Ok(Self { log, signer, verifier, machine, chain, home, kept, uncounted: None })
    }

    /// The log of an ant once named `earlier` too, whose events under those names it reads as its own
    /// ([`Chain::with_earlier_names`]).
    #[must_use]
    pub fn with_earlier_names(self, earlier: Vec<UserId>) -> Self {
        Self { chain: self.chain.with_earlier_names(earlier), ..self }
    }

    pub fn log(&self) -> &L {
        &self.log
    }

    pub fn status(&self) -> ChainStatus {
        ChainStatus::of(&self.chain, self.log.incarnation())
    }

    /// Read and verify the messages appended since the last read, up to the log's end, and keep the status: the events
    /// that verified, in order, those breaking the chain left out ([`Chain::broken`]).
    pub async fn catch_up(&mut self) -> Result<Vec<Checked>, LogError> {
        let mut checked = Vec::new();
        while let Some(read) = self.read_next().await? {
            checked.extend(read);
        }
        Ok(checked)
    }

    /// Read and verify the next messages since the last read, a batch at a time: the events that verified, in order,
    /// or none at the log's end, where the status is kept. On failing, the events of the batch verified before are
    /// lost: [`AntLog::resume`] reads them again.
    pub async fn read_next(&mut self) -> Result<Option<Vec<Checked>>, LogError> {
        self.recount().await?;
        let read = self.log.read_after(self.chain.sense(), self.chain.last_sequence(), READ_BATCH).await?;
        if read.is_empty() {
            self.chain.end();
            self.keep_status();
            return Ok(None);
        }
        Ok(Some(self.check_all(read).await?))
    }

    /// Verify `read`, the messages after the last read, in order: the events that verified.
    async fn check_all(&mut self, read: Vec<Stored>) -> Result<Vec<Checked>, LogError> {
        let mut checked = Vec::new();
        for stored in read {
            loop {
                match self.chain.check(&stored, &self.verifier).await.map_err(verifying)? {
                    Verdict::Verified(event) => checked.push(Checked { stored, event }),
                    Verdict::Broken => {}
                    Verdict::Unanchored { index } => {
                        let anchor = self.find_anchor(index).await?;
                        self.chain.anchored(anchor);
                        continue;
                    }
                }
                break;
            }
        }
        Ok(checked)
    }

    /// Read the log again from its start up to the position resumed from, when it did not tell the JWT in force nor
    /// what fills the log ([`AntLog::uncounted`]), verifying each message as any read does but returning none, as what
    /// was built from them has them already. On failing, the position stays to resume from, to read again later.
    async fn recount(&mut self) -> Result<(), LogError> {
        let Some(position) = self.uncounted.take() else { return Ok(()) };
        self.chain.resume(None);
        let recounted = async {
            while self.chain.last_sequence() < position.sequence {
                let read = self.log.read_after(self.chain.sense(), self.chain.last_sequence(), READ_BATCH).await?;
                let read: Vec<Stored> =
                    read.into_iter().filter(|stored| stored.sequence <= position.sequence).collect();
                if read.is_empty() {
                    let message = format!("the log ends before message {}, read before", position.sequence);
                    return Err(LogError::integrity(message));
                }
                self.check_all(read).await?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = recounted {
            self.chain.resume(Some(position.clone()));
            self.uncounted = Some(position);
            return Err(e);
        }
        Ok(())
    }

    /// The first [`Anchor`] past the last read, signed for the bus by the ant, that vouches for the event at `index`.
    async fn find_anchor(&self, index: u64) -> Result<Option<Anchor>, LogError> {
        let sense = self.chain.sense();
        let mut after = self.chain.last_sequence();
        let mut credentials = self.chain.credentials().map(str::to_owned);
        loop {
            let read = self.log.read_after(sense, after, READ_BATCH).await?;
            let Some(last) = read.last() else { return Ok(None) };
            after = last.sequence;
            for stored in &read {
                let Ok(event) = stored.event() else { continue };
                if let Some(named) = &event.credentials {
                    credentials = Some(named.clone());
                }
                if event.kind != IMPORTED || event.sense != *sense || !self.chain.knows(&event.ant) {
                    continue;
                }
                let Ok(anchor) = serde_json::from_value::<Anchor>(event.data.clone()) else { continue };
                if anchor.through.index < index || anchor.through.index >= event.index {
                    continue;
                }
                match self.verifier.verify(&event, credentials.as_deref(), stored.stored_at).await {
                    Ok(()) => return Ok(Some(anchor)),
                    Err(VerifyError::Invalid(_)) => {}
                    Err(e @ VerifyError::Unavailable(_)) => return Err(verifying(e)),
                }
            }
        }
    }

    /// The messages of the log up to the last read, in order, as stored.
    pub async fn messages(&self) -> Result<Vec<Stored>, LogError> {
        let (sense, last) = (self.chain.sense(), self.chain.last_sequence());
        let (mut messages, mut after) = (Vec::new(), 0);
        while after < last {
            let read = self.log.read_after(sense, after, READ_BATCH).await?;
            let Some(read_last) = read.last() else {
                return Err(LogError::integrity(format!("the log ends before message {last}, read before")));
            };
            after = read_last.sequence;
            messages.extend(read.into_iter().filter(|stored| stored.sequence <= last));
        }
        Ok(messages)
    }

    /// Go on reading from `position`, as read before, or with none from the log's start ([`Chain::resume`]). A position
    /// that does not tell the JWT in force nor what fills the log ([`Position::whole`]), as one kept before positions
    /// held them, is gone on from once the log is read again from its start up to it, as the next read or append does
    /// first.
    pub fn resume(&mut self, position: Option<Position>) {
        self.uncounted = position.clone().filter(|position| !position.whole());
        self.chain.resume(position);
    }

    /// Append an event of `kind` holding `data`, after the last event of the log, naming the JWT of the signer's
    /// credentials only when it is not the one in force ([`Chain::credentials`]): on finding another writer appended
    /// since the last read, read what it appended and try again. Returns the event as stored, with the time it was
    /// stored as this writer saw it, and those read on the way.
    pub async fn append(&mut self, kind: &str, data: Value) -> Result<(Checked, Vec<Checked>), LogError> {
        let mut read = Vec::new();
        for _ in 0..APPEND_TRIES {
            match self.try_append(kind, data.clone()).await? {
                Ok(appended) => return Ok((appended, read)),
                Err(missed) => read.extend(missed),
            }
        }
        Err(self.kept_appending())
    }

    /// Append an event of `kind` holding `data`, after the last event of the log, once: on finding another writer
    /// appended since the last read, read what it appended and return it instead, for the caller to decide again. When
    /// the log's events are of an earlier name of the ant, it appends the ant's rename ([`RENAMED`]) instead and returns
    /// that as read, for the caller to decide again.
    pub async fn try_append(&mut self, kind: &str, data: Value) -> Result<Result<Checked, Vec<Checked>>, LogError> {
        self.recount().await?;
        if let Some(from) = self.chain.named().filter(|named| *named != self.chain.ant()) {
            let renamed = json!({ "from": from });
            return Ok(Err(match self.append_once(RENAMED, renamed).await? {
                Ok(renamed) => vec![renamed],
                Err(missed) => missed,
            }));
        }
        self.append_once(kind, data).await
    }

    async fn append_once(&mut self, kind: &str, data: Value) -> Result<Result<Checked, Vec<Checked>>, LogError> {
        let tip = self.chain.tip();
        let mut event = Event {
            sense: self.chain.sense().clone(),
            index: tip.map_or(1, |tip| tip.index + 1),
            prev: tip.map(|tip| tip.sha256.clone()),
            at: Utc::now(),
            ant: self.chain.ant().clone(),
            machine: self.machine.clone(),
            kind: kind.to_owned(),
            data,
            credentials: None,
            signature: None,
        };
        if let Some(signature) =
            self.signer.sign(&event.signed()).map_err(|e| LogError::refused(format!("signing: {e}")))?
        {
            let named = self.chain.credentials() != Some(signature.credentials.as_str());
            event.credentials = named.then_some(signature.credentials);
            event.signature = Some(signature.signature);
        }
        let payload = serde_json::to_vec(&event).map_err(|e| LogError::refused(e.to_string()))?;
        match self.log.append(self.chain.sense(), payload.clone(), self.chain.last_sequence()).await {
            Ok(sequence) => {
                let stored = Stored { sequence, stored_at: Utc::now(), payload };
                self.chain.appended(&stored, &event);
                self.keep_status();
                Ok(Ok(Checked { stored, event }))
            }
            Err(AppendError::Conflict { .. }) => Ok(Err(self.catch_up().await?)),
            Err(AppendError::Failed(e)) => Err(e),
        }
    }

    fn kept_appending(&self) -> LogError {
        LogError::refused(format!("other writers kept appending to sense identity {}", self.chain.sense()))
    }

    /// Keep the status in the home, written in the background, unless only its time changed since it was kept, less
    /// than [`STATUS_REFRESH`] ago: every call to sense reads the log to its end.
    fn keep_status(&mut self) {
        let Some(home) = &self.home else { return };
        let status = self.status();
        if let Some(kept) = &self.kept
            && (ChainStatus { checked_at: status.checked_at, ..kept.clone() }) == status
            && status.checked_at - kept.checked_at < STATUS_REFRESH
        {
            return;
        }
        super::status::keep_status(home, status.clone());
        self.kept = Some(status);
    }
}

fn verifying(e: VerifyError) -> LogError {
    match e {
        VerifyError::Invalid(e) | VerifyError::Unavailable(e) => LogError::integrity(format!("verifying: {e}")),
    }
}
