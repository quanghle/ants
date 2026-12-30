//! A human's reads and writes over an [`Api`], as `ants ask`, `ants inbox` and `ants chat` make them with
//! async-nats: the stream read back window by window ([`Client::reader`]), a message sent with its thread's owner
//! recorded first and stored once the stream acks it ([`Client::send`]), the human's read marker moved by
//! compare-and-set ([`Client::mark_read`]), and what is heard live ([`Client::status`], [`Client::inbox`]); beside
//! them the colony as it is now ([`Client::colony`]), a device's presence ([`Client::present`]), the teams
//! ([`teams`]), an ant's memories as any human reads them ([`Client::memories`]) and what the keeper computes of the
//! tasks, milestones among them ([`milestones`]).
//!
//! This is what a binding wraps, for a browser or another platform: [`Client`], [`Reader`] and the feeds carry no
//! lifetime or type parameter, and what their calls take and return are owned values that serialize.
//!
//! Unlike the CLI behind a leaf node, a client here speaks to the server holding the stream: a send the stream does
//! not ack fails, with no outbox to keep it.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::Duration;

use ants_proto::forge::{ForgeEvent, ForgeSubject};
use ants_proto::{
    ACCOUNT_HOLDER_KEY, AccountHolder, AntIdentity, AssistantGrant, AvatarRequest, ColonyEntry, DeviceId, Envelope,
    Following, Grants, JsDomain, MACHINES_BUCKET, MemoriesOutcome, MemoriesRequest, Move, Presence, ReadMarker,
    StatusEvent, ThreadId, UserId, Uuid, subject,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::api::{Api, Bus, Connect, Message, Subscription};
use crate::device::Capabilities;
use crate::entry::Entry;
use crate::error::{Error, ErrorKind};
use crate::inbox;
use crate::parser::Parser;
use crate::requests::{self, Ack, Got, Position, REQUEST_WAIT};
use crate::sending::{self, Recipient, Send};

/// Who a client acts as, and where.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Session {
    /// The human: the name its credentials carry, or `human` on a server without authentication.
    pub human: UserId,
    /// The JetStream domain of the hub, if it has one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<JsDomain>,
    /// The account that issued the human's credentials (`A...`), by which the grant of its assistant is verified; none
    /// on a server without authentication, where no grant counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
    /// The name the connection tells the server.
    pub name: String,
    /// What its credentials let it do ([`Client::capabilities`]).
    pub capabilities: Capabilities,
    /// Whether it is a web device's: its reads of what the keeper computes go on the web device's subjects, else on
    /// the human CLI's ([`ants_proto::TaskReadRoute`]).
    #[serde(default)]
    pub web: bool,
}

/// Which of the stream's messages a [`Reader`] reads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Scope {
    /// The inbox messages, every user's: what the threads with ants are made of.
    #[default]
    Inboxes,
    /// Every message of ants', as `ants thread` reads them.
    Everything,
}

impl Scope {
    fn filter(self) -> &'static str {
        match self {
            Self::Inboxes => subject::ALL_INBOXES,
            Self::Everything => subject::ALL,
        }
    }
}

/// The part of the stream a [`Reader`] reads, oldest first.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    #[serde(default)]
    pub scope: Scope,
    /// From the message at this sequence on, as a read going on where another stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_seq: Option<u64>,
    /// Else from the first message stored then or later; without either, from the first message kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub since: Option<DateTime<Utc>>,
    /// Up to the message at this sequence, as a read of what came before a window already read; without it, up to
    /// the last message stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until_seq: Option<u64>,
    /// Up to the last message stored at this time or before; the read ends at the first stored later.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until: Option<DateTime<Utc>>,
    /// Only the entries of this thread: the window is still read in full, so bound it ([`Client::thread_reader`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread: Option<ThreadId>,
}

/// What one batched get of a [`Reader`] found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Page {
    /// The entries of the messages read, in stream order.
    pub entries: Vec<Entry>,
    /// How many stored messages were skipped for parsing as no message of ants', an inbox message that is no
    /// [`Envelope`] among them.
    pub skipped: u64,
    /// How many stored messages were refused as ones a stream relayed ([`crate::relayed`]).
    pub relayed: u64,
    /// The sequence the next page starts at, which a later [`Window::from_seq`] reads on from.
    pub next_seq: u64,
    /// Whether the window is read to its end.
    pub done: bool,
}

/// The human's read marker with the revision of its entry, 0 when there is none.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Marked {
    pub marker: ReadMarker,
    pub revision: u64,
}

/// The messages to mark read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkRead {
    /// Their stream sequences.
    pub seqs: Vec<u64>,
    /// The sequence the client read the human's inbox from, and the sequences, in order, of every message to the
    /// human stored from there on: with them the marker moves past the read messages that follow it
    /// ([`inbox::mark_read`]). Without them each message read keeps an entry of its own in the marker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inbox: Vec<u64>,
}

/// A message sent: stored, as the stream acked it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sent {
    pub envelope: Envelope,
    /// Who got it, when the message named no one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unaddressed: Option<Recipient>,
    pub ack: Ack,
    /// Why the thread's owner was not recorded, if it was not: the message went out all the same, and ants' messages
    /// on its thread name no owner.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_unrecorded: Option<String>,
}

/// A human's client on an API. Cloning it shares the API.
#[derive(Clone)]
pub struct Client {
    transport: Rc<dyn Api>,
    session: Rc<Session>,
    home_grants: Rc<RefCell<Grants>>,
}

impl Client {
    pub fn new(transport: Rc<dyn Api>, session: Session) -> Self {
        Self { transport, session: Rc::new(session), home_grants: Rc::default() }
    }

    pub fn session(&self) -> &Session {
        &self.session
    }

    /// What the human's credentials let the client do, which views a client offers: all of it on a server without
    /// authentication.
    pub fn capabilities(&self) -> Capabilities {
        self.session.capabilities
    }

    fn http(&self) -> bool {
        self.transport.http()
    }

    fn route(&self, what: &str, tail: &str) -> Result<String, Error> {
        let colony =
            self.session.account.as_deref().ok_or_else(|| Error::invalid(what, "HTTP requires a colony account"))?;
        Ok(format!("/v1/colonies/{}/{tail}", ants_proto::api::encode_query(colony)))
    }

    async fn public<T: serde::de::DeserializeOwned>(
        &self,
        what: &str,
        method: &str,
        tail: &str,
        body: Option<&impl Serialize>,
        id: Option<&str>,
    ) -> Result<Option<T>, Error> {
        self.public_mode(what, method, tail, body, id, false).await
    }

    async fn public_mode<T: serde::de::DeserializeOwned>(
        &self,
        what: &str,
        method: &str,
        tail: &str,
        body: Option<&impl Serialize>,
        id: Option<&str>,
        required: bool,
    ) -> Result<Option<T>, Error> {
        let path = self.route(what, tail)?;
        let body = body.map(serde_json::to_vec).transpose().map_err(|e| Error::invalid(what, e))?.unwrap_or_default();
        let mut request = crate::api::HttpRequest::new(method, path, body);
        if let Some(id) = id {
            request = request.header("Idempotency-Key", id.to_owned());
        }
        let answer = if required {
            crate::api::http_json_required(&*self.transport, request).await
        } else {
            crate::api::http_json(&*self.transport, request).await
        };
        let Some(value) = answer.map_err(|e| Error::api(what, e))? else {
            return Ok(None);
        };
        serde_json::from_value(value).map(Some).map_err(|e| Error::malformed(what, e))
    }

    async fn public_page<T: serde::de::DeserializeOwned>(&self, what: &str, tail: &str) -> Result<Vec<T>, Error> {
        self.public_page_mode(what, tail, false).await
    }

    async fn public_page_mode<T: serde::de::DeserializeOwned>(
        &self,
        what: &str,
        tail: &str,
        required: bool,
    ) -> Result<Vec<T>, Error> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = BTreeSet::new();
        loop {
            let route = if let Some(cursor) = cursor.as_ref() {
                format!(
                    "{tail}{}cursor={}",
                    if tail.contains('?') { "&" } else { "?" },
                    ants_proto::api::encode_query(cursor)
                )
            } else {
                tail.to_owned()
            };
            let page: Option<ants_proto::api::Page<T>> =
                self.public_mode(what, "GET", &route, None::<&()>, None, required).await?;
            let Some(page) = page else {
                return Err(Error::invalid(what, "service route not found"));
            };
            all.extend(page.items);
            if page.next_cursor.as_ref().is_some_and(|next| !seen.insert(next.clone())) {
                return Err(Error::invalid(what, "service returned a repeated page cursor"));
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        Ok(all)
    }

    /// Connect under the reply subjects of the human, the only ones its rights let it hear answers on.
    pub async fn connect(&self) -> Result<(), Error> {
        if self.http() {
            return Ok(());
        }
        let Session { name, human, .. } = &*self.session;
        let options = Connect { name: name.clone(), inbox_prefix: ants_proto::inbox_prefix(human) };
        Bus(&*self.transport).connect(options).await.map_err(|e| Error::api("connecting", e))
    }

    fn domain(&self) -> Option<&JsDomain> {
        self.session.domain.as_ref()
    }

    async fn request(&self, what: &str, message: Message) -> Result<Message, Error> {
        Bus(&*self.transport).request(message, REQUEST_WAIT).await.map_err(|e| Error::api(what, e))
    }

    async fn subscribe(&self, what: &str, subject: String) -> Result<Box<dyn Subscription>, Error> {
        Bus(&*self.transport).subscribe(subject).await.map_err(|e| Error::api(what, e))
    }

    /// A reader of `window`, which reads nothing until asked for a page ([`Reader::next`]).
    pub fn reader(&self, window: Window) -> Reader {
        let at = match (window.from_seq, window.since) {
            (Some(seq), _) => Position::from_seq(seq),
            (None, Some(since)) => Position::since(since),
            (None, None) => Position::all(),
        };
        Reader {
            client: self.clone(),
            parser: Parser::default(),
            filter: window.scope.filter(),
            at,
            until: window.until_seq,
            until_at: window.until,
            thread: window.thread,
            replies: None,
            done: false,
        }
    }

    /// The human's read marker as stored now; none when absent, an error when the stored value does not parse.
    pub async fn marker(&self) -> Result<Marked, Error> {
        const WHAT: &str = "reading the read marker";
        let answer = self.request(WHAT, requests::marker_get(self.domain(), &self.session.human)).await?;
        let entry = requests::kv_entry(WHAT, answer)?;
        let marker = match entry.value {
            Some(value) => inbox::marker_of(&value).map_err(|e| Error::malformed(WHAT, e))?,
            None => ReadMarker::default(),
        };
        Ok(Marked { marker, revision: entry.revision })
    }

    /// Mark the messages of `read` read on all the human's devices, on top of whatever other devices marked
    /// meanwhile.
    pub async fn mark_read(&self, read: MarkRead) -> Result<Marked, Error> {
        let MarkRead { seqs, start, inbox } = read;
        self.change("marking read", &seqs, |marker| inbox::mark_read(marker, &seqs, start, &inbox)).await
    }

    /// Mark the messages at `seqs` unread again on all the human's devices.
    pub async fn mark_unread(&self, seqs: Vec<u64>) -> Result<Marked, Error> {
        self.change("marking unread", &seqs, |marker| inbox::mark_unread(marker, &seqs)).await
    }

    /// Change the marker with `change` for `seqs` by compare-and-set, trying again while other devices move it first.
    async fn change(&self, what: &str, seqs: &[u64], change: impl Fn(&mut ReadMarker)) -> Result<Marked, Error> {
        if seqs.is_empty() {
            return self.marker().await;
        }
        for _ in 0..inbox::CONFLICTS {
            let Marked { mut marker, revision } = self.marker().await?;
            change(&mut marker);
            let put = requests::marker_put(self.domain(), &self.session.human, &marker, revision);
            let answer = self.request(what, put).await?;
            if let Some(revision) = requests::kv_updated(what, &answer)? {
                return Ok(Marked { marker, revision });
            }
        }
        Err(Error::new(what, ErrorKind::Conflict))
    }

    /// The human's assistant while the grant naming it stands, read and verified now; none without an account to
    /// verify it by, without a grant, or with one that cannot be read or does not verify.
    pub async fn assistant(&self) -> Option<UserId> {
        const WHAT: &str = "reading the assistant grant";
        if self.http() {
            return self.assistant_checked().await.ok().flatten();
        }
        let Session { human, account, .. } = &*self.session;
        let account = account.as_deref()?;
        let answer = self.request(WHAT, requests::grant_get(self.domain(), human)).await.ok()?;
        let value = requests::kv_entry(WHAT, answer).ok()?.value?;
        let grant = serde_json::from_slice::<AssistantGrant>(&value).ok()?;
        sending::designated(&grant, account, human, Utc::now()).ok()?
    }

    /// The HTTP assistant lookup; an unsuccessful read is not evidence that no assistant exists.
    pub async fn assistant_checked(&self) -> Result<Option<UserId>, Error> {
        let what = "reading the assistant grant";
        let home: Option<ants_proto::api::Home> =
            self.public(what, "GET", &format!("home/{}", self.session.human), None::<&()>, None).await?;
        match home.map(|home| home.basis) {
            Some(ants_proto::api::AssistantBasis::Included { ant, .. }) => {
                Ok(Some(ant.parse().map_err(|e| Error::invalid(what, e))?))
            }
            Some(ants_proto::api::AssistantBasis::Unavailable) => {
                Err(Error::invalid(what, "assistant authority is unavailable"))
            }
            _ => Ok(None),
        }
    }

    /// Send `send` as `ants ask` does: to whom it names, else to the human's assistant while its grant stands, else
    /// to the messenger; the human recorded as the thread's owner for the recipient first; then the envelope
    /// published under its id. Resolves once the stream acked it.
    pub async fn send(&self, send: Send) -> Result<Sent, Error> {
        self.send_with_attachments(send, Vec::new()).await
    }

    /// Send with references whose bytes are stored before publishing the envelope on the public API.
    pub async fn send_with_attachments(
        &self,
        send: Send,
        attachments: Vec<(ants_proto::Attachment, Vec<u8>)>,
    ) -> Result<Sent, Error> {
        const WHAT: &str = "sending the message";
        let me = &self.session.human;
        let (to, unaddressed) = match send.to.clone() {
            Some(to) => (to, None),
            None => {
                let assistant = if self.http() { self.assistant_checked().await? } else { self.assistant().await };
                let recipient = sending::unaddressed(me, assistant);
                (recipient.to.clone(), Some(recipient))
            }
        };
        let mut envelope = sending::compose(me, to, send)?;
        if self.http() {
            envelope.attachments = attachments.iter().map(|(attachment, _)| attachment.clone()).collect();
            let stored = self.http_send_envelope(envelope, attachments).await?;
            return Ok(Sent {
                envelope: stored,
                unaddressed,
                ack: Ack { seq: 0, stream: String::new(), domain: None, duplicate: false },
                owner_unrecorded: None,
            });
        }
        let message = requests::publish(&envelope)?;
        let owner_unrecorded = self.record_owner(&envelope).await.err().map(|e| e.to_string());
        let ack = requests::stored(WHAT, &self.request(WHAT, message).await?)?;
        Ok(Sent { envelope, unaddressed, ack, owner_unrecorded })
    }

    /// Store attachment bytes before publishing a prepared envelope, preserving its ID across retries.
    pub async fn http_send_envelope(
        &self,
        envelope: Envelope,
        attachments: Vec<(ants_proto::Attachment, Vec<u8>)>,
    ) -> Result<Envelope, Error> {
        const WHAT: &str = "sending the message";
        for (attachment, bytes) in attachments {
            self.http_attachment(&envelope.attachment_handle(attachment.id), &attachment, bytes).await?;
        }
        let id = envelope.id.to_string();
        let answer: Option<ants_proto::api::Message> = self
            .public(
                WHAT,
                "POST",
                "messages",
                Some(&ants_proto::api::WritableMessage::Envelope(Box::new(envelope))),
                Some(&id),
            )
            .await?;
        let Some(ants_proto::api::Message::Envelope(stored)) = answer else {
            return Err(Error::malformed(WHAT, "missing stored envelope"));
        };
        Ok(*stored)
    }

    async fn record_owner(&self, envelope: &Envelope) -> Result<(), Error> {
        const WHAT: &str = "recording the thread's owner";
        let Some(owner) = &envelope.owner else { return Ok(()) };
        let record = requests::owner_record(self.domain(), &envelope.thread_id, &envelope.to, owner);
        requests::owner_recorded(&self.request(WHAT, record).await?)
    }

    /// The colony as it is now: the entry of each ant served, by name, read by a batched direct get of the last of
    /// each. Entries that do not parse are passed over.
    pub async fn colony(&self) -> Result<Vec<ColonyEntry>, Error> {
        const WHAT: &str = "reading the colony";
        if self.http() {
            return self.public_page(WHAT, "ants").await;
        }
        let reply = format!("{}.{}", ants_proto::inbox_prefix(&self.session.human), Uuid::now_v7().simple());
        let mut answers = self.subscribe(WHAT, reply.clone()).await?;
        let get = requests::colony_get(self.domain(), reply);
        Bus(&*self.transport).publish(get).await.map_err(|e| Error::api(WHAT, e))?;
        let mut entries = Vec::new();
        loop {
            let answer = answers.next(Some(REQUEST_WAIT)).await.map_err(|e| Error::api(WHAT, e))?;
            match requests::batch_answer(answer)? {
                Got::Stored(stored) => entries.extend(requests::colony_entry(&stored)),
                Got::Relayed(_) => {}
                Got::End { .. } | Got::Nothing => break,
            }
        }
        entries.sort_by(|a, b| a.ant.cmp(&b.ant));
        Ok(entries)
    }

    /// The active moves between machines, as the public service reads the machines' records.
    pub async fn moves(&self) -> Result<Vec<Move>, Error> {
        const WHAT: &str = "reading the ants' moves";
        if !self.http() {
            return Err(Error::invalid(WHAT, "moves require the public HTTP service"));
        }
        self.public_page(WHAT, "ants/moves").await
    }

    /// The public identity of `ant`, including its avatar; none when its daemon has not created a record.
    pub async fn avatar(&self, ant: &UserId) -> Result<Option<AntIdentity>, Error> {
        Ok(self.avatar_revision(ant).await?.map(|(record, _)| record))
    }

    /// The public identity of `ant` and its `ETag`, for a later compare-and-set write.
    pub async fn avatar_revision(&self, ant: &UserId) -> Result<Option<(AntIdentity, String)>, Error> {
        const WHAT: &str = "reading the ant's avatar";
        if !self.http() {
            return Err(Error::invalid(WHAT, "avatar requires the public HTTP service"));
        }
        let path = self.route(WHAT, &format!("ants/{}/avatar", ants_proto::api::encode_query(ant.as_str())))?;
        let answer = self
            .transport
            .call(crate::api::HttpRequest::new("GET", path, Vec::new()))
            .await
            .map_err(|e| Error::api(WHAT, e))?;
        if answer.status == 404 {
            return Ok(None);
        }
        if answer.status >= 400 {
            return Err(Error::api(WHAT, answer.into_error()));
        }
        let revision = answer
            .header_value("etag")
            .ok_or_else(|| Error::malformed(WHAT, "service did not return an ETag"))?
            .to_owned();
        let record = serde_json::from_slice(&answer.body).map_err(|e| Error::malformed(WHAT, e))?;
        Ok(Some((record, revision)))
    }

    /// Set or reset an ant's avatar fields as a human, optionally matching its last `ETag`.
    pub async fn set_avatar(
        &self,
        ant: &UserId,
        request: &AvatarRequest,
        revision: Option<&str>,
        id: Uuid,
    ) -> Result<AntIdentity, Error> {
        const WHAT: &str = "changing the ant's avatar";
        if !self.http() {
            return Err(Error::invalid(WHAT, "avatar requires the public HTTP service"));
        }
        let path = self.route(WHAT, &format!("ants/{}/avatar", ants_proto::api::encode_query(ant.as_str())))?;
        let body = serde_json::to_vec(request).map_err(|e| Error::invalid(WHAT, e))?;
        let mut call = crate::api::HttpRequest::new("PUT", path, body).header("Idempotency-Key", id.to_string());
        if let Some(revision) = revision {
            call = call.header("If-Match", revision.to_owned());
        }
        let answer = self.transport.call(call).await.map_err(|e| Error::api(WHAT, e))?;
        if answer.status >= 400 {
            return Err(Error::api(WHAT, answer.into_error()));
        }
        serde_json::from_slice(&answer.body).map_err(|e| Error::malformed(WHAT, e))
    }

    /// The presence of the human's `device` while it follows the inbox, as a page open on it does: put it with
    /// [`Client::present`] every [`ants_proto::PRESENCE_HEARTBEAT`], and delete it with [`Client::absent`] on
    /// leaving.
    pub fn presence(&self, device: DeviceId) -> Presence {
        Presence::new(self.session.human.clone(), device, Following::Inbox)
    }

    /// Put `presence`, resolving once stored.
    pub async fn present(&self, presence: &Presence) -> Result<(), Error> {
        const WHAT: &str = "putting the device's presence";
        let answer = self.request(WHAT, requests::presence_put(self.domain(), presence)).await?;
        requests::stored(WHAT, &answer).map(|_| ())
    }

    /// Delete `presence`, resolving once stored.
    pub async fn absent(&self, presence: &Presence) -> Result<(), Error> {
        const WHAT: &str = "deleting the device's presence";
        let answer = self.request(WHAT, requests::presence_delete(self.domain(), presence)).await?;
        requests::stored(WHAT, &answer).map(|_| ())
    }

    /// The live progress of every ant on `thread`, from now on.
    pub async fn status(&self, thread: ThreadId) -> Result<StatusFeed, Error> {
        let updates = self.subscribe("following the thread's ants", subject::status_on(&thread)).await?;
        Ok(StatusFeed { updates })
    }

    /// The messages to the human as they are published, from now on: none carries its stream sequence, so a client
    /// takes one as the sign to read the stream on from where it stopped.
    pub async fn inbox(&self) -> Result<InboxFeed, Error> {
        let messages = self.subscribe("following the inbox", subject::inbox_of(&self.session.human)).await?;
        Ok(InboxFeed { messages })
    }

    /// Live forge hints for the repositories of `account`, including main-branch events and new pull requests.
    /// Fails for an invalid account name or without [`Capabilities::forge_read`].
    pub async fn forge_account(&self, account: &str) -> Result<ForgeAccountFeed, Error> {
        const WHAT: &str = "following the forge account";
        if !self.session.capabilities.forge_read {
            return Err(Error::invalid(WHAT, "the credentials do not allow reading forge events"));
        }
        let subject = ForgeSubject::account_events(account).map_err(|e| Error::invalid(WHAT, e))?;
        let events = self.subscribe(WHAT, subject).await?;
        Ok(ForgeAccountFeed { account: account.to_owned(), events })
    }

    /// Live forge events for pull request `number` in `account`/`repo`.
    /// Fails for an invalid name or number or without [`Capabilities::forge_read`].
    pub async fn forge_pull(&self, account: &str, repo: &str, number: u64) -> Result<ForgePullFeed, Error> {
        const WHAT: &str = "following the pull request";
        if !self.session.capabilities.forge_read {
            return Err(Error::invalid(WHAT, "the credentials do not allow reading forge events"));
        }
        let subject = ForgeSubject::pull(account, repo, number).map_err(|e| Error::invalid(WHAT, e))?.to_string();
        let events = self.subscribe(WHAT, subject.clone()).await?;
        Ok(ForgePullFeed { subject, events })
    }

    /// The version of ants the hub runs, as the signer holding the account key recorded it ([`AccountHolder`]): none
    /// when the credentials may not read it ([`Capabilities::hub_version_read`]), when no record or no version is
    /// there, as on a server without a signer, or when the read fails or takes over [`HUB_VERSION_WAIT`]. Informational:
    /// it never fails and never waits long.
    pub async fn hub_version(&self) -> Option<String> {
        if !self.session.capabilities.hub_version_read {
            return None;
        }
        let get = requests::kv_get(self.domain(), MACHINES_BUCKET, ACCOUNT_HOLDER_KEY);
        let answer = Bus(&*self.transport).request(get, HUB_VERSION_WAIT).await.ok()?;
        let value = requests::kv_entry("reading the hub's version", answer).ok()?.value?;
        let holder: AccountHolder = serde_json::from_slice(&value).ok()?;
        Some(holder.version).filter(|version| !version.is_empty())
    }

    /// The memories of `ant` any human reads, asked of the daemon serving it ([`MemoriesRequest`]): its core
    /// memories and its provider's memories view, or why the daemon refused. Fails as timed out when no daemon answers
    /// within [`MEMORIES_WAIT`], as none serves the ant or none of its version takes the request.
    pub async fn memories(&self, ant: &UserId) -> Result<MemoriesOutcome, Error> {
        const WHAT: &str = "reading the ant's memories";
        let request = MemoriesRequest::new(ant.clone(), self.session.human.clone());
        let mut answers = self.subscribe(WHAT, request.reply_subject()).await?;
        let payload = serde_json::to_vec(&request).map_err(|e| Error::invalid(WHAT, e))?;
        let message = Message::new(request.subject(), payload);
        Bus(&*self.transport).publish(message).await.map_err(|e| Error::api(WHAT, e))?;
        loop {
            let answer = answers.next(Some(MEMORIES_WAIT)).await.map_err(|e| Error::api(WHAT, e))?;
            if let Some(outcome) = requests::memories_answer(&request, &answer) {
                return Ok(outcome);
            }
        }
    }
}

/// How long [`Client::hub_version`] waits for the record.
pub const HUB_VERSION_WAIT: Duration = Duration::from_secs(3);

/// How long [`Client::memories`] waits for the daemon serving the ant, which gives its provider up to 10 s.
pub const MEMORIES_WAIT: Duration = Duration::from_secs(15);

/// Reads a [`Window`] of the stream page by page, one batched direct get each, so a client shows what it has before
/// reading on. A reader takes what a human's CLI reader takes: it skips a stored message that parses as no message of
/// ants' and refuses one a stream relayed. Sealed messages are entries marked sealed.
pub struct Reader {
    client: Client,
    parser: Parser,
    filter: &'static str,
    at: Position,
    until: Option<u64>,
    until_at: Option<DateTime<Utc>>,
    thread: Option<ThreadId>,
    /// Where the answers to this reader's gets come, once it asked for a page.
    replies: Option<(String, Box<dyn Subscription>)>,
    done: bool,
}

impl Reader {
    /// The next page of the window; one with nothing and `done` once the window is read to its end.
    pub async fn next(&mut self) -> Result<Page, Error> {
        let mut page = Page { entries: Vec::new(), skipped: 0, relayed: 0, next_seq: self.at.seq, done: self.done };
        if self.done {
            return Ok(page);
        }
        let read = self
            .read(self.filter, |reader, stored| {
                match reader.parser.entry(stored.seq, stored.stored_at, &stored.subject, &stored.payload) {
                    Some(entry) if reader.thread.as_ref().is_some_and(|thread| entry.thread_id != *thread) => {}
                    Some(entry) => page.entries.push(entry),
                    None => page.skipped += 1,
                }
            })
            .await;
        if read.is_err() || self.done {
            // Answers still on their way belong to no later get.
            self.replies = None;
        }
        page.relayed = read?;
        (page.next_seq, page.done) = (self.at.seq, self.done);
        Ok(page)
    }

    async fn read(&mut self, filter: &str, mut accept: impl FnMut(&mut Self, requests::Stored)) -> Result<u64, Error> {
        const WHAT: &str = "reading the stream";
        if self.replies.is_none() {
            let prefix = ants_proto::inbox_prefix(&self.client.session.human);
            let reply = format!("{prefix}.{}", Uuid::now_v7().simple());
            let replies = self.client.subscribe(WHAT, reply.clone()).await?;
            self.replies = Some((reply, replies));
        }
        let Some((reply, _)) = &self.replies else { return Ok(0) };
        let get = requests::batch_get(self.client.session.domain.as_ref(), filter, &self.at, reply.clone());
        Bus(&*self.client.transport).publish(get).await.map_err(|e| Error::api(WHAT, e))?;
        let (until, until_at) = (self.until, self.until_at);
        let past = |seq: u64| until.is_some_and(|until| seq > until);
        let late = |at: DateTime<Utc>| until_at.is_some_and(|until| at > until);
        let mut got = 0;
        let mut relayed = 0;
        loop {
            let Some((_, replies)) = &mut self.replies else { return Ok(relayed) };
            let answer = replies.next(Some(REQUEST_WAIT)).await.map_err(|e| Error::api(WHAT, e))?;
            match requests::batch_answer(answer)? {
                Got::Nothing => self.done = true,
                Got::End { pending } => self.done = got == 0 || pending == Some(0),
                Got::Relayed(seq) if past(seq) => self.done = true,
                Got::Relayed(seq) => {
                    got += 1;
                    relayed += 1;
                    self.at.after(seq);
                    continue;
                }
                Got::Stored(stored) if past(stored.seq) || late(stored.stored_at) => self.done = true,
                Got::Stored(stored) => {
                    got += 1;
                    self.at.after(stored.seq);
                    accept(self, stored);
                    continue;
                }
            }
            return Ok(relayed);
        }
    }
}

/// The live progress of the ants on a thread ([`Client::status`]). Dropping it ends the subscription.
pub struct StatusFeed {
    updates: Box<dyn Subscription>,
}

impl StatusFeed {
    /// The next update, waited for; those a stream relayed, that do not parse or that name another ant or thread
    /// than their subject are passed over. Fails once the subscription has ended.
    pub async fn next(&mut self) -> Result<StatusEvent, Error> {
        loop {
            let message = self.updates.next(None).await.map_err(|e| Error::api("following the thread's ants", e))?;
            if let Some(event) = requests::status_event(&message) {
                return Ok(event);
            }
        }
    }
}

/// The messages to the human as they are published ([`Client::inbox`]). Dropping it ends the subscription.
pub struct InboxFeed {
    messages: Box<dyn Subscription>,
}

impl InboxFeed {
    /// The next message, waited for; those a stream relayed, that are no [`Envelope`] or whose sender is forged are
    /// passed over. Fails once the subscription has ended.
    pub async fn next(&mut self) -> Result<Envelope, Error> {
        loop {
            let message = self.messages.next(None).await.map_err(|e| Error::api("following the inbox", e))?;
            if let Some(envelope) = requests::heard(&message) {
                return Ok(envelope);
            }
        }
    }
}

/// A live hint to refresh forge state for a repository or a pull request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForgeHint {
    /// The forge account name.
    pub account: String,
    /// The repository name within the account.
    pub repo: String,
    /// The pull request number, absent for main-branch events.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull: Option<u64>,
}

/// Live forge hints for one account ([`Client::forge_account`]). Dropping the feed ends the subscription.
pub struct ForgeAccountFeed {
    account: String,
    events: Box<dyn Subscription>,
}

impl ForgeAccountFeed {
    /// Wait for the next hint. Skip events from other accounts, stream relays and events that fail wire validation.
    /// A valid event yields a hint regardless of its change kind. A closed subscription returns a transport error.
    pub async fn next(&mut self) -> Result<ForgeHint, Error> {
        loop {
            let message = self.events.next(None).await.map_err(|e| Error::api("following the forge account", e))?;
            if let Ok(ForgeSubject { account, repo, pull }) = ForgeSubject::parse(&message.subject)
                && account == self.account
                && requests::forge_event(&message).is_some()
            {
                return Ok(ForgeHint { account, repo, pull });
            }
        }
    }
}

/// The forge's events of one pull request as they are published ([`Client::forge_pull`]). Dropping it ends the
/// subscription.
pub struct ForgePullFeed {
    subject: String,
    events: Box<dyn Subscription>,
}

impl ForgePullFeed {
    /// The next event, waited for; those a stream relayed and those that do not fit the subject and `Nats-Msg-Id`
    /// they came with ([`ForgeEvent::read`]) are passed over. Fails once the subscription has ended.
    pub async fn next(&mut self) -> Result<ForgeEvent, Error> {
        loop {
            let message = self.events.next(None).await.map_err(|e| Error::api("following the pull request", e))?;
            if message.subject == self.subject
                && let Some(event) = requests::forge_event(&message)
            {
                return Ok(event);
            }
        }
    }
}

mod home;
pub mod milestones;
pub mod tasks;
pub mod teams;
pub mod threads;
pub mod trails;

#[cfg(test)]
mod tests;
