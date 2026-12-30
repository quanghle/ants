//! The tasks as a human's client reads and changes them ([`crate::tasks`]): a task with its history, a board's tasks,
//! the boards and what is due to a holder, each read by batched direct gets naming no subject, past the messages a
//! stream relayed ([`Client::task`], [`Client::board_tasks`], [`Client::boards`], [`Client::due`]); and a change asked
//! of `ants keeper` as the client's human, repeated while no answer comes ([`Client::ask_task`]).

use ants_proto::{
    BOARDS_BUCKET, Board, BoardPrefix, Requester, TASK_QUEUE_BUCKET, TASKADM_REPEAT, TASKADM_WAIT, TASKS_BUCKET,
    TaskDue, TaskId, TaskOp, TaskOutcome, TaskReply, TaskRequest, UserId, Uuid, subject,
};

use super::Client;
use crate::api::{ApiError, Bus, Message};
use crate::error::Error;
use crate::lasts::{self, LastGot, Lasts};
use crate::requests::{self, Got, Position, REQUEST_WAIT};
use crate::tasks::{self, BoardTasks, KeyMessage, TaskHistory};

impl Client {
    /// A request of the client's human to make `op`, expiring [`ants_proto::TASKADM_TTL`] from now; the caller sets
    /// its `last` to ask for the change only while the task's last record is still the one read.
    pub fn task_request(&self, op: TaskOp) -> TaskRequest {
        TaskRequest::new(&Requester::Human(self.session.human.clone()), op)
    }

    /// Ask `ants keeper` for `request`, a request of the client's human ([`Client::task_request`]),
    /// repeating it every [`TASKADM_REPEAT`] while no answer comes: the answer, None when nothing answered within
    /// [`TASKADM_WAIT`].
    pub async fn ask_task(&self, request: &TaskRequest) -> Result<Option<TaskOutcome>, Error> {
        const WHAT: &str = "asking to change the tasks";
        if self.http() {
            let id = request.id.to_string();
            let reply: Option<TaskReply> =
                self.public(WHAT, "POST", "tasks/requests", Some(request), Some(&id)).await?;
            return Ok(reply.map(|reply| reply.outcome));
        }
        let mut answers = self.subscribe(WHAT, request.reply_subject()).await?;
        let payload = serde_json::to_vec(request).map_err(|e| Error::invalid(WHAT, e))?;
        let rounds = TASKADM_WAIT.as_millis().div_ceil(TASKADM_REPEAT.as_millis()).max(1);
        for _ in 0..rounds {
            let message = Message::new(request.subject(), payload.clone());
            Bus(&*self.transport).publish(message).await.map_err(|e| Error::api(WHAT, e))?;
            loop {
                let answer = match answers.next(Some(TASKADM_REPEAT)).await {
                    Ok(answer) => answer,
                    Err(ApiError::TimedOut) => break,
                    Err(e) => return Err(Error::api(WHAT, e)),
                };
                if crate::relayed::heard_relayed(answer.reply.as_deref(), answer.header_names()) {
                    continue;
                }
                let Ok(reply) = serde_json::from_slice::<TaskReply>(&answer.payload) else { continue };
                if reply.request_id == request.id && reply.check_subject(&answer.subject).is_ok() {
                    return Ok(Some(reply.outcome));
                }
            }
        }
        Ok(None)
    }

    /// Task `id` with its history, None when the log holds no such task. Refused as
    /// [`ants_proto::TaskRefusal::Unreadable`], in [`crate::error::ErrorKind::Invalid`], when its last record cannot be
    /// read.
    pub async fn task(&self, id: &TaskId) -> Result<Option<TaskHistory>, Error> {
        const WHAT: &str = "reading the task";
        if self.http() {
            let tail = format!("tasks/{}/history", ants_proto::api::encode_query(id.as_str()));
            let mut cursor: Option<String> = None;
            let mut seen = std::collections::BTreeSet::new();
            let mut history = None;
            loop {
                let path = match &cursor {
                    Some(cursor) => format!("{tail}?cursor={}", ants_proto::api::encode_query(cursor)),
                    None => tail.clone(),
                };
                let page: Option<ants_proto::api::TaskHistoryPage> =
                    self.public(WHAT, "GET", &path, None::<&()>, None).await?;
                let Some(page) = page else {
                    return if cursor.is_some() {
                        Err(Error::invalid(WHAT, "service route not found"))
                    } else {
                        Ok(None)
                    };
                };
                let items: Vec<(u64, ants_proto::TaskEvent)> = if page.items.is_empty() {
                    page.events.clone()
                } else {
                    page.items.iter().cloned().map(Into::into).collect()
                };
                let mut previous = history.as_ref().and_then(|h: &TaskHistory| h.events.last().map(|(seq, _)| *seq));
                if items.iter().any(|(seq, event)| {
                    let valid = *seq > 0
                        && *seq <= page.last
                        && event.task == *id
                        && previous.is_none_or(|previous| *seq > previous);
                    previous = Some(*seq);
                    !valid
                }) {
                    return Err(Error::invalid(WHAT, "service returned inconsistent task history"));
                }
                if page.task.id != *id
                    || page.last == 0
                    || history.as_ref().is_some_and(|h: &TaskHistory| page.last < h.last)
                    || (!page.items.is_empty() && !page.events.is_empty() && items != page.events)
                {
                    return Err(Error::invalid(WHAT, "service returned inconsistent task history"));
                }
                let h = history.get_or_insert_with(|| TaskHistory {
                    task: page.task.clone(),
                    last: page.last,
                    events: Vec::new(),
                    history_unavailable: false,
                });
                h.task = page.task;
                h.last = page.last;
                h.events.extend(items);
                if page.next_cursor.as_ref().is_some_and(|next| !seen.insert(next.clone())) {
                    return Err(Error::invalid(WHAT, "service returned a repeated page cursor"));
                }
                cursor = page.next_cursor;
                if cursor.is_none() {
                    return Ok(history);
                }
            }
        }
        let messages = self.messages(WHAT, TASKS_BUCKET, &id.key()).await?;
        tasks::history_of(id, messages).map_err(|e| Error::invalid(WHAT, e))
    }

    /// The tasks of board `board`, each as its last record holds it, read as the last message of each key
    /// ([`crate::lasts`]).
    pub async fn board_tasks(&self, board: &BoardPrefix) -> Result<BoardTasks, Error> {
        if self.http() {
            let page = self
                .public_page(
                    "reading the board's tasks",
                    &format!("boards/{}/tasks", ants_proto::api::encode_query(board.as_str())),
                )
                .await?;
            return Ok(BoardTasks {
                tasks: page.into_iter().map(|task| tasks::StoredTask { task, last: 0 }).collect(),
                unreadable: Vec::new(),
            });
        }
        let messages = self.lasts("reading the board's tasks", TASKS_BUCKET, &format!("{board}.>")).await?;
        Ok(tasks::board_tasks_of(messages))
    }

    /// The open questions on this board's task threads, oldest first, across its humans.
    pub async fn board_questions(&self, board: &BoardPrefix) -> Result<Vec<ants_proto::OpenQuestion>, Error> {
        if self.http() {
            return self
                .public_page(
                    "reading the board's open questions",
                    &format!("boards/{}/questions", ants_proto::api::encode_query(board.as_str())),
                )
                .await;
        }
        Err(Error::invalid("reading the board's open questions", "the board questions route requires HTTP"))
    }

    /// The boards, by prefix.
    pub async fn boards(&self) -> Result<Vec<Board>, Error> {
        if self.http() {
            return self.public_page("reading the boards", "boards").await;
        }
        Ok(tasks::boards_of(self.messages("reading the boards", BOARDS_BUCKET, ">").await?))
    }

    /// The ranked tips of a saved trail; by default only live tips, optionally under an exact key or including retired tips.
    pub async fn trail_tips(
        &self,
        trail: &ants_proto::TrailName,
        key: Option<&str>,
        all: bool,
    ) -> Result<Vec<ants_proto::RankedTip>, Error> {
        if !self.http() {
            return Err(Error::invalid("reading the trail's tips", "the ranked tips route requires HTTP"));
        }
        let mut tail = format!("trails/{}/tips", ants_proto::api::encode_query(trail.as_str()));
        if let Some(key) = key {
            tail.push_str("?key=");
            tail.push_str(&ants_proto::api::encode_query(key));
        }
        if all {
            tail.push_str(if key.is_some() { "&all=true" } else { "?all=true" });
        }
        self.public_page("reading the trail's tips", &tail).await
    }

    /// What is due to `holder`, an ant, a team or a human, in the order a daemon takes it up, then what it holds, an
    /// ant's live attempts running or parked ([`TaskDue::is_due`] tells them apart).
    pub async fn due(&self, holder: &UserId) -> Result<Vec<TaskDue>, Error> {
        let filter = format!("{holder}.>");
        Ok(tasks::due_of(self.messages("reading what is due", TASK_QUEUE_BUCKET, &filter).await?))
    }

    /// The last message its writer put under each key of `bucket` matching `filter`, every one as of one stream
    /// sequence, by batched direct gets of each key's last message ([`Lasts`]), the keys listed from the stream's info
    /// first when more match than one get may. A key whose last message a stream relayed reads as the last its writer
    /// put before, from the key's earlier messages.
    async fn lasts(&self, what: &str, bucket: &str, filter: &str) -> Result<Vec<KeyMessage>, Error> {
        let reply = format!("{}.{}", ants_proto::inbox_prefix(&self.session.human), Uuid::now_v7().simple());
        let mut answers = self.subscribe(what, reply.clone()).await?;
        let (stream, prefix) = (subject::kv_stream(bucket), subject::kv(bucket, ""));
        let mut read = Lasts::new(subject::kv(bucket, filter));
        let (mut messages, mut relayed) = (Vec::new(), Vec::new());
        while let Some(get) = read.message(self.domain(), &stream, reply.clone()) {
            Bus(&*self.transport).publish(get).await.map_err(|e| Error::api(what, e))?;
            loop {
                let answer = answers.next(Some(REQUEST_WAIT)).await.map_err(|e| Error::api(what, e))?;
                match read.take(answer)? {
                    LastGot::Stored(stored) => {
                        let Some(key) = stored.subject.strip_prefix(&prefix) else { continue };
                        let value = (!requests::kv_deleted(&stored)).then_some(stored.payload.clone());
                        messages.push(KeyMessage { seq: stored.seq, key: key.to_owned(), value });
                    }
                    LastGot::Relayed { subject, .. } => {
                        relayed.extend(subject.strip_prefix(&prefix).map(str::to_owned));
                    }
                    LastGot::Ended => break,
                    LastGot::TooMany => {
                        let (subjects, upto) = self.subjects(what, &stream, &subject::kv(bucket, filter)).await?;
                        read.listed(subjects, upto);
                        break;
                    }
                }
            }
        }
        let upto = read.upto().unwrap_or(u64::MAX);
        for key in relayed {
            let mut earlier =
                self.messages(what, bucket, &key).await?.into_iter().filter(|m| m.key == key && m.seq <= upto);
            messages.extend(earlier.next_back());
        }
        messages.sort_by_key(|m| m.seq);
        Ok(messages)
    }

    /// The subjects of `stream` matching `filter` that hold a message, from the stream's info, with the stream's last
    /// sequence they were listed at.
    async fn subjects(&self, what: &str, stream: &str, filter: &str) -> Result<(Vec<String>, u64), Error> {
        let (mut subjects, mut upto) = (Vec::new(), None);
        loop {
            let answer =
                self.request(what, lasts::subjects_info(self.domain(), stream, filter, subjects.len())).await?;
            let page = lasts::subjects_listed(what, &answer)?;
            let total = page.total;
            upto = upto.or(Some(page.state.last_seq));
            let listed = page.subjects();
            let more = !listed.is_empty();
            subjects.extend(listed);
            if !more || subjects.len() >= total {
                return Ok((subjects, upto.unwrap_or_default()));
            }
        }
    }

    /// Every message its writer put under the keys of `bucket` matching `filter`, oldest first, past those a stream
    /// relayed, read by batched direct gets naming no subject.
    async fn messages(&self, what: &str, bucket: &str, filter: &str) -> Result<Vec<KeyMessage>, Error> {
        let reply = format!("{}.{}", ants_proto::inbox_prefix(&self.session.human), Uuid::now_v7().simple());
        let mut answers = self.subscribe(what, reply.clone()).await?;
        let (stream, prefix) = (subject::kv_stream(bucket), subject::kv(bucket, ""));
        let filter = subject::kv(bucket, filter);
        let (mut at, mut messages) = (Position::all(), Vec::new());
        loop {
            let get = requests::batch_get_of(self.domain(), &stream, &filter, &at, reply.clone());
            Bus(&*self.transport).publish(get).await.map_err(|e| Error::api(what, e))?;
            let mut got = 0;
            let more = loop {
                let answer = answers.next(Some(REQUEST_WAIT)).await.map_err(|e| Error::api(what, e))?;
                match requests::batch_answer(answer)? {
                    Got::Stored(stored) => {
                        got += 1;
                        at.after(stored.seq);
                        let Some(key) = stored.subject.strip_prefix(&prefix) else { continue };
                        let value = (!requests::kv_deleted(&stored)).then_some(stored.payload.clone());
                        messages.push(KeyMessage { seq: stored.seq, key: key.to_owned(), value });
                    }
                    Got::Relayed(seq) => {
                        got += 1;
                        at.after(seq);
                    }
                    Got::End { pending } => break got > 0 && pending != Some(0),
                    Got::Nothing => break false,
                }
            };
            if !more {
                return Ok(messages);
            }
        }
    }
}
