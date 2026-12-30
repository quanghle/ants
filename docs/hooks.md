# Hooks

External programs act on bus events as read-only **observer** NATS clients against the subjects and JSON schemas below (see [Versioning](#versioning)).

```sh
ants auth user audit --observer --js-domain hub         # audit.creds, on the machine holding the account keys
ants hook run --creds audit.creds --js-domain hub --on dead-letter -- ./file-ticket.sh
```

## Observer credentials

`ants auth user NAME --observer` issues them (`--public-key KEY` signs a key generated elsewhere, `--store-key` keeps
the seed in the OS credential store), as `Permissions::for_observer` in `ants-proto` sets out. They are listed by
`ants auth issued` (kind `observer`), revoked by `ants auth revoke NAME`, and renewed like ant credentials: with
`ants auth user NAME --observer`, or over NATS with `ants renew FILE` and `ants enroll renew NAME` (see
[Renewing over NATS](auth.md#renewing-over-nats)).

They may:

- read every approval request, approval decision and dead letter stored in stream `ANTS`, through consumers named
  after the observer, one per feed, whose filter is pinned in the subject creating them (below), and hear the same
  subjects live;
- hear every ant's live status (`ants.status.<ant>.<thread>`), escalations, questions to humans and settled tool requests
  among them;
- read and watch the `ants_colony` bucket;
- ask for their own renewal, and hear their own reply inboxes (`_INBOX.<observer>.>`).

They publish no message, answer no tool request, cancel no prompt and write no bucket, so a leaked observer
credentials file lets no one act for an ant or a human. They read no inbox, notes or channel subject, nor `STREAM.INFO`
or `STREAM.MSG.GET` on `ANTS`. Every KV bucket other than `ants_colony` is denied too: `ants_sessions`, `ants_attempts`,
`ants_owners`, `ants_links`, `ants_chains`, `ants_humans`, `ants_channels`, `ants_webhooks`, `ants_read`,
`ants_presence`, `ants_notify`, `ants_reactions`, `ants_threads`, `ants_devices`, `ants_machines`, `ants_identities`,
`ants_trails`, `ants_trail_runs`, `ants_trail_tips`, `ants_trail_ratings`, `ants_trail_map`, `ants_teams`, `ants_tasks`, `ants_boards`
and `ants_task_queue`, and the attachment store `ants_files`.

Event payloads can still contain prompt or tool text:

- a dead letter holds the message given up on (its `envelope`, or the start of its `payload`);
- an approval request holds the tool call's title, files and input;
- status updates stream an ant's reply (`message`) and reasoning (`thought`) as it is written.

## Feeds

| `ants hook run --on` | Subject | Delivery | Document |
|---|---|---|---|
| `approval-request` | `ants.approvals.<ant>` | Stored; consumer `observe-requests-<observer>` | `ApprovalRequest` |
| `approval-decision` | `ants.approvals.<ant>.<request id>` | Stored; consumer `observe-decisions-<observer>` | `ApprovalDecision` |
| `dead-letter` | `ants.dead.<ant>` | Stored; consumer `observe-dead-<observer>` | `DeadLetter` |
| `escalation` | `ants.status.<ant>.<thread>` | Live (core NATS) | `StatusEvent` of type `escalated` |
| `question` | `ants.status.<ant>.<thread>` | Live (core NATS) | `StatusEvent` of type `asked` |
| `decided` | `ants.status.<ant>.<thread>` | Live (core NATS) | `StatusEvent` of type `decided` |
| `run` | `ants.status.<ant>.<thread>` | Live (core NATS) | `StatusEvent` of type `run_ended` |
| `order` | `ants.status.<ant>.<order id>` | Live (core NATS) | `StatusEvent` of type `order_settled` |
| `team` | `ants.status.<ant or human>.<team>` | Live (core NATS) | `StatusEvent` of type `team_changed` |
| `status` | `ants.status.<ant>.<thread>` | Live (core NATS) | `StatusEvent` |
| `colony` | `$KV.ants_colony.<ant>` | Live (KV watch) | `ColonyEntry` |

Stored feeds are read through a consumer of stream `ANTS` (`Feed` in `ants-proto`): the observer may create, read,
ack, look up and delete only `observe-requests-<observer>` filtered to `ants.approvals.*`, `observe-decisions-<observer>`
filtered to `ants.approvals.*.*` and `observe-dead-<observer>` filtered to `ants.dead.>`, so the create request names
both (`$JS.API.CONSUMER.CREATE.ANTS.<consumer>.<filter>`). A durable consumer keeps its place while the hook is down;
two processes with the same credentials share one consumer and split its messages, so give each hook its own
credentials. The stream keeps messages 30 days. The observer finds JetStream as webhooks do, through the info of the
consumer `inbox-<observer>`, which need not exist.

Live feeds carry only what happens while the hook listens, and an update may be dropped. The colony bucket also allows
reads (`$JS.API.DIRECT.GET.KV_ants_colony.>`) and stream info.

Every document is a JSON object. A hook checks it against where it was read, as `ants hook run` does, since credentials
pin the subject (or key) each user publishes on but not what the document says: a document naming another ant than its
subject is forged.

### `ApprovalRequest` on `ants.approvals.<ant>`

A tool call outside an ant's allowlist, stored by the ant's daemon. It waits for a decision until `expires_at`, then
the ant rejects it; no decision is stored for an expired request. A prompt cancelled while its request waits (a steer
interrupting it, `ants cancel`, a prompt limit) answers the harness Cancelled and settles the request: the daemon
stores it again on the same subject, the same but for `cancelled_at` (RFC 3339), and readers take the request as that
copy says: pending no more, a decision on it refused as on a request gone.

```json
{"id": "019a7d2e-…", "ant": "dev-a", "thread_id": "019a7d2c-…",
 "tool": {"kind": "execute", "title": "rm -rf target", "locations": ["/src/app"], "input": "{\"command\":\"…\"}"},
 "options": ["allow_once", "allow_always", "reject"],
 "labels": {"allow_always": "Yes, and don't ask again for rm commands in /src/app"},
 "requested_at": "2025-01-01T12:00:00Z", "expires_at": "2025-01-01T12:05:00Z"}
```

`tool.kind` is an ACP tool kind (`read`, `edit`, `delete`, `move`, `search`, `execute`, `think`, `fetch`,
`switch_mode`, `other`); `locations` and `input` may be absent. `labels`, absent when empty, maps offered verdicts to
the harness's names of them, for showing only (Claude Code names `allow_always` `Yes, and don't ask again for git push
commands in /path`): each one line of 1-200 characters, redacted as the input is; readers drop any other. `human` names the human the request waits for and
`stand_in` the ant's stand-in, each absent when there is none (see [webhooks.md](webhooks.md#stand-in)).
`cancelled_at` is present only on the cancelled copy. Check: `subject == "ants.approvals." + ant`.

### `ApprovalDecision` on `ants.approvals.<ant>.<request id>`

A human's verdict (`ants tools approve|reject`, or a notification's link). The first stored wins. Decisions of the
ants of the requester's chain (`decide_approval`) travel in the requester's inbox instead and are not part of the feed;
the requester's [`decided` status update](#decisions) tells of every decision, theirs included.

```json
{"request_id": "019a7d2e-…", "ant": "dev-a", "verdict": "allow_once", "decided_at": "2025-01-01T12:01:00Z"}
```

`verdict` is `allow_once`, `allow_always` or `reject`; `by`, when present, names the deciding human as its client
claims it. Check: `subject == "ants.approvals." + ant + "." + request_id`.

### `DeadLetter` on `ants.dead.<ant>`

A message an ant gave up on, stored by its daemon or by `ants dead watch` (see
[Dead letters](architecture/storage.md#dead-letters)), with `Nats-Msg-Id` `dead-<log_seq>`. Replaying or dropping it deletes
it from the stream, which no feed tells.

```json
{"ant": "dev-a", "log_seq": 4211, "deliveries": 6, "error": "harness exited", "died_at": "2025-01-01T12:00:00Z",
 "envelope": {"id": "…", "thread_id": "…", "from": "alice", "to": "dev-a", "text": "…", "turn_budget": 8}}
```

`envelope` is the message itself, ready to replay, and absent when the payload was not an envelope: `payload` then
holds its first 4096 bytes. `log_seq` is the original message's place in the messaging log, today its `ANTS` stream
sequence. Check: `subject == "ants.dead." + ant`.

### `StatusEvent` on `ants.status.<ant>.<thread>`

Live progress of an ant on a thread, from its daemon: `ant`, `thread_id`, `at`, and the fields of one update, named by
`type`. The core subject is not stored. A conductor also publishes `step`, `phase`, `leg`, `navigation` and
`run_ended` on durable `ants.trail_progress.<ant>.<thread>` for the HTTP service to collect; these still go on the
core subject. A human's own status carries only what `ants team` changed (`team_changed`), so `ant` may name a human:

| `type` | Fields | Meaning |
|---|---|---|
| `state` | `state`: `working`, `waiting_approval`, `idle`, `failed`, `signed_out` | The thread's state changed |
| `message` | `text` | More of the reply, as streamed |
| `thought` | `text` | More of the reasoning, where the harness shares it |
| `tool` | `id`, `title`?, `tool_kind`?, `status`? (`pending`, `in_progress`, `completed`, `failed`), `paths`? (≤ 8, absent when none or unchanged) | A tool call started or changed |
| `plan` | `steps`: `[{"content", "status"}]` | The harness's whole plan |
| `queued` | `message` (id), `ahead` | A message waits behind `ahead` others |
| `approval` | `request_id` | A tool request waits for a decision |
| `escalated` | `to`, `escalation` | An escalation was sent (below) |
| `asked` | `to`, `message` (id), `question`: `{questions: [{text, header?, options: [{label, description?}], multi_select, free_text}]}` | Questions were asked of a human (below) |
| `decided` | `request_id`, `verdict`, `by`, `decider`?, `via`? | A tool request was settled (below) |
| `step` | `run`, `call`, `label`?, `phase`? (the one its script made the call in), `to`, `step_thread`, `stage` (`started`, `asked`, `answered`, `failed`, `dropped`) | A trail run's step, on the conductor's status of the run's thread |
| `phase` | `run`, `phase` | The phase a trail run's script is in since, told as the script waits or ends (the last of those reported meanwhile), on the conductor's status of the run's thread |
| `leg` | `run`, `leg`, `trail`?, `waypoint`? | A trail run's leg starting (0-based `leg` in its route; the first at the run's start), on the conductor's status of the run's thread |
| `navigation` | `run`, `navigation`?: `{kind (fork, freehand, request), navigator, leg, call?, since, woken?, detour?, outcome?, change?: {kind, trail?, at?, by, reason}}` | A trail run started waiting on its navigator, its wait changed (the navigator woken, a detour of the navigator's under way or ended), or, without `navigation`, it stopped waiting; on the conductor's status of the run's thread, not told as the run ends |
| `run_ended` | `run`, `trail`?, `parent`?, `state` (`done`, `failed`, `stopped`), `error`?, `limit`?, `by`?, `steps`, `turns` | A trail run ended or stopped (below) |
| `order_settled` | `order`, `machine`, `op`?, `admin`?, `on_behalf_of`?, `state` (`applied`, `refused`), `reason`? | An admin order to the ant was settled (below) |
| `team_changed` | `team`, `change` (`created`, `changed`, `deleted`), `entry`?, `parent`? | A team was changed (below) |

Check: `subject == "ants.status." + ant + "." + thread_id`.

#### Escalations

Each message carrying an escalation, once stored, is told as an `escalated` update on the status of the ant that sent
it, on the escalation message's thread: an escalation going up a chain (to each ant of it), reaching the thread's owner
or the default human, a reminder of one, a tool request sent up the chain, or an expired one. The text of the
message is not part of it.

```json
{"ant": "dev-a", "thread_id": "019a7d2c-…", "type": "escalated", "to": "lead",
 "escalation": {"stuck": "dev-a", "thread_id": "019a7d2c-…", "reason": "turn_budget", "level": 1, "leader": "lead",
                "visited": ["dev-a"]},
 "at": "2025-01-01T12:00:00Z"}
```

`escalation` is an `Escalation`: `reason` is `turn_budget`, `cap`, `notes`, `dead_letter`, `approval`, `asked`,
`context_window` or `question` (an `ask_human` question sent to the human's assistant first); `request_id` names the
tool request of an `approval` one; `level` is the chain level, 0 before it went up any chain, and `leader` who leads at
that level; `assistant_of`, when present, names the human whose assistant leads that level; `stand_in`, when present,
names the sending ant's stand-in on one sent to a human. Direct notices that emit no `StatusEvent` here: the
`dead_letter` notice `ants dead watch` sends with human credentials (observed via `ants.dead.<ant>`), the `harness`
notice of a harness failing to start (observed via `failing` in `ants_colony`), and the `storage` capacity warning.
The task boards' notices to humans (`task_assigned`, `task_stalled`, `board_empty`) travel in the humans' inboxes
and the leads' digests in the leads' own inboxes, neither in the feed; the stalls themselves are task events in
`ants_tasks` ([architecture.md](architecture/tasks.md#leads-clocks)).

#### Questions

Each message an ant asks a human 1-4 questions in with `ask_human`, once stored, is told as an `asked` update on the
status of the ant, on the questions' thread: `to` is the human asked, `message` the id of the message carrying them
(the id `ants answer` takes), and `question.questions` the questions in order, each with its header (if any), options
(a `label` and an optional `description`), whether several may be picked and whether a typed answer is taken. The text
of the message, which repeats the questions and their numbered options, is not part of it.

```json
{"ant": "dev-a", "thread_id": "019a7d2c-…", "type": "asked", "to": "alice", "message": "019a7d2e-…",
 "question": {"questions": [{"text": "Ship it?", "header": "Ship", "options": [{"label": "yes"}, {"label": "not yet"}],
                             "multi_select": false, "free_text": false}]},
 "at": "2025-01-01T12:00:00Z"}
```

#### Decisions

Each tool request settled is told as a `decided` update on the status of the requesting ant, on the request's thread,
just before its `working` state, however the decision arrived: a human's stored on `ants.approvals.<ant>.<request id>`,
a decision of an ant of its chain sent to its inbox (which observers cannot read), or the request expiring unanswered.
A request the cancellation of its prompt settled is told too, with no `working` state of its own after it.

```json
{"ant": "dev-a", "thread_id": "019a7d2c-…", "type": "decided", "request_id": "019a7d2e-…", "verdict": "allow_once",
 "by": "chain", "decider": "lead", "at": "2025-01-01T12:01:00Z"}
```

`verdict` is what the ant goes on with (`allow_once`, `allow_always`, `reject`), a verdict the harness did not offer
counting as `reject`. `by` is `human`, `chain` (an ant of the requester's `escalate_to`, named by `decider`),
`expiry` (rejected unanswered) or `cancelled` (the prompt that asked was cancelled while the request waited, the
harness told so, with `verdict` `reject`; its cancelled copy is stored as above). A human's decision names its human in `decider` when its `ApprovalDecision` names one
(`by`, as the deciding client claims it); the `ApprovalDecision` feed holds it. A decision an assistant made for its
human and the human confirmed or pre-allowed ([auth.md](auth.md#confirming-an-assistants-acts)) is `by: human` with
the human in `decider` and the assistant in `via`; no `ApprovalDecision` is stored for it.

#### Trail runs ended

Each trail run's end is told once as a `run_ended` update on the status of its conductor, on the run's thread, as the
run ends (`done`, `failed`) or stops (`stopped`, which a human may resume, ending it later again); a child run's too,
naming its parent run in `parent`. `trail` is the saved trail the run started on, absent for an inline script.

```json
{"ant": "lead", "thread_id": "019a7d2c-…", "type": "run_ended", "run": "019a7d2f-…", "trail": "release",
 "state": "failed", "error": "ValueError: no tests", "limit": "turns", "steps": 4, "turns": 9,
 "at": "2025-01-01T12:00:00Z"}
```

A failed run carries its `error`, cut to 500 characters, and the `limit` it broke, if one (`steps`, `turns`, `wall`,
`compute`, `session`, `memory`); a stopped run who stopped it in `by`, as does a failed run stopped before its wall
time ran out (`limit` `wall`), whose end sends no other message. `steps` and `turns` are what the run spent.
`ants trail show RUN` has the rest, the result included.

#### Admin orders settled

Each [admin order](auth.md#admin-orders) applied or refused is told as an `order_settled` update on the status of the
ant it was sent to, on the thread its id names, once the daemon of the machine stored its outcome; a held order of an
assistant once its human's consent, denial or expiry settled it. Only a daemon serving the ant's inbox tells it, so an
order to an ant whose inbox the machine does not serve then (an `add`, a `retire`, an ant not running) has none:
`ants ant orders ANT` lists every outcome.

```json
{"ant": "dev-a", "thread_id": "019a7d2e-…", "type": "order_settled", "order": "019a7d2e-…", "machine": "studio",
 "op": "restart", "admin": "pa", "on_behalf_of": "alice", "state": "refused", "reason": "denied by alice",
 "at": "2025-01-01T12:00:00Z"}
```

`op` is the order's kind (`set`, `pause`, `restart`, …), with nothing of its arguments or result; `admin` sent it, for
`on_behalf_of`, its human, when an assistant did. Check also: `thread_id == order`.

#### Teams changed

Each change of a team is told as a `team_changed` update on the status of whoever made it, on the thread the team
names: the ant whose daemon changed a team it manages (`manage_team`, through `ants keeper`), or the human running
`ants team`. A change of `team` that creates or deletes a member team tells that team's `created` or `deleted` too.

```json
{"ant": "lead", "thread_id": "backend", "type": "team_changed", "team": "backend", "change": "created",
 "entry": {"team": "backend", "members": ["dev-a"], "lead": "dev-a", "created_by": "lead",
 "created_at": "2025-01-01T12:00:00Z"}, "parent": "eng", "at": "2025-01-01T12:00:00Z"}
```

`entry` is the team as the directory holds it after the change, as `ants team show --json` prints its fields, absent
once deleted; `parent` the team holding it, if any. Check also: `thread_id == team`.

### `Timeline` on `ants.timeline.<thread>.<ant>`

Stored in `ANTS`: part of the tool-call timeline of an ant's prompt on a thread, so a thread's history shows the calls
after their live status updates are gone, whether the prompt ended with no reply sent, and how it ended. Humans read it back by
message gets (`ants thread show`). An ant's daemon reads back the ant's own records alone, through its sent reader
`sentread-<ant>` filtered to `ants.timeline.*.<ant>`, only for its [dreams](sense.md#dreams)' packets; no
ant reads another's.
`ant`, `thread_id`, `message` (the id of the message whose prompt it covers), `at`, `omitted`? (calls of the prompt
left out past 200) and 1 to 50 `entries`, each named by `type`:

| `type` | Fields | Meaning |
|---|---|---|
| `tool` | `id`, `title` (≤ 200 chars), `tool_kind`?, `status`?, `started`, `duration_ms`? (once ended), `paths`? (≤ 8) | A tool call as it stands |
| `plan` | `steps`: `[{"content", "status"}]` (≤ 50) | The prompt's plan as last reported |
| `no_reply` | `why` (`reply_to_own`, `completed`, `steered`, `asked`, `unowned`, `navigation`), `reason`?, `text`? | The prompt sent no reply: the message was another ant's reply to the ant's own, the ant called `complete` (with `reason`), a later message steering the prompt took its answer (`reason` names it), the ant asked a human with `ask_human` on a trail step, whose reply is its answer once the human answered (`reason` names whom), the message was a provider's wake on a thread no human owns ([architecture.md](architecture/providers.md#wake-requests)), or another conductor woke the navigator of a trail run (`navigate` is its answer); `text` is the final text that went to nobody, redacted as replies are |
| `rejected` | `request`, `kind`?, `title` (≤ 200 chars), `by` (`human`, `chain`, `expiry`), `decider`?, `via`? | A tool request of the ant rejected: by a human (`decider`; for one an assistant decided and the human confirmed, the assistant in `via`), by an ant of its chain (`decider`), or as it expired unanswered |
| `ended` | `how` (`replied`, `no_reply`, `cancelled`, `capped`, `failed`), `duration_ms`, `tokens`?, `cost`?, `asked`?, `rebuilt`?, `calls`? (`{"<tool_kind>": {"calls", "failed"?}}`), `sense_calls`? | How the prompt ended: its answer sent as a reply, none sent, cancelled by a human, cut by a prompt limit or spending cap, or failed after it began; how long it ran from when it got its thread's harness (a wait for a free one left out), the tokens and cost (US dollars) the harness reported, the tool requests it asked of humans or the chain, whether its session was rebuilt (lost, or out of room), and its tool calls: by kind (`other` for none) with those failed, those past 200 included, and how many called sense's own tools |

A daemon stores a record at most every 30 s while calls changed and the rest when the prompt ends, a `no_reply` entry
then too, and a record holding an `ended` entry alone as the prompt ends, before its message is settled: one for each
run of a message's prompt, so a message prompted again has several. Its approver stores a record holding a `rejected` entry alone when it settles a tool request as rejected,
under the message being answered on the thread (the nil id when none), before the ant goes on. Merge calls by `ant`,
`message` and `id`, later records replacing earlier ones, and rejections by `ant` and `request`; keep every `ended`
entry; ignore entries of other types and unknown fields.
Check: `subject == "ants.timeline." + thread_id + "." + ant`.

### `ColonyEntry` at `ants_colony` key `<ant>`

What a daemon says of an ant it serves: `ant`, `machine`, `instance`, `harness`, `agent`? (`{name, version}`),
`model`? (`{model, reasoning_effort, context}`), `capabilities`, `whoami`?, `profile`? (what the ant is good for, in
its own words), `sense_unkept`? (why sense keeps none of the ant's data on `machine`), `workdir`?, `started_at`,
`heartbeat_at`,
`activity` (`idle`, `working`), `handling`, `harnesses`, `escalate_to`?, `sage`? (the ant reviewing it), `drift`?
(`[field, ...]`), `version`, `perms`, `signed_out`?, `limited`?, `failing`?, `fallback`?, `memory_low`? (`{since,
available, max_harnesses}`), `paused`? (`{since, by?}`), `mcp`? (`true` when the harness's protocol reports its MCP
servers: `claude`, `codex`, `copilot-sdk`). The daemon puts it on start and every 10 s, and deletes it on a clean stop;
the bucket's entries expire after 30 s, so a daemon that died leaves none. `ants hook run --on colony` hands on puts only, every heartbeat included. Check: `key == ant`.

## `ants hook run`

`ants hook run --on EVENT [--concurrency N] [--timeout DUR] -- CMD [ARGS...]` runs `CMD` once per event of the feed,
with the event's document and a newline on its stdin, until stopped. Its stdout and stderr go to those of
`ants hook run`.

- **Stored feeds** (`approval-request`, `approval-decision`, `dead-letter`) read through the observer's consumer of
  the feed, from where it left off: on the first run, from the next event stored. Each event is acked once `CMD` ends,
  whatever its exit status, so a failing command does not stall the feed; an event whose `CMD` was still running when
  `ants hook run` stopped is handed on again. The consumer is removed after 7 days without a reader.
- **Live feeds** (`escalation`, `question`, `decided`, `run`, `order`, `team`, `status`, `colony`) take events from
  now on.
- At most `--concurrency` (default 4) runs at once; a run lasting past `--timeout` (default `60s`) is killed. Failed
  runs, timeouts and documents that are forged or unreadable (skipped) are logged.

## Versioning

The subjects, consumer names and documents above describe this release, with no compatibility promised: an upgrade can
change the contract, and migrating affected hooks and their credentials by hand before restarting is the operator's.
Hooks ignore additive changes:

- new fields in any document, and new values in enumerations (`type` of a status update, `reason`, `state`, `by`,
  `activity`, `tool.kind`): ignore what is not known;
- new feeds, subjects and observer rights;
- fields documented as optional (marked `?`, or documented as absent in some cases) being absent.

Removing or renaming a subject, a consumer name or a field, or changing what a field means, is a breaking change,
announced in the release notes; one changing what observer credentials allow also comes with a new permissions
version (see [Credentials across upgrades](auth.md#credentials-across-upgrades)).

Snapshot tests (`crates/ants-proto/tests/wire_snapshots.rs`) pin the JSON form of these documents and of every other
wire type: a changed snapshot is a wire change, reviewed against the rules above.
