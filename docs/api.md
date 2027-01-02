# HTTP and SSE API

The Rust source of truth is `ants_proto::api`. The checked-in [OpenAPI 3.1 document](../api/openapi.json) is
generated from it; `cargo test -p ants-proto --test api` fails on byte-for-byte drift, including line endings.
The repository's [Git attributes](../.gitattributes) pin LF for text and contracts, even on Windows with
`core.autocrlf=true`. Snapshot readers accept LF and CRLF delimiters without rewriting the JSON payload; vector
signatures are still verified. To regenerate deliberately, use `ANTS_WRITE_API=1 cargo test -p ants-proto --test api`.
The [shared vectors](../api/vectors/signing.json) cover
request signing, [cursor authentication](../api/vectors/cursors.json), and [SSE, errors and Home](../api/vectors/events.json).
The [web registration proof](../api/vectors/registration.json) includes a fixed NKey and signature.
The [attachment transfer vector](../api/vectors/attachments.json) binds the stored bytes to inbox, notes and channel
messages and distinguishes sealed references from stored metadata.
The cursor codec is service-only; a browser treats cursors as opaque.
Each release includes `api/` in its archives and publishes `openapi.json` and `api-vectors.tar.gz` as standalone
assets.

The independent CLI uses these public routes, never a NATS address. It signs authenticated calls with the device
key, opens one scoped SSE connection per colony and fails writes immediately when the service cannot be reached.
Question answers are ordinary message writes on the question's thread; tool decisions use `tool-requests/{id}/decision`
with a `request_id` and verdict. Reactions and trail operations use their owning wire types and stable request ids.
The inbox returns each message with its `seq` stream sequence. The signed `GET /v1/colonies/{c}/read-marks/{name}`
returns the current read marker, and `PUT` writes it; the CLI uses both for `inbox` and `--peek`. A message fetched
by id carries its stream revision as `ETag`; `ask --wait` uses it to ignore earlier messages on a scoped thread
stream and marks subsequent replies to the human read.
`GET`/`PUT …/channel-marks/{human}` separately reads and changes that human's channel read markers;
`read-marks:<human>` carries both this record and the inbox marker. The keys are the human and
`<human>.chan`; their kinds are `read_marker` and `channel_read_markers`. The marker writes accept `If-Match`
and return the acknowledged revision. `GET …/reactions?message=ID&message=ID` returns a JSON object keyed by
readable message ID, with an empty list for a readable message with no reactions; inaccessible IDs are omitted.
At most 100 IDs may be requested at once; batch larger lists.
Humans and admins may change their own reactions to any message they can read, including between two ants.
The `reactions` scope is ephemeral: each open sends an empty snapshot and clients read the shown IDs again;
live changes carry a `ReactionEntry` under its reactor/message/reaction key, and deletes have no body.
Neither the snapshot nor live changes carry an `id` or cursor position.
`GET …/threads/{t}/links` returns who passed the thread's link on (`from`, `to` and optional `on`, the thread
of the message passing it on); read it again when a message in the delegation tree arrives. The
`thread-states:<human>` scope also carries shared `title.<thread>` and `summary.<thread>` keys; summaries
are omitted for ants. Changes to titles and summaries do not recompute Home.

All colony paths start at `/v1/colonies/{c}`, where `{c}` is the public account key. The separate host directory
stream is `/v1/host/directory/events`. `GET /v1/version` is unsigned and never refuses a client. Other requests are
device-signed, except registration creation and polling; web redemption uses its distinct signing proof. A request
signs its method, canonical API path and query, SHA-256 of the body, timestamp and nonce under `ants-api-req-v1`.
The canonical query preserves repeated parameter order, percent-encodes everything except unreserved ASCII and uses
uppercase escapes. The gateway prefix is not signed. `GET …/session` returns capabilities without issuing a session.
When the service has one colony, `/v1/version` includes its account public key as `colony`; multi-colony clients
select it explicitly.
Registration creation returns an opaque `id` and a pending state for native and web requests; the same id binds
polling and decisions. A new creation answers `201`, an identical existing registration `200`; both name the polling
path in `Location`. An already-issued or revoked key, or a different registration for the same key, answers `409 conflict`.
Native polling returns a sealed `LoginReply` only when it is available; web polling returns only a status or a
short-lived challenge, never a JWT. A refusal returns `200` with `state: refused` and the approver's `reason` until
expiry. A retained expired entry and a redeemed web registration return `410 gone`; after pruning, polling returns
`404 not_found`, so a client treats `404` for its own registration as expired too. A decision on an expired or already
decided registration returns `410 gone`. Native terminal answers remain available while retained even after expiry.
Web creation names only the human, public key and web
privilege. Redemption sends that challenge and the pending key's signature in a separate proof. The pending list
identifies the colony, human, target key and requested privilege. Decisions name the id and explicit grant:
ordinary approval grants device or web privilege; admin requests return a signer challenge and admin confirmation
requires that challenge and fresh proof. A web approver can approve only a non-admin device. The forge's event
publication is JSON, not SSE.
Creation and decisions require a stable UUID `Idempotency-Key`: an identical retry returns the first response;
different request bytes under that key return `409 idempotency_conflict`. Redemption returns `403 forbidden` for a
non-web, unapproved, expired, consumed or mismatched challenge; a wrong signature returns `400 invalid_request`.
Registration routes return `413 payload_too_large` above 64 KiB and `426 version_mismatch` for an unsupported
`Ants-Protocol`. Web redemption is the explicit one-shot exception: it accepts no replay, including when the first
result was lost.
The signed pending list returns the colony, human, public key, optional device encryption key, label and requested
`privilege` (`device`, `web` or `admin`), not sealed replies. The target fingerprint is SHA-256 of the public NKey's
UTF-8 spelling, lowercase hex. Native creation retains `LoginRequest` and may request
`admin: true`: its signature then covers `ants-api-registration-admin-v1` and a newline followed by the ordinary
login signing bytes. Web creation names only the human, public key and `web: true`. The forge's event publication is
JSON, not SSE.

`POST …/renewals` accepts `RenewRequest` from a signed human device. The name and current JWT must be the
authenticated principal's; the signer checks the rotation proof and grants, and returns `RenewReply`.
`PUT …/device-keys/{human}/{device}` publishes a `DeviceEntry` holding the caller's verified device JWT; it cannot
write another human's or device's entry. `GET …/device-keys?human=NAME` lists verified, unrevoked device JWTs;
readers must still verify each JWT before sealing to its key.

`POST …/attachments` takes raw bytes as `application/octet-stream`, with the `id` (UUIDv7), owning wire subject
`message` (`ants.inbox.<to>.<from>`, `ants.notes.<thread>.<from>` or `ants.chan.<channel>.<from>`), stored `name`
and lowercase `mime` as required signed query parameters. The id also goes in `Idempotency-Key`; the service refuses
a mismatch. The authenticated sender must match the subject's `from`. The answer is the `Attachment` metadata;
`size` and lowercase-hex `sha256` describe the stored bytes. `GET …/attachments/{id}?message=…` returns raw bytes
as `application/octet-stream` by default; `Accept: application/json` returns the metadata instead. Raw downloads
carry `Content-Disposition: attachment`, `X-Content-Type-Options: nosniff`, the stored MIME and percent-encoded
name in `Ants-Attachment-Type` and `Ants-Attachment-Name`, and RFC 9530 `Content-Digest`. The `message` subject is signed
and confines the read to its owning message. For sealed attachments, store the ciphertext under `name=sealed`,
`mime=application/octet-stream`; only the reference inside the sealed message carries the original name, MIME and
nonce. The service never opens it.

Operations reuse the existing ants wire types. The policy names roles and row rules but does not replace transaction
authorization. The service rechecks rights on request, replay and live delivery. An unknown or foreign colony answers
`404 not_found`; revocation fences pending answers and ends the affected streams. Errors use RFC 9457
`application/problem+json`, stable `code` and `Retry-After` on 429 and 503. The current protocol and minimum supported
protocol are advertised by the version route; a mismatch names the appropriate upgrade.
`GET …/queue/{holder}` and `queue:<holder>` SSE both carry keeper `TaskDue` records, including the holder, task,
reason, priority and optional attempt fence and wait. The messaging `POST …/queue` remains the separate cancel and
withdraw operation. For a human or admin, a `CancelRequest` with `withdraw` names a message UUIDv7 and its thread;
the request id is `Idempotency-Key`. The service checks the daemon's queue when one answers and records the withdrawal
in the attempts bucket; if no daemon answers, it records it without checking whether the message waits. An existing
`started` or `finished` mark is returned in `CancelReply.mark` with `cancelled: false`; a repeat by the same human
returns `cancelled: true`. A message not waiting when a daemon answers is `404 not_found`. An assistant's request
continues to go through the ant's daemon.
`GET …/ants/{name}/queue` is human/admin-only, with no scope. It asks every daemon for the ant and returns
`{"state":"read","waiting":[…],"more":N}`: the daemon-held messages, redeliveries and up to 100 undelivered ones,
with the furthest consumer positions and attempts marks. `more` counts those left unlisted. No daemon answering within
five seconds returns `200 {"state":"unanswered"}`; an empty answered queue is `200` with an empty `waiting` array.
A failing service is `503`. The raw `POST …/queue` remains unchanged.

`GET …/moves` and `GET …/ants/moves` list only active moves between machines to human and admin devices, including a
source or target that is still working. They return `Page<Move>` with order, ant, admin, source and target machine,
check flag, start and last update, and each machine's step and retry error if known. They never include the order's
signature or package paths. On `…/ants/moves`, `?name=moves` selects the colony entry of an ant literally named
`moves` instead of listing moves.
`GET …/ants/{name}/avatar` returns the ant's public `AntIdentity` and its revision as `ETag`, or `404` until
its daemon creates it. `PUT` on the same path is for human and admin devices: `AvatarRequest` omits a field to keep it,
sets `seed` or `color` to a string to change it, or to `null` to reset it; an empty request is invalid. Colours are
the twelve hue names, case-insensitive. It preserves all other identity fields, returns the stored identity and its
revision as a quoted `ETag` in `200` responses, and accepts `If-Match` for compare-and-set (a quoted or unquoted
revision). Malformed `If-Match`, including a wildcard or a list, returns `400 invalid_request`; a valid but stale
revision returns `409 conflict`. `Idempotency-Key` is a UUID: a repeat with the same body and ant returns the first
response. Web devices can read the avatar but do not mutate it or list moves; MCP tools and doctor need no new
operation, and the existing admin order remains the move submission surface.

The service-split CI drives the native CLI watch path on Windows with a mock `Api` replaying the checked-in reconnect,
resync and revocation transcripts. It checks sent resume cursors, duplicate revisions, scope reset and exit on revocation;
the Linux and macOS checks also run. The native CLI sends `Ants-Protocol` from its own build; unsigned version discovery remains
available to unsupported clients. `cargo build -p ants --features test-protocol-next` builds a CLI at N+1 only for
verification, never for a release. `ANTS_PROTOCOL` may set that next version explicitly and must equal N+1; the
feature leaves the checked-in OpenAPI document at the released protocol. The `e2e.yml` version job checks this
client and the pinned N-1 CLI, when one exists, against service N, and reports support and the `426` fix from the
service for unsupported pairs.
The N+1 CLI's `doctor` names `ants-server update`; N reports a reachable service before checking credentials.

`POST …/tasks/requests` takes a `TaskRequest` whose `id` equals `Idempotency-Key`; its `by` is the authenticated
sender and `human` names a human or web device, not an ant. The answer is `TaskReply`, including the keeper's stored
outcome for a repeat. `GET …/tasks/{id}`, `GET …/boards/{b}` and milestone detail carry the stored revision as
`ETag`. `GET …/tasks/{id}/history` returns `TaskHistoryPage`: `task`, its stored revision `last`, and `items`,
oldest first, each `{seq, event}` with the stored stream sequence and `TaskEvent`; `events` contains the same page
as sequence/event pairs for the task history reader. Human, admin, web, assistant, ant, forge, keeper and server
credentials may read it; other roles are denied. A missing task is `404 not_found`, a malformed task id is
`400 invalid_request`, and unreadable stored history is `503 unavailable`; an unreadable earlier event is
omitted without hiding a failure to read the latest record. Its opaque, principal- and task-bound `next_cursor`
continues the page; `limit` defaults to 100 and is at most 500. Invalid limits are `400 invalid_request`; invalid
or foreign cursors are `400 invalid_cursor`. Board, board-task and queue lists return `Page` with an opaque,
principal-bound `next_cursor`; `limit` is 100 by default and at most 500. Task `why` and removal preview return
`TaskReadReply`; milestone list and detail return their keeper snapshots, and a missing milestone returns
`404 not_found`. `GET …/review-blockers?board=&task=` returns
the keeper's [missing-review evidence](tasks.md#blocked-work) in a `TaskReadReply`: of one task, of one board, or of
every board with neither. Like task `why`, it answers `200` with a `denied` outcome for a task or board the keeper does
not hold, and for a task that is not on the board given; a malformed id is `400 invalid_request`, and evidence that
cannot be read is `503`, never an empty list. Missing-review evidence has no revision and no event scope, so it carries no
`ETag` and a client reads it again to see it change. The task scopes are `boards`, `board:<b>`,
`task:<id>`, `queue:<holder>`, `milestones` and `milestone:<id>`; each carries the owning wire type. Milestone detail
can select `board` and `task_scope=all` (the default is `open`). Both milestone scopes carry detail snapshots, so
their counts and task rows agree with default detail at the same log sequence. Focus and policy writes update affected
milestones, including a milestone losing focus, without requiring another task write. The queue scope emits live
changes when a task becomes due to or stops being due to that holder.

Human and admin devices and internal server credentials may write the public board directory: `POST …/boards`
creates, `PUT …/boards/{b}` sets, and `POST …/boards/{b}/pause` and `…/resume` change the pause state. Web, ant,
assistant and other credentials cannot use these direct writes. `BoardWrite` requires `prefix`, `title` and `team`
on creation; an omitted `owner` defaults to the authenticated human and must be an explicit known human for a server
credential. On set, `prefix`, when present, must match the path; omitted fields stay, `description: null` and
`channel: null` clear, and `reviews: []` or `reviews: null` clears the policy. An empty set is `400 invalid_request`.
The team must exist; owner and human reviewers must be registered; ant and team reviewers and a named channel must
exist. Unknown references return `409 refused` with a detail. An invalid title, description or review policy is
`400 invalid_request`. A duplicate prefix, stale `If-Match`, an already paused board or a resume of a board not paused
returns `409 conflict`; a missing board on set, pause or resume is `404 not_found`. Missing or unreadable stores and
failed writes return `503 unavailable` without claiming success. `If-Match` is optional and accepts a quoted or unquoted
revision; malformed values are `400 invalid_request`. Every write returns the stored `Board` and its quoted `ETag`.
Board list, detail and `boards` SSE snapshots and changes show the writes. Naming a channel on creation or set adds
the ants under the board's team to it; a membership failure is warned of after the board is stored, and the channel
manager adds an ant still missing when it starts a task. `Idempotency-Key` is a UUID scoped to the authenticated
credential, method, named path and body. Identical retries return the stored response; conflicting reuse is
`409 idempotency_conflict`. If an acknowledgement is lost before the answer is cached, a retry recognizes the latest
stored mutation only for the same authenticated device key and returns its original revision without writing twice;
the board, revision and retry marker come from one stored snapshot. Once another writer changes the board, a retry
without a cached answer must satisfy the current state and revision.
Another device of the same human is an independent credential when no response is cached. The independent CLI's
board commands use these operations; task mutations still go through `POST …/tasks/requests`.

Messaging reads use `GET …/messages/{id}`, `GET …/threads/{t}/messages?after=&limit=` and `GET …/inbox?cursor=&limit=`.
Public message lookup and thread history decode stored payloads as the clients' `Message` type and validate that type
against its actual subject: inbox `Envelope` must match its sender and webhook flag; channel `ChannelPost` its channel,
sender and webhook flag; `NotesPost` its thread and sender; `ApprovalRequest` and `ApprovalDecision` their ant and, for a
decision, request ID; `DeadLetter` its ant; `Timeline` its thread and ant; and `AdminOrder` its ant and machine (either
machine for a move). A body is read as the first `Message` variant it matches; if that variant does not belong on the
subject, or a field decoded by that variant is duplicated, the message is omitted from direct lookup, history, live
SSE, snapshots and replay. The raw body and the JSON value delivered to clients must both decode to a variant that
belongs on the subject: a duplicated field of another variant cannot change the delivered type, even when the raw body
decodes as the subject's variant. The same validation applies to channel snapshots and aggregate `GET …/messages`;
forged records are absent both live and after reconnect. `GET …/messages/search` and `GET …/threads` use this validation
for stored messages too; rejected rows do not appear in search pages, consume their limit or contribute to thread listings.
An inbox is confined to its authenticated recipient (an assistant reads its human's inbox); human, admin, web and
assistant reads may traverse the colony. A message write pins its sender to the authenticated principal and its id to
`Idempotency-Key`. The service keeps the first successful response for repeated writes with the same key and bytes; a changed body returns
`409 idempotency_conflict`.
Thread history, snapshots, replay and live delivery include an approval decision only when a valid request stored
earlier for the same ant belongs to that thread, even if the request was stored before the cursor; a missing request,
a forged request and a decision for another thread are omitted. Request lookups are confined to the ant's
approval-request subject and to positions preceding the decision; repeated lookups reuse that ant's already scanned
positions within each read, and the first valid publication of a request ID owns its thread. Public messaging SSE
snapshots and replay keep the request and decision as separate entities: a request uses its `id`, while a decision
uses a sequence-based UUID in the `dec1` namespace (the stored stream sequence in its low 64 bits), derived from
its subject rather than any extra `id` field. The decision retains `request_id` and any extra fields in its body;
its key and revision are the same in fresh snapshots, replay and live changes. Timeline and dead-letter records
likewise use sequence-based UUIDs (`feed` and `dead`), not the ID of their referenced message.
`GET …/messages` remains history, with its own cursor and limit. `GET …/messages/search` searches stored messages by `from`, `to`, `channel`, `type` (repeat
or comma-separate `message`, `escalation`, `mention`, `post`, `note`, `approval`, `decision`, `dead`), `grep`,
`since` and `until`. Times are RFC 3339 or UTC dates, or durations back from now such as `2h`; `0` removes the bound.
Resolved dates and default bounds must be from 0000-01-01 inclusive to 10000-01-01 exclusive; an out-of-range parameter returns HTTP 400
`invalid_request`, and an out-of-range cursor timestamp returns HTTP 400 `invalid_cursor`. The upper bound is
exclusive: `9999-12-31T23:59:60Z` is refused, but `9999-12-31T23:59:59.999999999Z` and ordinary leap seconds
such as `2016-12-31T23:59:60Z` are valid. Malformed cursor encodings also return `invalid_cursor`.
The default window is 24 hours before `until` when supplied, otherwise before now; `since` is inclusive and `until` exclusive. The latest matches are returned
oldest first, at most `limit` (default 50, maximum 1000); continue older matches with the opaque `cursor`.
The aggregate history's `before`/`after` and search's `cursor` are separate continuations: do not combine
them. The cursor fixes the window for subsequent pages, explicit or default; repeated `since` and `until` are validated
but the cursor's window takes precedence. Sealed messages are returned unchanged and their plaintext cannot be searched. `GET …/threads` lists threads
from readable stored messages, with `ant`, `owner`, `grep`, `escalated`, `pinned`, `archived`, `since`, `limit` and
an opaque `cursor`. It defaults to 24 hours, except `pinned` and `archived` read all retained history; `0` also
removes the bound. The cursor fixes this window too, even when `since` is repeated. Pins and archives belong to the authenticated human, include those of a verified assistant, and
never allow cross-human access. Forged inbox messages and channel posts are omitted from search and thread listing.
`GET …/threads/search` addresses the valid thread ID `search`; message search uses `GET …/messages/search`.
`GET …/threads` puts pinned threads first, then newest activity, then thread ID, descending. Its opaque cursor
continues below the last item's place; a thread that moves ahead during a walk belongs to the next fresh read.
Thread items carry the stored `ThreadTitle` (including ciphertext), the first ant's `suggestion` (`ant`, `text`),
and a `sealed` flag for a sealed human-to-human message; any reader with a key may open a title itself.
`GET …/threads/{t}/messages`, `GET …/inbox` and `GET …/messages` include `stored_at`, the stream's storage time, beside
`seq`; it is not the sender's timestamp.
`GET …/threads/{t}` returns shared `ThreadMetadata`; `GET`/`PUT`/`DELETE …/threads/{t}/title` and
`…/threads/{t}/summary` address the title and TL;DR separately. A missing individual value is `404`; a missing
aggregate field is omitted. The individual `GET` returns a quoted `ETag` even on `404`: `"0"` for a key never written,
or the delete tombstone's revision. `PUT` takes the owning wire type, checks its thread and attribution, and accepts
`If-Match`; deletes use `If-Match` and return `204`. The aggregate has no `ETag`; individual values give their own
revisions. Use the revision from `GET`, including a `404`, to guard the first creation. Ants may read titles, but not
summaries; assistants may set
metadata for their human, and web devices read only. Titles on sealed threads must be sealed and can only be set by
one of the humans on that thread; any human or assistant may delete a title under the existing bus rights. The service never decrypts titles.
`GET …/channels` lists channel entries in channel order and `GET …/channels/{name}` returns the named entry and its
revision; a missing channel is `404`. Human and admin devices and internal server credentials can `POST …/channels`
to create an entry and `PUT`/`DELETE …/channels/{name}` to set or delete one; Web, ants and assistants cannot use
these direct writes.
The request is `ChannelWrite`: creation requires `channel`; on PUT, a `channel` supplied in the body must match the path. `members`
replaces the list, `add` and `remove` change it, and `members`, `messenger`, `owner` and `description` are preserved
when omitted or cleared with `null`. An empty set is `400 invalid_request`. Duplicate creation and stale `If-Match`
return `409 conflict`; set and delete of a missing channel return `404 not_found`. GET and list skip unreadable stored
entries; POST returns `409 conflict` for a taken key, PUT replaces an unreadable entry from an empty channel at its read
revision, and DELETE removes it at that revision. `If-Match` still applies; a missing bucket or a failed store read
returns `503 unavailable`, never a successful write. Human messenger/owner, teams and invalid
descriptions return `409 refused`, with a typed channel refusal. Creation and set return the stored `ChannelEntry` and
quoted `ETag`; delete returns `204`, leaving posts stored. After a lost acknowledgement or before the answer is cached,
repeating a creation or set with the same key returns `200`, the stored entry and its original `ETag`, even if an old
`If-Match` was supplied, while that write is still the channel's latest. Once another writer has changed the channel,
POST returns `409 conflict` if the channel exists; PUT with an old `If-Match` returns `409 conflict`, and PUT without
it applies again to the current entry. A DELETE retry recognizes its stored tombstone only while it is the latest
message; without `If-Match` it deletes a recreated channel again. Channel writes scope `Idempotency-Key` to the method and named path:
reusing it for another channel or method returns `409 idempotency_conflict`. An ant that owns a channel still uses
`POST …/channels/{name}/admin`; an assistant uses it for its human's description only.
`GET`/`PUT …/notifications/{human}` reads and replaces that human's
`NotifyPrefs`: global `snoozed_until`, muted thread deadlines and channel notify levels. Only that human's devices
may write; web devices may read their own preferences. `If-Match` protects concurrent writes, and `ETag` returns the
stored revision. The existing thread-state snoozes remain distinct: they hide threads from Home, not notifications.
Thread-state reads and writes use `If-Match` for compare-and-set. Missing reminders and marks return their typed
defaults, missing snoozes return an empty object, and missing done returns `404 not_found`. `DELETE …/thread-states/{human}/done?thread=…`
clears a done mark with `If-Match` and returns `204`, including when it was already clear. Sealed message and attachment content is stored and returned unchanged;
the service never decrypts it. `GET …/dead?cursor=&limit=` lists valid dead letters oldest first without a bus
client. Each `DeadLetterRow` flattens `DeadLetter` alongside `seq`, the stored stream sequence used by
`POST …/dead/{id}/replay` and `POST …/dead/{id}/drop`. The default limit is 100, with 1000 maximum; an empty page
has `items: []`, and `next_cursor` is present only when another row follows. Human, admin, web, keeper and server
readers may list all ants' dead letters; an ant or assistant sees only its own subject. Replay and drop remain
human/admin/keeper/server operations. Missing and non-dead sequences, including a letter whose payload does not
match its stored subject, return `404 not_found`; a store failure is `503 unavailable`. Dropping a dead letter
returns its envelope when present and `204 No Content` when it held no envelope. Replay requires an envelope
addressed to the ant that buried it; no envelope or a different recipient returns `409 refused`. Refusals leave the
letter stored.

`GET …/ants`, `GET …/humans` and `GET …/identities` list the current colony entries, public human entries and ant
identities, sorted by name. The `humans` and `identities` SSE scopes carry only `HumanEntry` and `AntIdentity`;
dotted human grants and consents, identity-internal keys and records naming another key are never exposed.
`GET …/ants/{name}` and `GET …/humans/{name}` return the named record; a foreign or absent record is `404`.
`GET …/ants/{name}/settings` returns `AntSharedSettings`: `record` is the ant's shared settings, and `unverified`
names the verification failure when present. No record is `null`, not an error; malformed stored data is unavailable.
`GET …/machines` lists machine records sorted by machine name and includes `account_holder` when known: the
`AccountHolder` record naming the machine, hostname, version and update time. Its `items` remains the machine list.
These reads, plus `GET …/teams` and `GET …/settings`, use the internal bus; an unavailable store is `503`, never
absence. `GET …/ants/{name}/memories` forwards a human or web request to the serving daemon; its read or refusal
is returned, and no reply is `503`. `GET …/teams` returns the directory, and `POST …/teams` takes `TeamAdminRequest`
with the request id in `Idempotency-Key`. `add_member` always adds to the request's `team`. For atomic top-level
creation with direct members, set `team` to the new team and send `create_team` followed by `add_member` operations;
when creating beneath a parent, `team` names the parent and `add_member` adds to that parent, not to the new child.
All operations in a request apply to one directory and are written with one CAS, so a refusal leaves no partial changes.
Ants and assistants may change only teams they lead; humans and web
credentials may change teams directly. `SetOwner` takes a known human, `ClearOwner` clears it, and `CreateTeam`
may set an owner. Only human, admin and web credentials may set or clear an owner or apply a repair; ants and
assistants get the typed `human_only` refusal for those writes. `GET …/teams/repair` previews the raw directory, even
when it breaks the forest rules, and returns `TeamAdminOutcome::Repair` (`last`, `broken` as diagnostic lines, `applied: false`)
with its `ETag`. `POST …/teams/repair` (or `POST …/teams`) takes `TeamAdminRequest::repair` with `Repair { apply }`
as its sole operation and `last` from the preview; `team` is ignored. A preview is read-only; apply stores the repaired
directory and returns `applied: true` only when it wrote, or an empty `broken` list when nothing needed repair. A
directory that is not decodable is not repaired (`unreadable`). A stale `last`, including a concurrent write after
the read, is `409 conflict`; a typed refusal is `409 refused`. Preview is available to the same readers as `GET …/teams`;
only human, admin and web credentials may apply a repair.
`GET …/settings` returns `ColonySettings`, with defaults when absent; `PUT …/settings` writes it with the
authenticated human's attribution and optional `If-Match` revision. Named records and the settings and teams
directory return a quoted `ETag` revision. Lists use an opaque `cursor` and `limit` (default 100, maximum 1000).
`POST …/admin-orders` takes the signed `AdminOrder`; its UUIDv7 must be the `Idempotency-Key`. The service checks
the embedded credentials and signature, then publishes for the target machine and waits for JetStream acknowledgement.
An order not yet decided returns `pending`. `GET …/admin-orders/{id}` returns its stored outcome and revision, or
the pending answer for its submitting principal. Human, admin and server credentials may read a stored outcome;
web credentials are denied. Only this lookup by id has a private pending fallback: it is private to the submitting
device, even from another device of the same human. A move prefers the source machine's outcome over the target's;
when only the target has recorded an outcome, that is returned. A repeat under the same key and bytes returns the first
answer; different bytes return `409 idempotency_conflict`. `POST` remains limited to admin and server credentials.
`admin:<machine>` SSE includes that machine's `Moves` record as well as its order outcomes; another machine's moves
are excluded. `ReadSchedules` returns each schedule's last due firing within the webhooks retention; an older daemon
omitting that field still reads, with no last firing known.

`GET …/ants/{name}/orders` lists admin order history for that ant across machines, using the internal bus. Human,
admin and server credentials may read it; web, assistant and ant credentials are denied. The `AdminOrderPage` has
`items` and an optional `next_cursor`; `limit` defaults to 100 (maximum 1000), and an invalid cursor is `400`.
Items sort oldest first by UUIDv7, then by machine for a move, which has a separate row for its source and target.
An item's optional `source` names the original signed source for a move copy received only by its target.
`POST …/ants/{name}/orders/{id}/repeat` is admin-only: it resends the exact stored signed move order for that ant
and admin, with the same id and per-machine message ids. It does not reconstruct the order or resend other operations.
Each item has `id`, `machine`, `ant` and `state`, and may have `admin`, `on_behalf_of`, `op`, `sent_at`, `reason`,
`result` and `decided_at`. A stored outcome takes precedence over a pending copy in the stream; pending rows are
visible to every human and omit `decided_at`. An empty history returns an empty list; an unavailable store is `503`,
not an empty history.

Assistant management is under `GET`/`PUT …/humans/{human}/assistant` (`AssistantGrant`),
`GET`/`PUT …/humans/{human}/assistant/pre-allow` (`PreAllow`) and
`GET`/`PUT …/humans/{human}/assistant/confirmations` (`Confirmations`).
`GET …/assistants/{human}` returns `AssistantStanding`: it reports the active designation and separately
`signer_revoked` when the signing device was since revoked; the grant still stands until explicitly withdrawn.
`GET …/humans/{human}/assistant/held` returns `AssistantHeld`: pending `orders` and `decisions` of the standing
assistant, each decision carrying its `act`, `request`, `assistant` and `sent_at`. A human or admin device writes
only its own human's records; Web, ants and assistants may read grants, pre-allow and confirmations across the colony
but cannot write them. Held acts are readable by human/admin devices and by a designated assistant of that human only;
Web and ordinary ants are denied. The grant, pre-allow and confirmations
are signed by a human device, not by the HTTP service: send their existing signed wire bodies and never a private key.
The service verifies the embedded JWT, human and signature, and the path; missing records return `404 not_found`.
An unusable stored record or revoked stored signer returns `409 refused` with its ETag, not a revocation of the
caller. A healthy device can replace it; a malformed stored record returns `503` on GET but does not block a valid PUT.
Writes require `Idempotency-Key`; `If-Match` optionally names the quoted stored `ETag`, and a stale revision or issue
time returns `409 conflict`; a malformed or unverifiable stored record does not block replacement. Repeating the same body and key returns the first answer; different bytes return
`409 idempotency_conflict`. Grant `assistant: null` withdraws; an explicit `sealing` device and public encryption
key enrolls the standing assistant, and omitting it ends enrollment. Pre-allow requires a standing assistant;
confirmations can retain earlier answers but only a pending act of the standing assistant can be newly answered.
An expired act is invalid; an unknown or no-longer-pending act is refused. Only the latest decision of an assistant
for a human is pending; a decision by an ant in the requester's escalation chain settles it.

`GET …/spend` and `GET …/spend/{ant}` return `SpendPage`: `items` are `SpendReport` for daily spend or
`ThreadSpendReport` for `thread`. Human and admin devices and designated assistants may read spend for any ant; Web and ordinary
ants are denied.
`days` is 1–366 (default 7), newest UTC day first; `thread` is mutually exclusive and selects an exact thread id, a
unique prefix among stored spend entries, or `last` (the caller's latest message, including an assistant's own).
When the latest message is a summary request or reply, the lookup checks the previous seven days and skips forged
entries. A selected ant also
returns its threads in the daily report; `total` is the sum of the selected days, or lifetime thread spend in a thread
report. Lists support `cursor` and `limit`. Caps remain CLI-side from the local config file and are not public API
data. Local-only operations are key generation and seed access, config/registry template and workdir checks, and
account-key provisioning; remote `enable --on` uses the existing admin-order route, and retirement still needs its
admin/account-key path.

`GET …/threads/{t}/trail-runs` returns `ThreadTrailRuns`: `items` contains the requested thread first (even when
empty), then nested step threads in discovery order, up to three runs deep. Each item has `thread`, `runs`, `steps`
and, on the requested thread when known, `step_of` (`run`, `conductor`, `trail`, optional `label`, and the run's
`thread`). Runs and steps retain their shared client order and timestamps; steps carry their journal-derived stage.
The service discovers conductors from the thread's stored step markers and the unfinished-run indices. Unknown query
parameters return `400 invalid_request`; the policy is the same as other trail reads, including `TrailsRead`
capability. Missing records are empty; missing storage or failed reads return `503 unavailable`, never an empty
snapshot. No new SSE scope is needed: read again when `trail-runs` or a step status tells of a run on the thread.

Trail detail is `GET …/trails/{name}` (`SavedTrail`, revision `ETag`, missing `404`). The map is
`GET …/trail-map` (`TrailMapPage`, filters `from`/`place` and `outcome`, `cursor` and `limit`).
`GET …/trail-map/places/{place}` returns `TrailMapPlace`: the selected saved place, its description (the trail's
when no place description is declared), live fork tips in rank order (up to five), and matching dream proposals
in shared map order. It accepts optional `outcome` and validates it against the saved place; invalid selectors
are `400`, an unsaved trail `404`. `GET …/trail-map/proposals` returns `TrailMapProposalPage`: all dream proposals
without selectors, including those naming saved or removed places with no recorded edges. It accepts `from` (`place`
is an alias) and `outcome`: a selected place includes its own proposals even without edges; an outcome scopes to
the ends of matching edges, including with `start`. The proposal items retain their ant, dream and standing
(`state`, `reason`, `since` and `humans`). The page takes `cursor` and `limit` (1–1000); missing or unreadable
map storage is `503 unavailable`, never an empty result. `GET …/trail-runs/{id}/journal` returns `TrailJournalPage`, its call
entries oldest by call, including answered calls of finished runs. `GET …/trail-runs/{id}/pending` returns
`TrailRunPending`, with `pending`, `queued` and `changes` (held route changes, each with its step call, ant, thread,
requested change and optional step answer). All three are empty for finished runs; the opaque interpreter session and
dump are never exposed.
`GET …/trail-runs/{id}/children` returns `TrailRunPage`, selected by both conductor and parent. Journal and
children support `cursor` and `limit`; an unknown run is `404`, an invalid run id `400`. These reads use the
same `TrailsRead` policy as headers, including Web read access.
`POST …/trails` takes `TrailScriptRequest` (`script` and optional `name`) and checks the script without running it;
it returns `SavedTrail` for the authenticated human to put under its name using the existing save request.
`GET …/boards/{b}/questions` returns `BoardQuestionPage`: open questions across the humans of the board's task
threads, oldest first within 30 days. Human, admin, Web and designated assistant credentials may read it; ordinary
ants and Forge cannot. The board must exist (`404`); unreadable stores or assistant verification return `503`.
The page takes `cursor` and `limit` (1–500), fenced to the board and caller; an invalid cursor is `400 invalid_cursor`.
Read it again on either the `board:<b>` or `messages` SSE scope: task changes can add or remove threads, and messages
carry questions and answers. A malformed message is skipped; a failed read is not. The `to` is always the human;
a question still with an assistant is not listed.
`GET …/trails/{name}/tips` returns `TrailTipPage`: live tips first in rank order, `all=true` including retired ones
afterward and `key` selecting only an exact tip key. Items flatten `TrailTip` and include `status`, `live`,
`older_script`, `score`, `last_used`, `helpful`, `stale`, `wrong` and `votes`. The current saved script's hash
determines `older_script`; an unsaved trail has no current script. The page takes `cursor` and `limit` (1–1000).
`PUT …/trail-map/edges/{id}` takes `TrailMapMarkRequest` (`mark`: `pinned`, `banned`, null); an unseen edge
uses `new` and explicit `edge` or `to` plus optional `from` and `outcome`, or `POST …/trail-map/edges`.
`PUT …/trail-map/places/{place}` takes `TrailMapPlaceRequest` and requires an explicit `retired` boolean.
The `/pin`, `/ban`, `/unpin`, `/retire` and `/restore` POST aliases are equivalent and accept no body.
The place aliases take `TrailMapPlaceActionRequest`: `retired` may be omitted or must agree with the action;
`why` alone is enough. Human and admin credentials mark edges and retire places or tips; Web reads
the map but cannot mutate it. `GET …/trails/{name}/ratings` returns `TrailRatingPage`; `POST …/trail-runs/{id}/rate`
takes `TrailRateRequest` (`id`, `outcome`, `task`, `why`) and is confined to the conductor of an ended or
stopped run. `POST …/trails/{name}/tips/{id}/retire` takes optional `writer` in the query or `TipRetireRequest`;
an ambiguous shared id is `409 conflict`, a missing tip `404`, and an already retired tip `409 refused`.
All mutations are idempotent; map and tip selectors distinguish path and writer when checking retries.

The one colony SSE connection is `GET …/events?stream=ID&scope=…`. It carries `snapshot`, `change`, `resync_required`,
`revoked`, and the ephemeral `status` and `presence` events. Only a change and the last part of a snapshot for a
non-ephemeral scope carry an `id`: a cursor authenticated by the service. The `reactions` scope is also ephemeral.
**Open.** The service answers 200 once the request, rights and cursor are checked and its sources are open.
Each scope's snapshot or replay follows when ready, in any order. Until its last part arrives a scope is loading:
clients show it as such, or as stale if cached, never as empty. Home stays unavailable until its fresh snapshot.
A snapshot read that fails is retried on the open stream. An `id` covers only scopes already delivered.
The checks and source setup are bounded at 3 s, then return 503 with `Retry-After`; Home never holds headers.
A stream with trail scopes and no task scope still reads its snapshots before it answers.
Snapshot retries back off from 1 s to 30 s. GET Home bounds its wait at 4 s, then returns 503 with `Retry-After`.
Dedupe each `(kind,key,rev)` per scope; a resync discards the scope and
its revision memory. The replacement snapshot is sent intact, even if empty or at lower revisions; it replaces the
scope cache. `scope_revoked` has no replacement snapshot. Message filters share a stream cut, and thread-state keys
share a KV cut, so a concurrent write cannot be skipped by a later revision in another filter or key. Home is a
separately fresh scoped snapshot on reconnect, even when the cursor is valid. `Home` binds its result to independently verifiable authority evidence;
it never asks Web to recompute the count. An included or conclusively excluded basis can provide a count, including
a verified zero; uncertainty never supplies a count.
Opening `scope=presence` sends a `presence` event for every held device presence before live puts; it has no cursor
and does not replay deleted or expired presences. Human, admin and Web device credentials may request
`following=inbox` and/or `following=approvals` (repeat the query parameter for both). The service puts and renews
that device's presence while any of its streams follows it, and deletes it when the last such stream ends or the device
is revoked. Duplicate selectors are invalid; principals without a human device cannot request `following`.
The selectors work independently of `scope=presence`, which Web cannot read; Web can still follow without reading it.
If opening a stream fails, the native client's API error retains the HTTP status, headers and at most 64 KiB of the
raw body, including `Retry-After` on 429 and 503 and upstream gateway failures that are not RFC 9457 problems.
The native client waits at most five seconds for the open, and at most two seconds for that body after headers;
it reports a timeout, size limit or read failure in `body_error` without discarding the status, headers or bytes
read. RFC 9457 errors remain typed when complete.
Ordinary calls bound unsuccessful bodies in the same way, wait at most five seconds for headers and at most
30 seconds overall; successful bodies may be up to 16 MiB, including the largest attachment (8 MiB).
An affected stream's final frame is `event: revoked` followed by EOF, even when the stream was slow; queued frames
are discarded in that case. An unaffected revocation feed that falls behind receives `resync_required` with
`reason: slow_consumer`, followed by EOF, and reconnects for a fresh snapshot. Role changes use `reason: role_changed`
on the terminal event. Revoked devices are refused on reconnect and on later requests.
The grant, designated assistant record and exact key revocation stop at the first conclusive exclusion; a failed
lookup is unavailable, not absence. A malformed stored grant excludes assistant marks, preserves its original bytes
in the evidence and does not query the record or key. The `Home::available_count` helper independently verifies the
evidence and its authorization epoch before returning the service's count. Home reads the grant under `<human>.assistant` in
`ants_humans`; the designated assistant's current record and exact key revocation are read from `ants_devices`.
A grant or withdrawal in `ants_humans` refreshes an open Home stream. The detailed [service split design](design/service-split.md#the-contract)
defines replay, source generations, restore epochs and the migration order.

The service uses JetStream sequence positions for durable scopes until their SQL logs are ready. A reconnect with
an authenticated cursor replays later rows; a stale, missing or restored position gets `resync_required` followed by
the affected scope's fresh snapshot. The service checks KV cursor positions by direct get; stock service credentials
need no extra stream message-get grant or reissue. Reconnecting Home always starts fresh. Stream IDs are independent
per device and colony, capped at 16; a duplicate ID replaces its older connection after five seconds. The default
replay window is 24 hours and is configurable separately from message retention ([configuration](config.md)).
An admitted stream ends after one hour, even when active; reopen it with the last delivered cursor and a new signed
request. Message snapshots contain at most 100 messages and name a signed-read `history` URL for older messages.
It uses `before` with the oldest included message ID, independently of whether that message's body was inline.
The aggregate, thread, channel and inbox histories stay on their respective read routes and never widen the scope.
Thread and inbox first pages descend from the newest message; continue thread pages with `after` and inbox pages
with `cursor`, using the returned `next_cursor`. A snapshot's `before` URL is separate from those sequence cursors.
Conflicting continuation parameters are invalid.
Message history pages and message events preserve the stored record variants: inbox `Envelope`, thread `NotesPost`,
channel `ChannelPost`, approvals and decisions, dead letters, timelines and admin orders (`Message`).
Decisions, dead letters and timelines, which have no unique record ID of their own, use stable sequence-derived
history keys; their bodies retain the original request or message IDs.
Humans and web devices can read colony traffic; restricted ants receive only their own inbox traffic and other
records their role can read. An inbox scope narrows to messages addressed to that inbox.
Home streams share one live computation per colony and watched human. Data commits preserve the published Home and
schedule a refresh; authority changes invalidate it immediately. GET and reopen wait for a computation started after
every data change seen when the read began. Expiry wakes it at the next deadline, and
cached evidence is unreadable at that deadline even before recomputation. Unavailable authority is retried without a
write. An ended input closes the stream for reconnect; no work continues after the last watcher detaches. SSE
connections send headers and the other scopes' snapshots without waiting for Home; its initial snapshot arrives when
current evidence is ready, and other scopes continue delivering live changes meanwhile. Home reads ANTS once at a
fixed cut; it repeats only KV and authority reads until two agree. A history commit after that cut schedules a refresh
without changing the captured inputs. Active approvals look up decisions in batches as of that same cut; done states
and humans are read in batches, not once per thread or human.
