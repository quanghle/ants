# Providers

An ant's provider holds its identity, memories and work. Its `provider` setting ([config.md](../config.md#providers)) names built-in sense (crate `ants-sense`, the default), an external provider, an MCP server serving its tools alone, or none. Sense runs inside the daemon: one `Sense` serves all the ants of a daemon process, each call naming its ant. The daemon connects the ant's provider when the ant starts and hands it to the ant's MCP server, which serves its tools to every session of the ant ([MCP tools](mcp-tools.md#mcp-tools)); no harness needs configuring for them. The daemon also asks it for briefs and sends it lifecycle events. An ant served by another provider never reaches sense, so no sense id is minted in its home. An ant with none has no provider, its harness's own tools serving its memory and tasks.

Built-in sense implements the same interface (`ants_proto::provider::Provider`) that an external provider serves over the provider protocol, for tools, briefs, lifecycle events, wake requests, the memories view and export, so an ant changes providers by its setting alone. The rest is sense's alone, an ant having it only with sense, and the daemon reaches it through one module (`ants_daemon::sense`), the only one naming crate `ants-sense`: the data sense keeps of the ants a process serves and their event logs, the schedule of each ant's reminders, memory maintenance and dreams, the sage's answers to the reviews of those dreams, on a sage the reviews asked of it and its answers to them, with the tokens and cost each review thread spent as the spend ledger counts them (`<ant>.<thread>.spend`, [config.md](../config/limits.md#prompt-limits-and-spending-caps)) ([sense.md](../sense.md#dreams)), the skills it offers the ant's harness, the workdirs of the ant's threads through which it reaches the ant's files, the prompts running on the ant's threads, which the briefs of its other threads list ([sense.md](../sense.md#brief)), the profile of the ant's confirmed persona, which the daemon publishes in its colony entry, and the sense data a home keeps for an ant taking it over. A provider never reads an ant's messages, prompts or replies. It sees only:

- its own tool calls;
- the lifecycle events;
- what the ant passes it.

Built-in sense alone is also handed, for the briefs of the ant's other threads and without keeping them, who sent the message each running prompt of the ant handles and the message's first 160 characters.

Sense asks nothing of humans: no approvals, gates, review queues or notifications. What it gives an ant, what an operator sees of it and its limits are in [sense.md](../sense.md).

## Provider protocol

The protocol is JSON-RPC 2.0 over the provider process's standard input and output. Its types are in `ants_proto::provider`, pinned by the wire snapshots:

- Each message is one line: a compact JSON object in UTF-8 followed by `\n`.
- There are no batches.
- The provider writes its logs to standard error.

ants opens with `initialize`, whose params are:

- `protocol_versions`: the versions ants speaks, currently `[1]`;
- `capabilities`: what ants uses;
- `client`: `{name, version}`.

The provider answers with:

- `protocol_version`: one of those offered, the highest it speaks;
- `provider`: `{name, version}`;
- `capabilities`: what it implements.

Without a common version, the provider answers with error `-32002`. Both sides then use only the capabilities both declared. ants declares every capability, `wake` included. Sense declares `tools`, `context`, `events`, `wake`, `memories` and `export`.

| Method | Direction | Capability | Params | Result |
|---|---|---|---|---|
| `initialize` | ants → provider | — | `{protocol_versions, capabilities, client}` | `{protocol_version, provider, capabilities}` |
| `tools/list` | ants → provider | `tools` | none | `{tools: [{name, description, input_schema}]}` |
| `tools/call` | ants → provider | `tools` | `{name, arguments, context, format}` | `{text}` or `{json}`, with `is_error: true` for a refusal |
| `brief` | ants → provider | `context` | `{context, budget, reason}` | `{text}` |
| `event` | ants → provider | `events` | `{id, ant, identity, thread?, at, kind, …}` | `{}` |
| `memories` | ants → provider | `memories` | `{ant, identity}` | `{memories: [{key, content, section?, id?, kind?, scope?, trust?, title?, revision?, core?, triggers?}]}` |
| `export` | ants → provider | `export` | `{ant, identity}` | `{provider, data}` |
| `import` | ants → provider | `export` | `{ant, identity, export}` | `{}` |
| `wake` | provider → ants | `wake` | `{ant, thread?, text, id, replaces?, watcher?}` | `{thread}` |

Tools:

- A provider names its tools without a prefix: 1-32 characters of `a-z`, `0-9` and `_`. Its own name is 1-32 characters of `a-z`, `0-9` and `-`.
- ants serves each tool as `<provider>_<tool>` (`sense_recall`), adding a boolean `json` argument to its schema. `json: true` sets the call's `format` to `json`; otherwise the answer comes as brief text.
- The ants MCP server asks the provider for its tools at each `tools/list` (5 s bound), so a session listing them again sees a provider's tools come and go. A failing list leaves the provider's tools out and ants' own in place. A tool whose name is invalid, whose schema is not an object, or whose served name is one of ants' own tools is left out, logged once.
- A call answers within 30 s. One that does not reach the tool (the provider down or the capability not agreed), times out, or has no context yet (no message on the thread handled since the daemon started, or the ant's identity record absent or unreadable) fails with an `[ants]` line saying why. A refusal (`is_error`) fails with the provider's text; a `json` answer comes as structured content beside its JSON text.
- Sense serves at most 12 tools: `brief`, `remember`, `recall`, `vote`, `checkpoint`, `handoff`, `task`, `promise`, `remind`, `identity`, `skill` and `dream` ([sense.md](../sense.md#what-an-ant-gets)). Each brief of a session notes the session's harness, model and machine on the ant's card.

Calls and events:

- A tool call's and a brief's `context` is what ants knows of the call, never taken from the ant's text: `ant`, `identity` (the id of the ant's identity record), `thread`, `origin`, `harness`, `model`, `machine`, `repo` and `at`.
  - `origin` is `{by, channel?}`, where `by` is `{kind: "human" | "ant" | "webhook" | "review", user}` or `{kind: "provider", name}`. Its kinds, and whether the thread's text is trusted as coming from ants and humans of the bus (`Origin::trusted`):
    - `human`, `ant`: the human or ant who started the thread; trusted.
    - `provider`: a provider whose [wake request](#wake-requests) started it; trusted.
    - `webhook`: a webhook or schedule, relaying what came from outside the bus; untrusted.
    - `review`: the ant under review, on the review thread it starts with its sage, so sense's brief there shows the sage's relationship record and memories of that ant alone ([sense.md](../sense.md#brief)); untrusted, as the review's packet carries that ant's threads, webhooks' among them.
    - Later versions of ants may add kinds. A provider reads a kind it does not know as untrusted rather than refusing the call, brief or event: `ants_proto` reads it as `unknown`, its other fields dropped.
  - The daemon keeps each thread's origin from the messages it handles on it, taking for each, in this order: a provider's [wake request](#wake-requests) as the provider's; an ant's message, not a post nor relayed from a webhook, narrowed to the tools of a review (`REVIEW_ALLOW`) as a review of that ant; a webhook's or schedule's message, or one on a thread a webhook or schedule narrowed otherwise, as the webhook's (the ant passing such a thread on standing for it); a thread an ant started with a channel post as that ant's; one a human started as that human's, as is a message an assistant sends on a human's behalf; anything else as the sender's. A post's, or a resumed channel thread's, `channel` is its channel.
  - The first message's origin stays, except that a message from a webhook or schedule, or a review, makes a thread untrusted for good: a human's message or a wake later does not make it trusted again. So a thread a wake starts is the provider's, and a wake on an existing thread leaves its origin as it was. The daemon stores a thread's origin whenever it changes (`<ant>.<thread>.origin` in `ants_sessions`) before handling the message, and reads it back for a thread it has not settled since it started, so after a restart a thread a webhook reached stays untrusted and a tool call carries the origin before the thread's next message. With the origin it keeps the task of untrusted origin the ant was woken for on the thread (`untrusted_task`, set before the first such wake is handled), which leaves the origin as it is but makes the thread untrusted for good for the writes of the trail, task and team tools ([Tasks](tasks.md#tasks)). A [clone](../auth.md#cloning-an-ant-by-order) gets both, of the ant cloned, under its own keys, so it carries on with them as well.
  - `repo` is the remote of the git repository the thread's session works in, as `host/path` (no scheme, user, port or `.git`; `git@github.com:o/r.git` is `github.com/o/r`): remote `origin`, else the first with a URL, read from the repository's config file (a linked worktree's from its main repository) once as the session opens, without running git, so `insteadOf` rewrites and included files do not apply. It is left out outside a git repository or for one without a remote.
- `brief.budget` is in bytes of UTF-8, 8000 by default. `reason` is `started`, `loaded` or `rebuilt`.
- Event `kind`s, with what each adds:
  - `ant_added`, `ant_moved`, `ant_retired`, `ant_revived`;
  - `ant_renamed` (`from`);
  - `ant_cloned` (`from`, `from_identity`);
  - `thread_started` (`origin`; `repo`, the repository of the ant's working directory, named and left out as the context's `repo`);
  - `thread_done`, `thread_expired`;
  - `thread_planned` (`steps`, each `{content, status}`: the plan the prompt ended with);
  - `session_lost`;
  - `session_rebuilt` (`reason`: `lost` or `overflow`).
- Events are sent in order per ant and at least once; a repeat carries the same `id`. A provider acks a kind it does not know.
- A memories view entry's `key` names what it is and `content` holds its text, as `ants ant memories` shows them.
  Its typed fields, each left out when unknown or not applying, tell the same for a client to show without reading
  them out of the key: `section` (the part of the view), the `id`, `kind`, `scope`, `trust` (`self` or `untrusted`),
  `title` and `revision` of the item it shows, `core: true` for a core memory, and `triggers`, the rows of an entry
  listing reminders and watchers: each `id`, `kind` (`reminder` or `watcher`), `title` and `status`, and, when known,
  `revision`, `thread`, `trigger` (when it fires, in a line), `next_due`, `last_fired`, `commitment`,
  `failing_checks` and `last_error` ([sense.md](../sense.md#what-an-operator-sees-and-configures)).
- A wake request's `id` makes it idempotent; it names a thread, or none for a new one. Its optional `replaces` names
  the `id` of an earlier request of the provider's, whose message is withdrawn from the ant's queue unless taken up
  already.

| Error code | Meaning |
|---|---|
| `-32700`, `-32600`, `-32601`, `-32602`, `-32603` | JSON-RPC's parse error, invalid request, method not found (a method of a capability not implemented), invalid params (such as an unknown tool), internal error |
| `-32001` | The method's capability was not agreed at initialize |
| `-32002` | No common protocol version (`data.supported` lists the provider's) |
| `-32003` | Unavailable for now |
| `-32004` | The thread a wake request names is not one the ant has a session for |

## Briefs

When a session of a thread starts, is loaded (resumed after an idle stop or a restart) or is rebuilt (after a failed `session/load`, a clone, a session that ran in another harness or in a directory no longer the thread's, or a [context-window overflow](../config/harnesses.md#lost-sessions-and-context-window)), the daemon asks the ant's provider for its brief, `reason` telling which, when the provider agreed the `context` capability. The first prompt of the session then reads:

```text
[ants role dev-a]
Maintain the Rust backend.

[ants memory]
Use notes.

[ants tasks]
Use tickets.

[ants brief from sense]
The brief's text.

[ants] The earlier session of this thread could not be resumed, … (a rebuilt session only)
The thread's history (a rebuilt session only)

[ants message from alice]
The message.
```

- The message opens with `[ants message from <sender>]` whenever instructions, a brief or a thread's history come
  before it, so the harness tells the request from the context above it; a prompt carrying the message alone has no
  such line.
- The brief follows the configured instructions (`whoami`, `memory`, `tasks`), whichever of them the ant has, and comes before the history that seeds a rebuilt session. Later prompts of the session carry the instructions without it.
- A brief over its budget of 8000 bytes is cut on a character boundary, followed by `[ants] The brief was cut to its budget of 8000 bytes.` An empty brief adds nothing.
- A provider not answering within 5 s leaves the brief out, with `[ants] The sense brief is left out: no answer within 5s.` in its place; one failing leaves `… the provider failed (error <code>).`, and an identity record the daemon cannot read `… the ant's identity record cannot be read.` The prompt goes on either way. The wait runs alongside the reading of the message's attachments and does not count toward `prompt_timeout`.
- The brief's `context` is the one the provider's tool calls carry on the thread ([calls and events](#provider-protocol)).

## Lifecycle events

ants sends an ant's provider its lifecycle events only when both declared `events` at initialize, as sense does: it writes them on the ant's card and the thread's record ([sense.md](../sense.md#identity)). Each event carries the ant, the id of its identity record, the thread when there is one and the time, never a message, prompt or reply; a `thread_planned` event carries the harness's own plan.

| Kind | Sent when |
|---|---|
| `ant_added` | A daemon first serves the ant with a given identity id: a new ant, or a home given an ant of another id. |
| `ant_retired` | A retirement (`ants retire`, a manager's `retire_ant`, an admin order) marks the home `lifecycle/retired` before unlisting the ant; the daemon serving it sends the event once it stopped the ant and waits up to 10 s for the provider's ack before the ant leaves the colony, its credentials revoked once it left, or, when none was serving it, the daemon serving it again sends it first. The stopping daemon deletes its durable `chan-<ant>` and `done-<ant>` consumers. If none are serving the ant, the [retiring party](../auth.md#issuing-and-revoking-credentials) deletes any left behind after revocation. Serving it again creates them anew, so a thread marked done while it was retired is not told. Editing `config.toml` alone neither sends the retirement event nor deletes the consumers. |
| `ant_revived` | A daemon serves an ant whose home is marked retired. |
| `ant_cloned` | A clone order queues it in the clone's home, with the source ant and its identity id; the clone gets no `ant_added`. Sense forks the source's identity on it ([sense.md](../sense.md#identity)). |
| `ant_moved`, `ant_renamed` | `ants ant import` queues `ant_moved`, then `ant_renamed` under `--as`, in the new home; the ant gets no `ant_added`. No other rename exists, and a daemon of the same bus taking an ant over is not a move. |
| `thread_started` | A message comes on a thread the ant holds no session of, with the message's `origin` and the repository of the ant's working directory (`repo`). |
| `thread_expired` | A thread's worktree goes because its session expired (threads in worktrees only). |
| `thread_planned` | A prompt on the thread ends with a plan the harness reported: its steps as last reported (`steps`, each `{content, status}`, status `pending`, `in_progress` or `completed`), redacted and cut as a [timeline](../hooks.md#timeline-on-antstimelinethreadant) record keeps them. Sense keeps it in the thread's record and shows it in the brief ([sense.md](../sense.md#resume-registers-and-handoffs)). |
| `session_lost`, `session_rebuilt` | A stored session fails to resume and a new one starts (`lost`); the harness moves to a new session on a full context window (`overflow`). |
| `thread_done` | A thread the ant holds a session of is marked done (`ants thread done`, an assistant's `done_for_human`), at the time it was marked. Each marking puts its own `done.<thread>.<mark>` entry in `ants_threads`, kept 30 days, before the done state `done.<thread>`; the daemon hears each marking through the ant's durable consumer `done-<ant>`, filtered on `done.*.*`, one at a time, and acks it once the event is queued, so a thread marked done while no daemon served the ant is told once one does within those 30 days, unless the ant was retired meanwhile; a repeat carries the same id. A done state cleared (`ants thread undone`) or marked again tells nothing of its own and takes back no marking, even one not yet heard of; a thread marked done twice is told twice. |

Delivery:

- The daemon queues each event in the ant's home, `<home>/lifecycle/events.jsonl`, one JSON event per line, appended and synced before the event counts as sent. The file is rewritten without an event once the provider acked it, and removed when empty. Past 1,000 events, the oldest are dropped with a warning.
- Each ant's queue has a lock, a file and, while it holds events, a delivering task of its own, so storing or telling one ant's events waits for no other ant's; the file is read and written off the daemon's runtime thread. One event is in flight per ant, in queue order, waiting 30 s for each ack. While the provider is not connected or fails, the event is sent again, with the same `id`, after a backoff doubling from 1 s to 5 min. A provider answering `-32001` (events not agreed) gets none of the ant's queued events.
- A daemon starting to serve an ant reads the events left in the home's queue, also those another process queued there since it last served the ant (a clone, an import), those of an earlier name the home lists (`.sense/names`) told under the ant's current name. `lifecycle/identity` holds the identity id last told as added, and events a crash could repeat carry ids derived from what they tell (the ant and its identity, the thread and its first message), so the provider can drop the repeats.
- Clones and exports leave `lifecycle` out of the home they copy; clones leave `.sense` out too, exports keep only `.sense/id` of it.

## Wake requests

A provider's `wake` becomes a message to the ant, as a scheduled reminder or a trigger needs:

- **Who:** the ant's daemon serves the request only for an ant it serves whose provider is the caller. An ant this process does not serve (a standby, another machine's, or none) is `-32003`; a `thread` with no session of the ant is `-32004`; another provider's ant, an empty `id`, and blank text or text over 256 KiB are `-32602`.
- **The message:** sent as the ant to its own inbox (`ants.inbox.<ant>.<ant>`, which the ant's credentials publish already) with `provider` set to the provider's name, on the named thread or a new one, carrying the thread's recorded owner. Like a `handoff` it waits its turn rather than steering a running prompt, and the answer goes to the thread's human owner; on a thread no human owns, such as a new one, it stays on the thread's timeline, sent to nobody (`wake on a thread no human owns, answer kept on the thread` in `ants thread show`). `provider` holds only on a message from the ant to itself: the CLI and the thread's `origin` ([calls and events](#provider-protocol)) ignore it on any other. `ants thread show` and `ants chat` mark it `wake from <provider>`. The message carries the request's `id` as its `wake`, which holds only beside `provider` and is never copied into a reply or follow-up.
- **Idempotency:** the daemon records `<ant>.wake.<hash>` in `ants_attempts`, the hash a SHA-256 of provider and `id`, holding the thread and message id, before sending; a repeat within 7 days returns the same `{thread}` without sending again. A record not yet marked sent is sent again under the same message id, which the stream's 24 h duplicate window drops if it was stored. The record lives on the hub, so it outlasts restarts and a standby's takeover.
- **Replacing:** a request with `replaces`, the `id` of an earlier request of the provider's, withdraws that request's message just before its own is sent, as `ants withdraw` would, unless the ant took it up already: a watcher's wake replaces its previous one ([sense.md](../sense.md#watchers)). The record keeps what the withdrawal did (`replaced`: `withdrawn` with the message, or `kept`), so a repeat sends the same message.
- **Watchers:** a request's `watcher`, `{id, title, done?, output?, cut?}` (`output` at most 4 KiB, redacted and cut by the provider), goes on the message as its `watcher` part, which holds only beside `provider` on a message from the ant to itself and is never copied into a reply or follow-up. The daemon sets its `replaces` to the id of the message it withdrew for this request, only when its withdrawal won (a mark of its own found on a repeat counting as won), and to none when the earlier message was taken up, retried, finished or withdrawn by someone else; what a request carries there is ignored. A reader (`ants_client::entry::withdrawn_wakes`) hides a wake that a later one, not forged, from the same ant to itself, of the same watcher and on the same thread, names so; `ants chat` does.
- **Turns:** a wake carries a fresh turn budget and spends none of the thread's: it is prompted on a thread out of turns without an escalation, and its answer, if it goes to a human, spends nothing. Spending caps, narrowed tools and holds still apply, and the daemon takes at most 60 new wakes per ant per hour (`-32003` past that; repeats are free).
- **Own wakes:** the [dispatcher](tasks.md#dispatcher) wakes an ant the same way, as `ants`, a provider name no provider may take: on a thread it names, which may be new, with no session check; its marks and its share of the 60 an hour are the same.

## External providers

A daemon process runs each external provider once, for all its ants naming it, and connects each of those ants to it, each call naming its ant:

- The provider's command starts with piped standard input and output, in a process group of its own; its standard error goes to the daemon log, a line at most 1 KiB, and its last line says why it ended.
- ants initializes each run. A run whose output closes has 1 s to exit before its process group is killed; stopping a provider closes its input likewise.
- When a run ends, or fails to start or initialize, the next starts after a backoff from 1 s, doubling to 60 s, and back to 1 s after a run that lasted 60 s.
- While no run is up, the provider lists no tools, and calls fail with error `-32003`, `provider unavailable: <name> is down: <why>; restarting in <n> s` (or `is starting`, `is stopped`). An ant connecting while it is starting waits up to 5 s for it; past that the ant agrees on every capability the provider may declare, the calls of those the run does not declare failing with `-32001`.
- Its wake requests reach ants as any provider's do, named by its name in the config.
- A config reload stops the providers no ant names any more and restarts those whose definition changed.

With `protocol = "mcp"`, the command is an MCP server over stdio (newline-delimited JSON-RPC). ants requires `2026-07-28` and sends `server/discover`, then `tools/list`, following `nextCursor`, and `tools/call`, with protocol metadata on each request. Earlier MCP lifecycles are not negotiated. The server serves as a provider of `tools` alone (none if it declares no tools): each tool's name is lowercased, other characters than `a-z`, `0-9` and `_` becoming `_`, a name still invalid or taken skipped. A call's result is its text content, other content shown as `[<type> content]`, or its `structuredContent` when the call asked for `json`; `isError` becomes `is_error`. The ants tools server also requires `2026-07-28` over both stdio and HTTP.
