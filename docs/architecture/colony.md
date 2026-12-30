# Colony, identity and memory

Each daemon publishes a `ColonyEntry` at `<ant>` in `ants_colony` every 10 s (and immediately on state transitions), deleting it on clean exit (`30s` TTL, leaving no marker: a standby daemon watching an entry times its expiry from the entry's last put; `ants colony` marks entries without a heartbeat for 20 s as `stale`):

- **Identity & runtime:** `machine` (config `machine`, else the host name), daemon `instance`, `harness`, `agent` (`{name, version}` from ACP `initialize`), `model` (`{model, reasoning_effort, context}`), `workdir`, `capabilities`, `whoami`, `profile` (what the ant is good for, in its own words: the profile of its confirmed sense persona, in the first entry a daemon puts when read within 2 s as it starts, then put within a heartbeat of its confirmation and dropped with it; missing for an ant without sense or without a profile, [sense.md](../sense.md#persona-and-skills)), `sense_unkept` (why sense, the ant's provider, keeps none of its data on its machine, such as no host credentials on a server with authentication, the ant served without; put within a heartbeat of the daemon finding so and dropped once it keeps them; missing for an ant without sense and while sense keeps its data, [config.md](../config.md#providers)), `escalate_to`, `turn_budget` (the turns a thread gets from a human's message to the ant, as its daemon resolves its `turn_budget`; left out when 100), `sage` (the ant reviewing it, as its config and shared settings resolve it; missing for a sage and where reviews are off), `drift`, `version`, `perms`, `started_at`, `heartbeat_at`, `activity` (`idle` / `working`), `handling` count, live `harnesses` count, and `mcp` (`true` when the harness's protocol reports its MCP servers, which gates the ant view's mcp tab).
- **Task dispatch:** `dispatch: false` when the ant's resolved config starts no board tasks (messages only); absent when on, including for older daemons. A board's lead and `task why` report ready work and fired waits held by it, not attempts already running or parked. It does not make the inbox refuse messages.
- **Spend cap:** `spend_cap: {since, until}` reports the ant's own or shared daily cap, until 00:00 UTC, even when a fallback answers another harness hold. Readiness, a lead's held item and `ants colony` name it; it does not mean the daemon is unserved.
- **Hold states:** `signed_out` (`{since, sign_in?}`), `limited` (`{kind: "rate_limit" | "quota" | "model_unavailable" | "open_files", since, until}`; `open_files` is the machine's limit, the daemon out of open files), and `failing` (`{since, error}`), plus `fallback` (`{name, since}`) while one of the ant's `fallback` harnesses or models answers instead, and `paused` (`{since, by?}`: `by` names the admin whose order paused it) while `paused = true` holds it ([config.md](../config/pausing.md#pausing-an-ant)). `unserved` (`{since, error, retry_at}`) marks an entry the daemon puts, with an empty workload, while it cannot serve the ant, its serving having failed on a passing error ([config.md](../config.md#precedence-and-reload)): no inbox is read and messages wait queued until serving, tried again at `retry_at`, succeeds, the entry then replaced by the served one. It is put every 10 s while the daemon waits, and removed when the daemon stops meanwhile; a built-in ant gets none, so that another daemon serving it takes over.
- **Silent prompt:** `silent` (`{since, thread}`) while a prompt of the ant has shown no progress (no tool call, text, thought or plan) past its report limit: the oldest such prompt, `since` its last progress excluding time the daemon held it. The heartbeat publishes it when the stall report fires, clears it on progress, cancellation or completion, and notifies at once when the oldest changes. A prompt still waiting for a harness is not marked. Daemons not reporting it omit it.
- **Stopping:** `stopping` (a time) once the daemon stopped taking work to stop, while the prompts in hand finish. `accepting` stays unset until the inbox first reports, so a starting daemon is not shown as live but taking no work; `refusing_since` says since when `accepting` has been false. Daemons not reporting it omit it.
- **Memory pressure:** `memory_low` (`{since, available, max_harnesses}`) while the machine's available memory is below `[memory_pressure]` `min_available` ([config.md](../config/harnesses.md#memory-pressure)).

## Colony settings

What holds for every ant lives in one record, `colony` in `ants_colony_settings` (`ants_proto::ColonySettings`,
`ants_daemon::colony::settings`), made to hold later settings too: humans change it with `ants colony set`, `ants
colony` shows it, and a bus without it, or without the bucket, has each setting at its default.

- **Trails** (`trails`, default `required`): with the ant's own `trails` key ([config.md](../config/tasks.md#starting-tasks)),
  one of the switches of the trail rule for task attempts; any switch saying `optional` exempts the attempt, the
  colony's weighed before the ant's (`colony::settings::exemption`, `TrailSwitches`). A daemon reads the record at
  each attempt's start, one direct get with no watch or consumer, so an idle daemon holds nothing for it
  (`colony::settings::Reader`): within 3 s, else as last read, else at the defaults, which require trails. The rule is decided at the attempt's start (`tasks::dispatch::trail_rule`,
  after the task's kind and `no_trail`) and kept on the attempt ([Tasks](tasks.md#tasks)), so a switch changed meanwhile
  applies from the next attempt.
- **Navigator** (`navigator`, default none): the ant navigating every trail run in place of its conductor
  (`trail::navigation`, `Trails::navigator`), read through the same `Reader` each time a run starts waiting on its
  navigator; one no live colony entry serves, or a human, leaves the runs to their conductors
  ([trails.md](../trails.md#navigation)).

Per-ant prompt instructions and state isolation:

- `whoami` (`--whoami TEXT`): role description prepended to every prompt and published in `ants_colony` (keep secrets out; `route` matches `capabilities`, not `whoami`, and weighs a `profile` only to break a tie).
- `memory` and `tasks` (`--memory`, `--tasks`): private instructions prepended to every prompt.
- The provider's brief: in the first prompt of a session, after these instructions ([Briefs](providers.md#briefs)).
- `env` (`--env NAME=VALUE`): literal environment overrides passed to the harness and tool subprocesses (e.g. `BD_DB = "/srv/ants/dev-a/.bd/bd.db"`).

## Hosted accounts directory

`ants_proto::accounts` defines the [accounts directory](../design/accounts.md) separately from daemon presence.
A hosted person's JWT carries `ants-person:<uuidv7>`. Handles and team names share the rules in
`accounts::reserved`. Directory payloads contain public handles and identifiers, with no provider identities,
email addresses, OAuth tokens or private keys.

Writers use `SignedRecord::sign`. Readers use `SignedRecord::verify_slice` to authenticate the complete JSON
before decoding timestamps or payloads. The signature covers unknown fields, timestamp spellings and the
difference between omitted fields and explicit JSON nulls. Events use a snake-case
`type` discriminator. Verification checks version 1, a positive sequence, a pinned user NKey and the Ed25519 signature over
`ants-accounts-record-v1`, a newline and the canonical JSON envelope excluding the signature. Readers track
sequences per colony, person or service-colony pair across signer rotations. KV records and stream events
from the same change share a sequence.
