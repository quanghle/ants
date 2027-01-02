# Harnesses

Built-in ACP stdio harnesses live in `crates/ants-daemon/src/harnesses.toml`. None is a default: an ant names its harness, or the file's top-level `harness` does.

An ACP harness's command runs without a shell, in a process group of its own, speaking ACP on its stdin and stdout; its stderr goes to the daemon log at DEBUG. Once its connection ends, its stdin closes and it has 1 s to exit, then `SIGTERM` goes to its process group, and `SIGKILL` after 2 s more; one exiting with a failure on its own fails the connection with the last of its stderr (`<harness> exited with exit status: 1: …`). What it left running then ends as for a native CLI, such as commands it ran in the background in process groups of their own: it runs with `ANTS_SESSION` in its environment, its descendants are walked and recorded as each turn ends (its answer to `session/prompt`), and it is released alike ([Release](#harness-protocols)). A turn leaving commands running in the background keeps its idle harness past `idle_timeout` as a native CLI's does ([Background work](#harness-protocols)).

| Name | Command | Install | Sign-in | Runs tools unasked through |
|---|---|---|---|---|
| `copilot` | `copilot --acp --allow-all` | `npm install -g @github/copilot` | `copilot login` | `--allow-all` (agent mode, not autopilot) |
| `claude` | `claude-agent-acp` | `npm install -g @agentclientprotocol/claude-agent-acp` | `claude login` or `ANTHROPIC_API_KEY` | ACP mode `bypassPermissions` |
| `codex` | `codex-acp` | `npm install -g @agentclientprotocol/codex-acp` | `codex-acp login`, or `CODEX_API_KEY` / `OPENAI_API_KEY` | ACP mode `agent-full-access` (no approvals, no sandbox) |
| `antigravity` | `agy acp --disable-telemetry --dangerously-skip-permissions` | `curl -fsSL https://antigravity.google/cli/install.sh` piped to `bash` | `agy` (`agy acp --login`) or Gemini API key | `--dangerously-skip-permissions` |

**Built-in harnesses run their own tools unasked**, as does every harness of a [native protocol](#harness-protocols). Each built-in starts in its most permissive native setting, so its shell commands, edits and fetches never reach the daemon as tool requests: an ant's `allow` rules, tool approvals by humans or `escalate_to` ants, and [webhook and schedule narrowing](permissions.md#tool-permissions) do not apply to them. `ants daemon` logs a warning at start (and at the first prompt each webhook or schedule narrows), and `ants doctor` warns (`ant NAME tool permissions`), when an ant on such a harness sets allow rules other than `*`, has `escalate_to` ants, or is the destination of a narrowing webhook or schedule. Checks the daemon makes itself still apply: [prompt limits and spending caps](limits.md#prompt-limits-and-spending-caps), and the [branch push](permissions.md#tool-permissions) of `publish = "draft-pr"`. Run such ants in workdirs and accounts their harness may change freely, or set `tools = "ask"` ([below](#asking-ants-about-tools)).

- **Claude Code:** `bypassPermissions` is offered only when the adapter does not run as root (unless `IS_SANDBOX=1` is in its environment, e.g. `env = { IS_SANDBOX = "1" }` on the ant) and the Claude Code settings do not set `permissions.disableBypassPermissionsMode = "disable"`; otherwise sessions fail to start with the mode missing. Loads `CLAUDE.md`, `.claude/settings*.json` and hooks.
- **Codex:** reports MCP calls as `execute` titled `mcp.<server>.<tool>` (matched as `other:`). Loads `~/.codex/config.toml` and `AGENTS.md`. For an API key, set `env = { DEFAULT_AUTH_REQUEST = '{"methodId":"api-key"}' }` beside `CODEX_API_KEY` or `OPENAI_API_KEY`.
- **Antigravity:** loads `GEMINI.md`, `AGENTS.md` and `~/.gemini/antigravity-cli/settings.json`. Keychain login requires running the daemon as that OS user.
- **Skills:** an ant whose provider is sense offers its confirmed skills, `.sense/skills` in its home, to `copilot` as an extra skill directory (`COPILOT_SKILLS_DIRS`, after any it already names) and to `claude` as a local plugin (session `_meta`); `codex` and `antigravity` see them only in the brief ([sense.md](../sense.md#persona-and-skills)).

## Asking ants about tools

`tools` says how a harness's tools are approved: `"auto-approve"` (the default) runs them unasked as above, for the fewest approval requests; `"ask"` starts each session in the harness's own gated or automatic mode instead, which runs what that mode deems safe and puts the rest to the client, and sends every such tool request to ants: the ant's `allow` rules, then a human or its `escalate_to` ants ([Tool permissions](permissions.md#tool-permissions)), rejected after `approval_timeout`. Webhook and schedule narrowing apply too. Set it on an `[[ant]]` (for that ant, its fallbacks included) or in a `[harnesses.NAME]` definition (for every ant on it that sets none):

```toml
[[ant]]
name = "dev-a"
workdir = "~/src/repo-a"
harness = "claude"
tools = "ask"
allow = ["read", "search", "execute:cargo test*"]
escalate_to = ["lead"]
```

A definition's `ask` table names the `args` and/or `mode` a session starts with under `"ask"`, in place of its own; `bypass_permissions` does not apply then. The built-ins':

| Name | `ask` | Asks ants about |
|---|---|---|
| `copilot` | `{ args = ["--acp"] }` | what Copilot CLI's own rules do not allow: commands, edits, fetches, MCP tools |
| `claude` | `{ mode = "auto" }` | what Claude Code's auto-mode classifier does not run on its own (`acceptEdits` where the model lacks auto mode) |
| `codex` | `{ mode = "agent" }` | commands and edits outside the workspace sandbox, and network access |
| `antigravity` | none | refuses `"ask"`: it applies workspace reads and edits unasked even gated |

An ACP harness without `bypass_permissions` asks on its own `args` and `mode`; one with it and without `ask` refuses `"ask"`, as does every Antigravity harness. A refusal, by the ant's harness or one of its fallbacks, fails loading the config, naming it. For a [native protocol](#harness-protocols), the translator forwards what the CLI asks to ants rather than denying it; `ask` there names the CLI's own gated setting, such as Claude Code's `mode = "auto"`, or the definition's `mode` and `args` apply. The tools of the ants MCP servers run unasked on every native protocol.

To have a built-in ask before running tools without `tools`, redefine it whole under `[harnesses.NAME]` with a gated mode or without the permissive argument (a redefinition does not run tools unasked unless it sets `bypass_permissions = true`):

```toml
[harnesses.claude]
command = "claude-agent-acp"
mode = "default"                               # asks for edits and commands; `auto` approves internally
sign_in = "claude login"

[harnesses.codex]
command = "codex-acp"
mode = "read-only"                             # sandboxes reads unasked; asks before edits, network or unsandboxed commands
sign_in = "codex-acp login"

[harnesses.copilot]
command = "copilot"
args = ["--acp"]
sign_in = "copilot login"

[harnesses.antigravity]
command = "agy"
args = ["acp", "--disable-telemetry"]
mode = "default"
sign_in = "agy"
```

Even gated, Claude Code runs its built-in read-only tools (`Read`, `Grep`, `ls`, `echo`) and rules from `.claude/settings*.json` unasked, and the built-in `antigravity` (ACP) applies workspace reads/edits and its `settings.json` first.

**Reviews run gated.** A sage's review ([The sage](sage.md#the-sage)) runs in a session of its own started with the harness's `review` table in place of its `args` and `mode`: `copilot` drops `--allow-all` (`review = { args = ["--acp"] }`), `claude` takes mode `default` and `codex` mode `read-only`. The daemon rejects each tool request of that session outside the review's read-only rules, asking no one. `antigravity` sets no `review`, as it applies edits unasked even gated, so a sage on it declines reviews and the ant reviews the packet alone. A harness that asks before running tools reviews on its own `args` and `mode`; one running its tools unasked (`bypass_permissions`, or a native protocol) needs a `review` naming the arguments or mode that keep its tools read only or make it ask, else its sage declines reviews and `ants doctor` warns (`ant NAME reviews`). A redefinition of a built-in sets its own `review`; for a native protocol, `review` takes the CLI's own read-only setting, and a definition setting none takes its [protocol's](#harness-protocols) (Claude Code's `plan`, codex's `read-only`; `copilot-sdk` and `antigravity` have none). A redefinition replaces the built-in's quota and context-overflow phrases, `window` and `context` table too: copy those from `harnesses.toml` to keep them (it keeps `memory_files` and `reports`).

## Trail-gated attempts

A session serving a task attempt that needs a trail before development ([tasks.md](../tasks.md#where-it-shows)) runs so
that each tool call that edits or runs is checked against the attempt's gate, even where the harness approves its tools
itself. Until a run from the attempt's thread is linked to it, or, at a task of untrusted origin, it records a `no_trail` reason, such a call is refused
with the gate's reason; reads, searches and ants' own tools (which check their calls themselves) run.

| Harness | How the gate holds its tools |
|---|---|
| protocol `copilot-sdk` | the SDK's pre-tool hook, on every native and MCP tool, and its permission requests (`view`, `glob`, `grep`, `tool_search_tool` and the ants tools run) |
| protocol `claude` | a `PreToolUse` hook registered on Claude Code's control channel, called back before every tool call whatever the permission mode (`Read`, `Glob`, `Grep`, `ToolSearch` and `TodoWrite` run) |
| protocol `acp` with `gate` | the session starts with the `args` and/or `mode` of `gate` instead of its own, which ask ants before every tool call that edits or runs; the daemon rejects each one the gate refuses, and decides the others as the ant's `tools` says: approved when its harness runs its tools unasked, else by its `allow` rules and approvers |
| built-in `claude` | `gate = { mode = "default" }`: Claude Code's default mode asks before edits and commands; the ones its own rules deem read-only, such as `git status`, run unasked |
| protocol `antigravity` (not on Windows) | a `PreToolUse` command hook in the session's `.agents/hooks.json`, called by agy before every tool call, its subagents' too, edits and commands agy would apply unasked included: it asks ants' MCP server, which refuses each tool but file reads and searches (`read_file`, `view_file`, `list_dir`, `find_by_name`, `grep_search`), `list_resources`, `read_resource`, `exit_plan_mode` and the tools of the ants MCP server called through `call_mcp_tool`; see [Antigravity](#antigravity-protocol--antigravity) |
| protocol `codex` on Unix | a synchronous `PreToolUse` command hook checks each development call against the live attempt, even with approval policy `never` |
| built-in `copilot`, `codex` and `antigravity`; protocol `codex` outside Unix | none: a required attempt on them stalls |

Built-in `copilot` sets no `gate`: Copilot CLI's ACP adapter names an MCP tool in its permission request by the tool
alone, so ants' own tools cannot be told from others, and it ends the turn on a rejection; use protocol `copilot-sdk`
instead. A `gate` on a harness of a native protocol fails loading, as each checks its calls itself. A review's session
keeps its `review` variant, held to read-only tools already. `ants doctor` warns `ant NAME trail gate` for each primary
or fallback harness of a trail-required ant that cannot hold its tools, naming what to change.

## Custom harnesses

Define other ACP harnesses under `[harnesses.NAME]` in `config.toml` or `harnesses.d/*.toml`:

```toml
[harnesses.custom-acp]
command = "~/.local/bin/custom-acp"            # path if containing '/', else looked up on PATH
protocol = "acp"                               # default; see Harness protocols
args = ["--stdio", "--log-level", "warn"]
env = { CUSTOM_ACP_TELEMETRY = "off" }         # precedence: daemon env < harness env < ant env < --env
mode = "default"                               # session fails if harness lacks this mode
sign_in = "custom-acp login"                   # shown when signed out
bypass_permissions = false                     # default; true when args or mode make it run tools unasked (warns as above)
tools = "auto-approve"                         # default; "ask" sends its tool requests to ants (see Asking ants about tools)
ask = { mode = "default" }                     # args and/or mode of a session under tools = "ask"
review = { mode = "read-only" }                # args and/or mode of a sage's review session; see Reviews run gated
gate = { mode = "default" }                    # args and/or mode of a trail-gated attempt's session; see Trail-gated attempts
context_overflow = ["context too long"]        # extra context-overflow error substrings
rate_limited = ["slow down"]                   # extra rate-limit error substrings
quota_exhausted = ["monthly cap reached"]      # extra quota-exhausted error substrings
model_unavailable = ["model is down"]          # extra model-not-available error substrings
window = 200000                                # optional context window (tokens); sizes history seed
history_budget = 65536                         # optional history seed budget (bytes)
memory_files = ["AGENTS.md", "~/.custom/*.md"] # memory files an admin's read shows (see Memory files)
reports = ["tokens", "cost"]                 # what it reports of a prompt's spend; see Prompt limits and spending caps

[harnesses.custom-acp.context]
default = {}
large = { args = ["--context-window", "1m"], window = 1000000 }
huge = { model_suffix = "-1m", history_budget = 262144 }
```

### Optional MCP servers for ACP sessions

To have ants supply third-party MCP servers when it opens or loads a session, add `mcp_servers` to the ACP harness
definition. This key is available only for `protocol = "acp"`. Use unique, nonempty names made of ASCII letters,
digits, hyphens or underscores. `ants`, `ants_` and names beginning with `ants__` are reserved regardless of case because ACP tool
titles can identify them as the built-in server. This character set also avoids replacements some adapters make
when constructing tool titles.

```toml
[harnesses.custom-acp]
command = "custom-acp"
mcp_servers = [
    { type = "stdio", name = "local", command = "/usr/local/bin/local-mcp" },
    { type = "http", name = "remote", url = "https://example.org/mcp", headers = { Accept = "application/json" } },
]
```

Stdio servers take optional `args` and an optional `env` table. HTTP and legacy SSE (`type = "sse"`) take an
absolute HTTP or HTTPS URL and an optional `headers` table. The adapter must advertise the corresponding
capability for each HTTP or SSE server. The daemon applies its usual secret redaction to these environment and
header values and always redacts configured `Authorization` and `Proxy-Authorization` values. Harness readiness
probes run with no MCP servers.

If ACP session setup returns an internal error or rejects its parameters, ants retries that request once without the
optional servers. The retry keeps the required `ants` server, so its refusal still fails startup. A successful retry
logs a warning with the omitted servers and the ACP error code. The first prompt also names the omitted servers.
The next session tries its full list again. Unsupported HTTP or SSE servers are likewise logged and named in the
first prompt.

ACP v1 supplies a session-level result with no standard per-server status. A retry omits all optional servers sent
in the failed request, including any healthy ones. An adapter that reports success while a server fails, defers
connecting until the first prompt, or stalls until the handshake times out offers no setup error for this retry.
Servers loaded independently by the adapter, such as from its own user or workspace configuration, stay under its
control. Move a server into the harness's `mcp_servers` list to make it eligible for this retry.

## Harness protocols

`protocol` names what a definition's command speaks on stdio. The built-ins speak ACP.

| `protocol` | The command speaks |
|---|---|
| `acp` (default) | ACP: an agent or adapter the daemon drives directly, as described above |
| `claude` | Claude Code's stream-json (`claude -p --input-format stream-json --output-format stream-json`), from Claude Code 2.1.325 ([below](#claude-code-protocol--claude)) |
| `codex` | Codex's JSON-RPC app server (`codex app-server`); see [Codex](#codex-protocol--codex) |
| `antigravity` | Antigravity's headless stream-json (`agy --input-format stream-json --output-format stream-json`); see [Antigravity](#antigravity-protocol--antigravity) |
| `copilot-sdk` | Copilot CLI's JSON-RPC server (`copilot --server --stdio`) through the GitHub Copilot SDK ([below](#copilot-sdk-protocol--copilot-sdk)) |

Any other value fails loading the file defining the harness, naming that file.

**Protocol defaults.** A definition of a native protocol, under any name, takes that protocol's defaults for each of `memory_files`, `review`, `window` and `reports` it does not set (`crates/ants-daemon/src/protocols.toml`), rather than those of a built-in it may replace:

| `protocol` | `memory_files` | `review` | `window` | `reports` |
|---|---|---|---|---|
| `claude` | as built-in `claude` | `{ mode = "plan" }` | `200000` | tokens and cost |
| `codex` | as built-in `codex` | `{ mode = "read-only" }` | none | tokens |
| `copilot-sdk` | as built-in `copilot` | none: a sage on it declines reviews | none | tokens and cost |
| `antigravity` | as built-in `antigravity` | none: a sage on it declines reviews | none | tokens |

Every protocol other than `acp` is native: the daemon runs a translator in its own process that starts the definition's command and speaks the CLI's protocol to it, and ACP to the rest of the daemon. The command is found and started as for ACP (a path, else looked up on `PATH`, as `.exe`, `.cmd` or `.bat` on Windows, without a shell), with the protocol's own arguments before the definition's `args` and those of the ant's `context`, and the same environment layering. The rest works as for ACP:

- **Sessions:** the CLI's own session id is the one stored in `ants_sessions` and resumed after an idle stop or restart; a cloned thread forks the session where the CLI can fork one, else starts over from the thread's history. A fork whose cost totals start at its parent's (Claude Code, Copilot CLI, codex where its estimate of the fork does) has that base appended to its id, in micro-dollars (`<id>~<base>`), so that it reports only its own cost, after a restart too. A session the daemon leaves for a new one, on a [context-window retry](#lost-sessions-and-context-window), is closed (ACP `session/close`): the CLI process run for it alone ends (Claude Code, agy, whose private directory goes too), codex unloads its thread and Copilot CLI detaches it.
- **Settings:** the ant's `model` (with its `context`'s `model_suffix`) and `reasoning_effort` go to the CLI natively; unsupported values fail the session.
- **Errors:** the CLI's not-signed-in errors reach the daemon as ACP `auth_required` (`sign_in` names the command), and its provider limit, quota and context-overflow errors carry its message, HTTP status and retry hint, so [sign-in, limits](#sign-in-provider-limits-and-failures), [fallbacks](#fallbacks) and the [context-window retry](#lost-sessions-and-context-window) behave as for ACP. Credentials the provider refuses only at a prompt (a revoked or wrong API key, which still opens a session) stay refused where the translator can read them (Claude Code, codex, agy's Gemini API key): until they change, or the daemon restarts, opening a session fails `auth_required` too, so the sign-in check every 60 s keeps the harness signed out rather than finding it signed in for the next prompt to be refused again.
- **Updates and spend:** replies, reasoning, tool calls, plans, token usage and cost stream as status updates and count toward [caps](limits.md#prompt-limits-and-spending-caps). A reply carries all assistant messages of the prompt, including remarks before tools and the answer after them, in order. A change of ACP `messageId` separates messages with a blank line; chunks of the same message stay together, even across a tool call. With no message IDs, chunks stay together until a tool call starts; the next nonempty text is separated from the earlier text. Existing blank lines are kept, and leading harness retry notices are still omitted when an answer follows.
- **MCP:** each session gets the ants MCP server in the CLI's own per-run MCP configuration, never on its command line.
- **Skills:** for an ant whose provider is sense, the confirmed skills in `.sense/skills` of its home reach Claude Code as a plugin (`--plugin-dir` on `.sense`), codex as an extra skill root (`skills/extraRoots/set`) Copilot CLI as a session skill directory and agy as copies in its session's private directory ([Antigravity](#antigravity-protocol--antigravity)) ([sense.md](../sense.md#persona-and-skills)).
- **Checks:** `ants harness check` starts the CLI, completes its handshake and opens a session, naming the CLI and its version.
- **Cancel:** a cancelled prompt interrupts the CLI natively where the protocol can, else stops the CLI, the session resuming on the next message.
- **Background work:** a turn may end with commands it started still running in the background, in process groups of their own, as Claude Code runs a long check or a PR watcher the agent waits on. The daemon lists them as the turn ends. On Unix they are the processes descended from the CLI, or tagged with its run (below), outside the CLI's own process group, where its MCP servers stay, with what the tagged ones descend from and what they all started: a command started detached (`nohup`, a session of its own) counts as well. macOS hides the tag of its own programs (`sh`, `perl`, `sleep`), so there a program of its own that lost its parent, started since the turn before ended and works in the session's directory also counts; threads sharing a workdir may so count each other's. The CLI's own helpers never count on Unix, nor what they started, wherever they run: the stdio MCP servers of its sessions (the `ants mcp` bridge among them, matched by executable name and arguments) and the programs its protocol runs for itself (`codex-code-mode-host` for `codex`), which codex runs in process groups of their own for as long as its session lives. On Windows they are the processes in the CLI's job object (below) other than the CLI and console hosts (`conhost.exe`) that were not in it as the turn began, or that the turn before left running: what the CLI started before the turn, such as its MCP servers, or an ACP adapter's own CLI started with its session, does not count, while an MCP server first started during a turn counts as left running by it. The thread's idle harness is then kept past `idle_timeout` while one of them runs, logged at INFO with their pids and command lines (on Windows the paths of their executables), for up to `prompt_timeout` after the turn ended (as long as they run with `prompt_timeout = "0"`); it stops, ending them, once they ended or that passed, at once while [memory is low](#memory-pressure), and last when the pool must stop an idle harness to start another within `max_harnesses`, what runs read again before either on Unix. While a task's attempt is parked on them, another thread's message waits for a harness rather than stop theirs, up to the same limit (at most a day), but for a human's, which takes it when no other harness can stop. On a thread holding a task's live attempt, a turn that declared nothing leaves the task parked on them, and their exit, or a harness stop while they run, wakes the ant. An armed wait keeps following the selected processes across turns, including attributable Unix descendants after a launcher exits. A Claude Code timeout notice still reaches the thread. The usual deadlines, memory pressure, restarts, and pool limits continue to apply ([Attempts and turn ends](../architecture/tasks.md#attempts-and-turn-ends)).
- **Turns of the CLI's own:** a harness may run a turn of its own between prompts, as when a background command it started ends after the turn that started it. The daemon then sends the ant, as the ant itself on the thread, a message saying why, logged at INFO and marked `queue`, so it waits behind a prompt running on the thread rather than steering it; its answer goes to the thread's owner, else the default human, as for any message the ant sends itself. Where the harness runs that turn, the message's prompt takes it: it streams and answers with that turn's events, writing nothing to the harness. A daemon that did not see the turn start (another daemon, or after a restart) prompts the message as it is. By protocol:
  - `claude`: Claude Code reports a background task's status (`task_notification`), including timeouts, and then runs a turn of its own. The message carries the report (`[ants] Background command "…" completed (exit code 0); its output is in <file>.`). A message coming while that turn runs waits for its end.
  - `codex`: codex tells of a command a turn started that completes after the turn ended (`item/completed` of a `commandExecution`), and runs no turn of its own: the message (`[ants] Background command "…" completed (exit code 0); its output:` and the last 2000 bytes of the output) is prompted as it is, telling the model.
  - `copilot-sdk`: Copilot CLI ends the prompt at `assistant.idle` even while an attached shell runs; `session.idle` waits for that shell and the CLI's follow-up turn. When the shell completes after the prompt ended, that follow-up is reported as a turn of the CLI's own (`[ants] Background command "…" completed (exit code 0).`), and the prompt taking it streams and answers with its events without writing another prompt. The task's command wait still fires once from the pool; its wake and the CLI's notice do not double the turn's output.
  - `antigravity`: no message. agy's turn waits for the commands it started.
  - `acp`: an adapter's update of the agent's output (`session/update` of a message, a thought, a tool call or a plan) coming while no prompt and no opening of a session is pending starts a turn of its own, as claude-agent-acp runs one once a background task it started ended; the message is `[ants] <harness> started a turn of its own.`. The turn ends at a `usage_update` carrying `_claude/origin`, as claude-agent-acp ends each, else 30 s after its last update; the 8 latest turns no prompt took are kept. A message coming while that turn runs waits for its end before it is sent to the adapter, as on `claude`, the adapter's permission requests still answered meanwhile, and the turn stays for the message's prompt to take.
- **Cap on turns of the CLI's own:** the daemon sends an ant at most 60 such messages per hour, counted across its threads, as for its provider's [wakes](../architecture/providers.md#wake-requests). A turn the CLI starts of its own past that is logged at WARN and gets no message: its events are dropped, and a message coming while it runs is handled as during any turn of the CLI's own (on `claude` and `acp` it waits for the turn's end).
- **Release:** once a CLI process ends (its session closed, the CLI exited or was killed, a cancel stopped it, the daemon stopped), what it left running ends too, such as commands it ran in the background in process groups of their own (a lease keeper's `bd heartbeat` loop). On Unix the CLI's descendants are walked as each turn ends and as it is released, before it is told to exit, and each CLI process runs with `ANTS_SESSION=<daemon pid>.<daemon start>.<n>` in its environment, which what it starts inherits. At the release, the descendants walked that still run (by pid and start time) and every process of the daemon's user tagged with a CLI process released, or with a daemon no longer running, get `SIGTERM`, to their process group where they lead one, then `SIGKILL` after 2 s; each is logged at INFO with its pid and command line. The daemon keeps a record of the descendants walked of its CLI processes not released, `ants-<uid>/leftovers/<daemon pid>.<daemon start>` (a `<pid> <start>` line each) in the temporary directory (`$TMPDIR`, else `/tmp`; mode `0700`, no record kept where another user owns it or others may enter it), removed once every CLI process is released. As it starts, the daemon sweeps the same way, ending what a daemon stopped or killed left running: what is tagged with its CLI processes and what its record names, the record then removed. The processes of a daemon still running, and the daemon itself and the processes it runs under, are never ended. macOS hides the environment of its own programs (`sh`, `zsh`, `sleep`, `perl`) from other processes: there what such a program runs is found once its CLI died first only by a walk made before, at a turn's end, and so a command started after the last turn ended and orphaned when the CLI died may be left running. On Windows each CLI runs in a job object of its own, closed at the release, which ends what is left in it.
- **Steering:** Claude Code, codex, Copilot CLI and agy (except on Windows, where agy's prompt is cancelled and the message runs next) take a [steering message](limits.md#prompt-limits-and-spending-caps) into the running turn.

**Permissions are the CLI's own.** For a native protocol, `mode` names the CLI's own permission mode (each protocol accepts its own values; others fail loading), and `args` carry its other permission settings. The translator sends no tool request to ants and denies, with a logged warning, anything the CLI asks a human to approve, so no prompt waits on an approval. A native-protocol harness therefore runs its tools unasked: allow rules, approvals, `escalate_to` and webhook or schedule narrowing do not reach them, and `ants daemon` and `ants doctor` warn as for the built-ins, suggesting `tools = "ask"`. Under `tools = "ask"` ([Asking ants about tools](#asking-ants-about-tools)), the `claude`, `codex` and `copilot-sdk` translators send what the CLI asks to ants as a tool request instead, and answer the CLI with the decision; `antigravity` refuses it. Should the `copilot-sdk` CLI refuse a decision (an error answering it, such as a full disk), the prompt is cancelled at once, its reply ending with an `[ants]` line naming the error, as its tool call would otherwise wait for the decision forever; a CLI not ending the cancelled turn within 10 seconds fails the prompt with the error.

### Claude Code (`protocol = "claude"`)

```toml
[harnesses.claude-native]
command = "claude"
protocol = "claude"
mode = "acceptEdits"                                  # Claude Code's --permission-mode
args = ["--disallowedTools=WebFetch,WebSearch"]       # its other permission settings
sign_in = "claude login"
```

Each session runs one `claude -p --input-format stream-json --output-format stream-json --verbose
--include-partial-messages --thinking-display summarized --permission-prompts none --strict-mcp-config` process for its
life, in the ant's workdir, taking each prompt as a user message on stdin; the process exits when the session closes
(stdin closed, killed after 10 s). Claude Code 2.1.325 or later is required: an older one fails the session, naming its
version.

- **Sessions:** a new session's id is chosen up front (`--session-id`), a stored one resumes with `--resume`, and a
  cloned thread forks with `--resume <parent> --fork-session --session-id <new>`, the fork written at once, without a
  model call. A session that never ran a prompt has no transcript; resuming it starts a new session.
- **Settings:** `model` (with its `context`'s `model_suffix`, as `opus[1m]`) is passed as `--model`; `reasoning_effort`
  as `--effort` and must be `low`, `medium`, `high`, `xhigh` or `max`, else the session fails. An unknown model fails the
  first prompt with Claude Code's message. Another model or effort selected on an open session (ACP
  `session/set_config_option`) goes to the running process as Claude Code's `set_model` or `apply_flag_settings`
  (`effortLevel`), taking effect from its next model call; an unknown model fails the change with Claude Code's
  message, and an effort outside that list fails it unsent.
- **Permissions:** `mode` is `--permission-mode`: `default` (or `manual`), `acceptEdits`, `plan`, `auto`, `dontAsk` or
  `bypassPermissions`. With `--permission-prompts none`, a tool call Claude Code would ask a human about is denied at
  once (logged as a warning) and the turn goes on; under `tools = "ask"`, `--permission-prompts host
  --permission-prompt-tool stdio` has Claude Code ask the translator, which asks ants (set `ask = { mode = "auto" }` or
  another gated mode: in `bypassPermissions` nothing is asked, and since Claude Code 2.1.326 the calls it holds back even
  there, such as some `rm`, `cp` or `mv` commands aimed at the root or home directory, are denied). What runs unasked is decided by the mode, by permission flags in
  `args` (`--allowedTools`, `--disallowedTools`, `--tools`, `--settings` with `permissions` rules) and by Claude Code's
  own settings files (`~/.claude/settings.json`, the project's `.claude/settings*.json`; `--setting-sources` in `args`
  limits which load). The ants MCP server's tools are always allowed (`--allowedTools=mcp__ants`). Put a list-taking
  flag in its `--flag=value` form so that it does not take the arguments after it. `args` may not hold the flags the
  protocol passes itself (`--input-format`, `--output-format`, `--session-id`, `--resume`, `--continue`,
  `--fork-session`, `--no-session-persistence`, `--permission-mode`, `--permission-prompt-tool`,
  `--permission-prompts`): loading the file fails, naming it.
- **Trail gate:** a session serving a task attempt that needs a trail registers a `PreToolUse` hook in its
  `initialize` request; Claude Code calls it back (`hook_callback`) before each tool call, and the translator denies
  every call but `Read`, `Glob`, `Grep`, `ToolSearch`, `TodoWrite` and the ants tools (`mcp__ants__*`) with the gate's
  reason, naming the tools to call by their MCP names (`mcp__ants__find_trails`, `mcp__ants__run_trail`,
  `mcp__ants__task`), until the attempt has its trail, under any `mode`
  ([Trail-gated attempts](#trail-gated-attempts)). Other sessions register no hook.
- **MCP:** the ants MCP server is given over streamable HTTP on stdin (Claude Code's `mcp_set_servers`), never on the
  command line. `--strict-mcp-config` keeps other MCP servers out: those of `~/.claude.json`, the project's `.mcp.json`,
  plugins and claude.ai connectors. Add servers with `--mcp-config` in `args`, and allow their tools there
  (`--allowedTools=mcp__NAME`). The translator takes `--mcp-config` out of `args` (repeatable, `--mcp-config VALUE...`
  or `=VALUE`, each value inline JSON `{"mcpServers": {...}}` or a file of it, read at each start) and sets its servers
  on every session, new, resumed or forked, in the one `mcp_set_servers` with the ants servers, a later value's server
  overriding an earlier one of the same name and the ants servers overriding both; `ants ant mcp ANT` lists them.
  Invalid JSON, an unreadable file or refusal of the ants MCP server fails startup. For other servers refused by
  Claude Code, the daemon logs each name and error and lists the unavailable servers in the first prompt. The
  session continues without those servers. The next session tries all configured servers again.
- **Cancel:** Claude Code's `interrupt` ends the turn, the session going on; a turn not over 10 s later has its process
  killed, and the session resumes on the next message. Where Claude Code advertises `interrupt_cancel_queued_v1` in its
  `system/init` (as 2.1.331 does), the interrupt carries `cancel_queued`, dropping the steering messages written
  but not yet taken in, which would otherwise each run as a turn of their own after the cancelled one, and a prompt
  interrupted before its turn started ends at once.
- **Steering:** a steering message goes to stdin as a user message while the turn runs; Claude Code takes it between
  model calls, or after the turn's `result` as a turn of its own. The CLI runs with `--replay-user-messages` and
  `CLAUDE_CODE_EMIT_SESSION_STATE_EVENTS=1`, and the prompt ends once Claude Code reports itself idle with each steer
  replayed, its answer the text of every turn and its usage their sum.
- **Errors:** "Not logged in · Please run /login", an invalid API key or an expired login are `auth_required` (a
  Claude Code with neither a login nor an API key already fails opening a session, so `ants harness check` sees it;
  one refused at a prompt keeps sessions from opening until `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`,
  `CLAUDE_CODE_OAUTH_TOKEN` or `.credentials.json` in the configuration directory changes, a login kept in the macOS
  keychain excepted);
  plan, spend and credit limits ("You've hit your session limit", `billing_error`, a rejected `rate_limit_event`) are an
  exhausted quota, retried after its reset time when Claude Code gives one; other 429 and 529 answers are rate limits;
  "Prompt is too long" and the like are a context overflow.
- **Spend:** the cost is Claude Code's `total_cost_usd`, which it restores when a session resumes and which, since
  Claude Code 2.1.326, also counts its billed permission-classifier calls and model calls stopped or cut short; a fork's starts at its
  parent's, which the fork's stored id carries (`<id>~<base>`), so it reports only what it spent itself, after a
  restart too. The context window's use is that of the last model call. Prompts take text and images (base64 image
  blocks).
- **Environment:** unless the definition or the ant sets them, `CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1` (no
  telemetry, error reports or auto-updates), `CLAUDE_CODE_ENABLE_TODO_TOOLS=1` and `CLAUDE_CODE_ENABLE_TASKS=0` (the
  TodoWrite tool, whose todo list streams as the plan). `ANTHROPIC_API_KEY` in the environment takes precedence over a
  claude.ai login.

### Codex (`protocol = "codex"`)

The translator starts `codex app-server` (codex 0.169.0 or later; an older one fails the session, naming its version) with the definition's `args` after `app-server`, such as `-c KEY=VALUE` config overrides, and speaks its JSON-RPC on stdio: one server per harness session, hosting its threads.

```toml
[harnesses.codex-native]
command = "codex"
protocol = "codex"
mode = "workspace-write"                        # default; see below
sign_in = "codex login"
args = ["-c", "sandbox_workspace_write.network_access=true"]
env = { CODEX_HOME = "/srv/ants/codex" }        # optional: config, credentials and threads of its own
```

- **Sign-in:** at start the translator reads the account (`account/read`); none signed in, where the configured provider needs an OpenAI account, is `auth_required` (`codex login`). A turn the provider refuses with HTTP 401 (a revoked or wrong API key) or a failed token refresh is too, and since `account/read` still finds the stored account, sessions then fail `auth_required` until `auth.json` in `CODEX_HOME` changes (`codex login`; credentials kept in the OS keyring are not watched). `codex app-server` ignores `OPENAI_API_KEY` and `CODEX_API_KEY` in its environment: store a key with `printenv OPENAI_API_KEY | codex login --with-api-key`. `CODEX_HOME` selects the configuration and credentials, `~/.codex` by default.
- **`mode`** sets each thread's approval policy and sandbox; none asks, codex's OS sandbox being the restriction. Any other value fails loading.

    | `mode` | Approval policy | Sandbox |
    |---|---|---|
    | `workspace-write` (default) | `never` | `workspace-write`: writes in the workdir, `$TMPDIR` and `/tmp`; no network unless `sandbox_workspace_write.network_access` |
    | `read-only` | `never` | `read-only` |
    | `full-access` | `never` | `danger-full-access`: no sandbox |

  Both are sent on every thread start, resume and fork, so `approval_policy` and `sandbox_mode` from `config.toml` or `args` do not apply; `sandbox_workspace_write.*` settings do. What codex still asks (a command or file change approval, more permissions, an MCP elicitation, user input) is declined at once, logged. Under `tools = "ask"`, the approval policy is `on-request` with the mode's sandbox, and a command or file change approval goes to ants as an `execute` or `edit` tool request; the rest is still declined.
- **Trail gate:** On Unix, required attempts need Codex 0.177.4 or later and curl. The daemon checks the
  resolved feature settings and trusted hook on every opened, resumed or forked thread. Missing or conflicting settings prevent startup. A failed
  check blocks the call. File inspection, resource discovery and ants tools remain available under the usual
  MCP checks. Shell commands, patches and other MCP calls wait for evidence. Gated servers disable unified exec,
  code mode and subagents, and require server-prefixed MCP tool names. Approval policy and sandbox settings stay in effect
  ([Trail-gated attempts](#trail-gated-attempts)).
- **Model and effort:** the ant's `model` and `reasoning_effort` (as `model_reasoning_effort`) go with each thread start, resume and fork.
- **MCP:** the ants MCP server goes in the thread's own configuration (`mcp_servers.ants`: command, arguments, its token in `env`, `default_tools_approval_mode = "approve"` so its tools run unasked in the sandbox), sent in the request on stdin and again on resume and fork, as codex keeps none of it with a thread.
- **Sessions:** the thread id is the session id (a fork's with its parent's cost appended, where codex estimates one: `<id>~<base>`); resuming and cloning use `thread/resume` and `thread/fork`. Codex keeps a thread only once a turn has started in it, so resuming or forking one never prompted fails and the thread starts over from its history.
- **Cancel:** `turn/interrupt`; the turn ends as cancelled.
- **Steering:** `turn/steer` naming the running turn adds a steering message to it; one sent before the turn started, or after it was interrupted, is refused and waits.
- **Updates:** agent messages (set apart by blank lines) form the reply; reasoning summaries stream as thoughts; commands, file changes, MCP and dynamic tool calls, web searches and image views as tool calls; a compaction of the context as a tool call of kind `other`, `Compact the context`, completed once codex has compacted; plan updates as plans.
- **Spend:** token usage counts toward token caps. After each turn that does not fail, the translator reads the thread's usage (`account/usage/read`, waiting up to 5 s): the cost is codex's estimate of the thread's cost in US dollars, which counts toward cost caps. Codex estimates it only with a ChatGPT sign-in; otherwise, or when the read fails, the turn reports no cost. A definition of protocol `codex` takes `reports = ["tokens"]`, so a cost cap on it is warned of as tripping only signed in with ChatGPT; one signed in with ChatGPT sets `reports = ["tokens", "cost"]` to say so. A failed turn's cost counts with the next estimate. A fork's estimate starting at its parent's is read as the fork opens and carried in its id, so that the fork reports only its own cost, after a restart too.
- **Errors:** a context-window error is a context overflow; a usage limit is an exhausted quota, retried after the latest reset of a rate-limit window codex reported used up (ChatGPT sign-in only: the rate limits are read as the server starts, `account/rateLimits/read`, without waiting for the answer, and updated as turns report them); a rate limit or HTTP 429 is a rate limit, as are an overloaded server and capacity errors.


### Antigravity (`protocol = "antigravity"`)

Runs Antigravity CLI 1.5.27 or later headless, one `agy` process per session, as `agy --input-format stream-json --output-format stream-json --disable-slash-commands --settings FILE [--add-dir DIR] [--model MODEL] [--effort EFFORT] [--conversation ID]` followed by the definition's `args`. The environment gets `AGY_CLI_DISABLE_AUTO_UPDATE=true` unless the definition or the ant sets it (agy otherwise replaces its own binary in the background). `ants harness check` names it `agy` with the version `agy --version` prints; an older agy fails the check. 1.5.27 is the first agy that holds every tool a `PreToolUse` hook denies, which the [trail gate](#trail-gated-attempts) relies on.

- **Arguments:** flags the protocol sets or that change how agy speaks (`--input-format`, `--output-format`, `--conversation` and its aliases `--resume`/`-r` (agy 1.5.16), `--continue`/`-c`, `--print`/`-p`/`--prompt`, `--prompt-interactive`/`-i`, `--print-timeout`) fail loading the definition. A prompt starting with `/` reaches the model as typed.
- **Settings:** agy reads only the last `--settings` given, so the definition's own `--settings` (inline JSON, else a file relative to the session's directory) is taken out of its arguments and merged into the session's settings file, with `mode` as `toolPermission` and an allow rule `mcp(NAME/*)` for each ants MCP server.
- **`mode`:** agy's tool permission mode (`toolPermission`): `request-review` (agy's default when unset), `proceed-in-sandbox`, `always-proceed` or `strict`; anything else fails loading. Headless agy asks no one: a tool its settings would ask about is denied at once and ends the turn, the reply being what agy said until then, and each denial is logged as a warning. Antigravity refuses `tools = "ask"`. `--dangerously-skip-permissions` in `args` approves every tool, allow, ask and deny rules (`permissions` in `--settings`, such as `command(git)` or `write_file(src/)`) restrict them, and `--mode accept-edits` or `--mode plan` sets agy's agent mode.
- **Sign-in:** `agy` run once on a terminal (a Google account), or a Gemini API key: `GEMINI_API_KEY` in `env` with `--settings '{"modelProvider": "gemini"}'`. Signed out, agy fails the session at once (`authentication failed or timed out`). agy opens a session with any API key, rejecting a wrong or revoked one only at a prompt (`API key not valid`), which counts as signed out; where agy's settings choose `"modelProvider": "gemini"` (the definition's `--settings`, else `~/.gemini/antigravity-cli/settings.json`; a settings file relative to the session's directory counts as choosing it), sessions then fail `auth_required` until `GEMINI_API_KEY` changes.
- **Private directory:** each session gets a directory of its own (mode 0700 under the system's temporary directory, removed with the session) holding its settings file and, given to agy with `--add-dir` (which also makes it part of the session's workspace), its `.agents/mcp_config.json`, `.agents/hooks.json` and `.agents/skills`. The directory is added on Linux and macOS always, on Windows only with MCP servers or skills.
- **MCP:** ants' MCP server, over HTTP, goes in `.agents/mcp_config.json` of the private directory. Its tools load lazily (agy's `call_mcp_tool`) and each call may take up to 31 minutes.
- **Skills:** for an ant whose provider is sense, each skill in `.sense/skills` (a directory holding a `SKILL.md`) is copied into `.agents/skills` of the private directory as agy starts, again at each start after a cancel or failure, as agy loads no skill through a symbolic link; agy lists them to the model, which reads a skill's `SKILL.md` when it applies. A skill added or changed while agy runs reaches it at its next start.
- **Sessions:** the session id is agy's conversation id, resumed with `--conversation`. agy opens a new conversation for an id it does not have; that counts as a failed `session/load`, and the thread's history seeds the new conversation. agy cannot fork: a cloned thread starts over from the history.
- **Model and effort:** `model` goes to `--model` (the slugs of `agy models`, such as `gemini-3.1-pro-high`), `reasoning_effort` to `--effort` (`low`, `medium`, `high`, `xhigh` or `max`); an unknown model or a conflicting pair fails the session.
- **Updates:** reply text streams as agy writes it; tool and subagent steps are tool calls; agy streams no reasoning. A prompt's tokens are the sum of its steps' (agy's own totals cover the whole conversation); agy reports no cost.
- **Errors:** a failed turn ends the process; its error and agy's `AGY_ERROR` stderr line are classified: HTTP 429 or `RESOURCE_EXHAUSTED` as a rate limit (or a quota, by its wording, with its retry hint), "exceeds the maximum number of tokens allowed" as a context overflow, and a too-low AI credits balance or a daily quota as an exhausted quota.
- **Cancel:** SIGINT, on which agy ends the turn and exits; the next prompt starts agy again on the conversation, which keeps the cancelled prompt but not its partial answer. On Windows the process is stopped instead.
- **Trail gate:** a session serving a [trail-required attempt](#trail-gated-attempts) also gets a `PreToolUse` hook in `.agents/hooks.json` (`sh` and `curl`, so not on Windows, where such a session fails to open), matching every tool, in a group named by a key made anew for each session, as agy merges the groups of a workspace's `hooks.json` over a session's by name and a workspace group of the same name with `"enabled": false` would switch the gate off. The hook posts agy's input, with the session's bearer token read from a file of the private directory (mode 0600; the token is not in `hooks.json`), through `curl` without proxy so the token goes to the daemon alone, to `/mcp/gate` of the daemon's MCP server, which answers `allow` or `deny` with the gate's reason from the attempt on the session's thread. agy fails open when a hook errors, times out or prints what it cannot read, so the command prints an explicit `deny` whenever the daemon gives no answer (unreachable, a non-200 status, an empty body) and gives up after 20 seconds, inside the hook's 25. The model gets the reason as the tool's error and the turn goes on. The allow-list holds because tool names differ by model: before the trail agy runs only the tools of the table above, and a tool ants does not know is refused. A `hooks.json` of the user or the workspace cannot open the gate: agy 1.5.27 keeps a `deny` against another hook's `allow`, `permissionOverrides` included. Known limits: another hook can rewrite an allowed tool call's arguments (`overwrite`), and an organization's required hooks (agy's `admin_settings.json`) apply as the organization sets them.
- **Steering:** `.agents/hooks.json` gives agy a `PreInvocation` hook (`sh`, so not on Windows, where a steering message cancels the prompt and runs next), which agy runs before each model call. A steering message goes into a steer file of the conversation in the private directory, which the hook takes once and prints as `injectSteps`, so it reaches the model as user input before its next call; a subagent's calls, of another conversation, take none. A message the turn ends before the hook took runs as a turn of its own, and the prompt ends after it, its answer the text of both turns and its usage their sum. Writing a user line to agy's stdin while a turn runs would only queue the next turn.
- **Attachments:** text only: attached files are named in the prompt.

```toml
[harnesses.agy]
command = "agy"
protocol = "antigravity"
sign_in = "agy"
mode = "request-review"
args = ["--settings", '{"permissions": {"allow": ["command(git)", "command(cargo)"]}}', "--mode", "accept-edits"]
memory_files = ["GEMINI.md", "AGENTS.md", ".agent/rules/*.md", "~/.gemini/GEMINI.md"]
```

### Copilot SDK (`protocol = "copilot-sdk"`)

`protocol = "copilot-sdk"` runs Copilot CLI's JSON-RPC server, `copilot --server --stdio --no-auto-update --disable-client-telemetry` followed by the definition's `args`, one CLI per harness process, and drives it through the GitHub Copilot SDK for Rust (copilot-sdk 2.0.8, linked without its features: it neither downloads a CLI nor adds a TLS or HTTP client). The CLI must speak the SDK's protocol version (4, as Copilot CLI 1.0.114 does; 1.0.112 and earlier speak 3); another fails the start, naming the CLI's version and protocol and the SDK's.

- **Tools:** the CLI's server ignores tool and permission flags on its command line, so the translator takes `--available-tools` and `--excluded-tools` out of `args` (the definition's and those of its `context` values) and sets them on every session. A tool not available does not exist for the model, so nothing asks about it. The flag is followed by tool names as separate arguments, comma-separated, or after `=` (`--excluded-tools=bash,read_bash`); each tool is named on its own (excluding `bash` leaves `read_bash`, which reads the output of a shell still running); a source-qualified name (`builtin:view`, `mcp:ants-ask_ant`, `mcp:*`, `custom:*`) matches tools of that source only; a bare `*` fails loading, and so do `--allow-tool` and `--deny-tool`. An `--available-tools` list leaves out the ants tools unless it names them (`mcp:*`, or each `ants-<tool>`). A name the CLI does not know is ignored, the CLI noting it in its session events. The other `args` go to the CLI's command line.
- **Permissions:** every permission request of the CLI (a shell command, a file write, an MCP tool, a path or URL outside the working directory) is approved, the tools left being those the definition enables; one that managed policy reserves to a human is denied, with a logged warning. Under `tools = "ask"`, each request other than those goes to ants as a tool request (`execute` for a shell command, `edit` for a write, `read`, `fetch` for a URL, else `other`, an MCP tool titled `<server>/<tool>`) and is approved or rejected as decided, except for the tools of the ants MCP servers, which run unasked as on the `claude` and `codex` protocols. `mode` fails loading: the SDK has no permission mode to select.
- **Settings:** the ant's `model` and `reasoning_effort` are set on each session; a `context` value whose `args` hold `--context TIER` (`default`, `long_context`) sets the session's context tier. A model the account cannot use fails the session.
- **Fusion routing:** set `fusion_tier = "standard"`, `"high"` or `"max"` in a non-templated `[[ant]]` entry. An omitted `model` selects `auto` when a tier is set. For a template-managed worker, the operator instead approves an exact ant name and tier under `fusion_tiers` in `[[ant_template]]`; only that worker may explicitly select `auto` or `fusion` in a named-only template, and an optional local `fusion_tier` must equal the approved tier ([Ant templates](templates.md#operator-approved-copilot-fusion)). The tier applies to `auto` and `fusion` on create, resume, fork and model switch. A named model uses its own routing and the tier applies again on switching back to `auto` or `fusion`. Copilot CLI must advertise the tier as enabled for the signed-in account. High and Max are advertised as `hydrafusion` and `hydrafusion-max` in Copilot CLI 1.0.128. Set the tier in the ant entry to control SDK sessions whose server ignores the command-line `--auto-tier` default; the template policy supplies it for a managed worker with an explicit model.
- **Sessions:** a new session gets an id the translator chooses; `session/load` resumes the CLI's session by id and a cloned thread forks it with the CLI's own fork, whose AI credits start at its parent's (read from the CLI's `session.usage.getMetrics` and carried in the fork's stored id, so the fork reports only its own cost). Sessions are kept under the CLI's `COPILOT_HOME` (default `~/.copilot`).
- **Session event store:** a `session.error` of type `persistence` fails the prompt immediately, with the CLI's message (for example, `ENOSPC` appending `events.jsonl`); it needs no idle event. A failure reported during resume is not dropped, and `assistant.idle` (or `session.idle` without it) allows 1 s for the CLI's asynchronous persistence failure without waiting for attached shells. If `session.send` does not answer or returns a message id but no user, model or tool progress follows within 30 s, the prompt fails naming the session and the event store to check instead of holding a harness until the prompt limit.
- **MCP:** each session gets the ants MCP server (stdio, or HTTP with its bearer header) in its session configuration, never on the command line; the model sees its tools as `ants-<tool>`, such as `ants-ask_ant`. The CLI never retries a server whose connection failed, leaving its tools out for the rest of the session, so before each prompt the translator lists the session's servers (`session.mcp.list`): an ants server listed as failed, or not listed, is restarted once with its configuration (`session.mcp.restartServer`), and one still connecting is waited for, all within 15 s, the CLI's answers included. A listing that times out is retried once after 5 s in the same session, with a fresh 15 s window; if it still does not answer, the prompt goes to a new session, which gets the same retry. Thus a listing that stays silent is bounded at 70 s across the two sessions, plus session setup and history work. An error answer such as an unsupported method is logged and lets the prompt go on. A session whose ants servers do not connect by then gets no prompt: a warning naming their status and error is logged and the prompt runs in a new session ([Lost sessions](#lost-sessions-and-context-window)). If a listing reports a server still connecting close to the deadline, the translator waits out the deadline without starting another listing and names that server in the failure. The CLI runs with `NO_PROXY` and `no_proxy` both listing the hosts either already lists and the loopback hosts (`127.0.0.1`, `localhost`, `::1`), as Copilot CLI 1.0.129 sends even a loopback MCP server's requests through a proxy of its environment. The CLI's server ignores `--additional-mcp-config` on its command line, so the translator takes it out of `args` (repeatable, `--additional-mcp-config VALUE` or `=VALUE`, the value JSON `{"mcpServers": {...}}` or `@FILE`, read at each start) and sets its servers on every session, a later value's server overriding an earlier one of the same name and the ants server overriding both; a server without `type` is `stdio` when it has a `command`, else `http`. Invalid JSON, or a file that does not read, fails the start. `ants ant mcp ANT` shows the servers' status and signs the CLI in to one asking for OAuth ([auth.md](../auth.md#admin-orders)).
- **MCP failures:** when Copilot rejects session creation or resume with an invalid-parameters or internal error naming MCP, ants retries once without the definition's `--additional-mcp-config` servers, keeping the required ants MCP servers. That rejection describes the whole request, so the retry omits all optional servers supplied by the definition. When Copilot instead reports a server as failed in `session.mcp_servers_loaded` or a later status event, the session continues without the failed optional server and the other servers remain available. Either path logs a warning and gives the ant a notice in the next prompt after the failure. A failure event for a required ants MCP server during a prompt fails that prompt; before a prompt, ants checks and restarts it as above. Each new or resumed session receives the original configuration again. Copilot controls its own MCP configuration outside `--additional-mcp-config` and may start servers lazily, so a failure can first be reported during a prompt. An error that gives no MCP indication follows normal session error handling.
- **Microsoft Entra:** `entra_client_id` names the Application (client) ID of a Microsoft Entra app registration, sent on the SDK's handshake so the CLI can sign in to MCP servers authenticating through Entra (`ants ant mcp ANT --sign-in SERVER`). ants ships no Entra app registration, so it has no default: without it, the CLI's built-in Entra sign-in is off. A blank value fails loading, and so does `entra_client_id` on a harness of another protocol; a CLI whose server predates the SDK's `connect` handshake fails the start. No MATS application name is sent, so Entra sign-ins go unreported to Microsoft's auth telemetry.
- **MCP sign-in:** `mcp_sign_in` lists MCP servers, by the names the session's MCP configuration gives them (as `ants ant mcp ANT` shows them), to sign in to whenever one needs it. The CLI and the operating system's broker acquire, store and renew the tokens; ants handles none. As a session serving a thread is created or resumed, the translator has the CLI start the session's MCP servers (`session.mcp.list`) and follows each listed server's status in the session's events, which the CLI sends only live, never replaying them on resume. A server settles once its status is no longer pending and 1 s passes without another change of it; the session takes no prompt until each listed server settled and was dealt with, or 30 s passed. A connected server needs nothing. One needing authentication is signed in with `session.mcp.oauth.login`, which signs in without a browser while the kept credentials hold. A sign-in during which the session reconfigured the server (removed it, or had it reconnect) was cancelled: it runs again once the server settles, up to 3 times in a row before counting as failed. The session goes on watching for its life, signing in again whenever a listed server later needs authentication (its credentials not renewed, its configuration changed). A fork signs in to none, the session resumed on it next doing so; sessions serving no thread (those of `ants harness check` and `ants harness prompt`, `ants ant mcp`, and the daemon's checks of the harness) sign in to none either. A sign-in needing a browser logs a warning with the address to open, and the owner of the thread the session serves (else the default human) gets an `mcp_sign_in` notice on the thread, directly (pushed as `ANT: MCP sign-in needed`; `ants chat` shows the thread waiting on the human rather than stuck, as the ant answers without the server): `[ants] ANT's MCP server S needs a browser sign-in on MACHINE: open URL in a browser there. ...`, also naming `ants ant mcp ANT --sign-in S` with `--callback` for a browser on another machine. While that sign-in waits (until the server connects in any session, the session that started it reconfigures the server, the CLI exits, or 10 min pass), the sessions of the harness's CLIs keeping credentials in the same place (same `command` and `COPILOT_HOME`) start no other sign-in to the server, each answering the waiting one's address; once the server connects, the other open sessions listing it are told its credentials changed (`session.mcp.oauth.authenticationStateChanged`), so they use them without `ants ant restart`. As the session opens, a listed server failing to start, disabled, not configured in the session, or not settled within 30 s logs a warning and notifies the owner (`[ants] ANT could not sign in to MCP server S: ERROR`), and so does a sign-in failing or not answering within 30 s at any time; the session opens either way, without the server. Notices go out while a prompt of the thread runs; the owner gets one per server, place the credentials are kept and outcome, again only for another browser address, or after the server signed in since. Names must not be blank or repeated, and `mcp_sign_in` on a harness of another protocol fails loading.
- **Sign-in:** the start asks the CLI whether it is signed in, which checks its token (`COPILOT_GITHUB_TOKEN`, `GH_TOKEN`, `GITHUB_TOKEN`, else the stored login) with GitHub, so a revoked or wrong token already fails the start; signed out, the harness is (`sign_in = "copilot login"`).
- **Cancel:** aborts the CLI's turn, which ends cancelled; the CLI keeps running. Copilot CLI 1.0.124 also sent
  `SIGTERM` to an attached shell when aborted before `assistant.idle`; aborting after that idle left the shell running.
- **Steering:** a steering message is sent with immediate delivery; the prompt ends at the `assistant.idle` after the CLI took each (its `user.message`), one arriving as a turn ended running as a turn of its own. `session.idle` is a fallback when the CLI sends no `assistant.idle`.
- **Limits:** the CLI's turn errors are told apart by type: `rate_limit` is a rate limit except the weekly one (`user_weekly_rate_limited`), which counts as an exhausted quota as `quota` does (AI credits or premium requests used up); `context_limit` is a context overflow; `authentication` is signed out.
- **Updates and spend:** replies, reasoning, tool calls (with the file they work on), the context window's use, each turn's tokens and the session's cost, from the AI credits the CLI counts at US$0.01 each. Images attached to a message go to the CLI as images.
- **Telemetry:** besides `--disable-client-telemetry`, sessions run with session telemetry off. `--no-auto-update` keeps the CLI from updating itself; `env = { COPILOT_AUTO_UPDATE = "false" }` also stops its plugin updates.

```toml
[harnesses.copilot-sdk]
command = "copilot"
protocol = "copilot-sdk"
sign_in = "copilot login"
args = ["--excluded-tools", "bash", "read_bash"]   # no shell; files, search and the ants tools remain
entra_client_id = "00000000-0000-0000-0000-000000000000"   # optional: an Entra app registration's client ID
mcp_sign_in = ["icm", "ado"]   # optional: MCP servers to sign in to whenever they need it

[harnesses.copilot-sdk.context]
default = { args = ["--context", "default"] }
long_context = { args = ["--context", "long_context"] }
```

## Memory files

`memory_files` lists globs of the files a harness takes as memory, which an admin's `read_memories` order shows read-only (`ants ant memories ANT`, the memories pane of the ant view in `ants chat`; [auth.md](../auth.md#admin-orders)). A glob is relative to the ant's workdir, `~/` names the home directory of the daemon's user and an absolute path is taken as is; `*` and `?` match within a path component, `**` any number of directories, and `..` is refused. The built-ins default to:

| Harness | `memory_files` |
|---|---|
| `copilot` | `AGENTS.md`, `.github/copilot-instructions.md`, `.github/instructions/**/*.instructions.md`, `CLAUDE.md`, `GEMINI.md`, `~/.copilot/copilot-instructions.md` |
| `claude` | `CLAUDE.md`, `CLAUDE.local.md`, `.claude/CLAUDE.md`, `~/.claude/CLAUDE.md` |
| `codex` | `AGENTS.md`, `AGENTS.override.md`, `~/.codex/AGENTS.md`, `~/.codex/AGENTS.override.md` |
| `antigravity` | `GEMINI.md`, `AGENTS.md`, `.agent/rules/*.md`, `~/.gemini/GEMINI.md` |

A `[harnesses.NAME]` of protocol `acp` redefining a harness without `memory_files` keeps the globs of the one it replaces; one of a native protocol, under any name, takes those of its [protocol](#harness-protocols) (Claude Code's for `claude`, as the built-in of the same CLI for the others); `memory_files = []` shows none. A read follows a symbolic link only when its target, resolved, still matches one of the globs and lies under the ant's workdir, the ant's home (`home`, default `~/.ants/agents/<name>`) or the home directory of the daemon's user; `**` follows no linked directory. Anything else is left out, named with the reason. With `BD_DB` in the ant's environment (the ant's `env`, else its harness's, else the daemon's), the read also lists the bd memories of that database (`bd memories --json`, run in the workdir, at most 10 s).

A read is capped so its outcome fits the `ants_machines` bucket: 32 KiB per file or memory (cut short beyond), 192 KiB of JSON for all of them, and 64 files; what is left out is listed with why. An ant using built-in sense also has these files and bd memories imported, once, into its sense memories ([sense.md](../sense.md#imported-harness-memories)). The ant's core memories (`whoami`, `memory`, `tasks` of its `[[ant]]`) come from the config file and are edited with a `set` order.

## Choosing a harness in `ants setup`

Without `--harness`, `ants setup` creating a config file chooses the file's top-level `harness` among the built-ins installed here, found by looking up each one's command on `PATH` as the daemon does (`.exe`, `.cmd`, `.bat` on Windows), without starting any. A provider CLI without its ACP adapter (`claude` without `claude-agent-acp`, `codex` without `codex-acp`) is reported as such. Then:

- **One installed:** it is picked and reported (`harness choice`).
- **Several installed:** on a terminal, a numbered prompt lists the four built-ins, marking the installed ones, and takes a number or name; without a terminal, setup fails, asking for `--harness NAME`.
- **None installed:** setup fails, listing each built-in's install and sign-in commands and pointing to custom harnesses.

`--dry-run` reports the choice without writing. With an existing file, setup chooses nothing: a file lacking a harness fails the `config` step, listing the built-ins installed here. `ants harness check` then runs on the chosen harness.

## Drop-in harness files

`*.toml` files in `harnesses.d/` beside the config file (`~/.ants/harnesses.d/` by default; hidden `.NAME` files and subdirectories skipped) load in filename order across `daemon`, `doctor`, `harness check` and `harness prompt`. Each file may contain only `[harnesses.NAME]` tables; relative `command` paths containing `/` resolve against `harnesses.d/`. Duplicate harness names across files or `config.toml` fail loading.

## Sign-in, provider limits and failures

When a harness cannot run prompts for an environmental reason, the daemon holds messages in hand with 20 s progress acks (up to `max_harnesses × 2` per consumer, the window not widening for a thread's backlog while they are held, [architecture.md](../architecture.md)), spending no attempts, incrementing no delivery count and dead-lettering nothing (if a tool call already started before a sign-out or limit error, `<ant>.<seq>` is kept so the retry prepends the cut-off warning):

- **Signed out** (ACP `auth_required` `-32000`, or auth error text on error/stderr): publishes `signed_out` in `ants_colony` (`since`, `sign_in`) and `ants.status`, notifies the thread owner (else default human) once directly on the thread with the sign-in command and machine, and probes every 60 s (`initialize` + `session/new` in `workdir`) until signed in.
- **Provider limits** (classified from prompt errors, or from Copilot/Antigravity replies ≤ 4096 chars whose streamed chunks all start with `Error:`, `API Error:`, `Info:` or `⚠`):
  - *Rate limit / overload* (HTTP `429`/`529`, `rate limit`, `too many requests`, `overloaded`, `resource_exhausted`, `exhausted your capacity`, `rate_limited`, or a quota resetting within 5 m): backs off `30s` doubling to `10m` (logged only).
  - *Exhausted quota* (`insufficient_quota`, `quota exceeded`, `usage limit`, `spending limit`, `credit balance is too low`, `quota_exhausted`, plus built-in Copilot/Claude/Antigravity quota phrases): notifies the owner once on the thread and backs off `15m` doubling to `2h`.
  - *Model not available* (the provider says the ant's model is not available, as copilot-sdk's `Execution failed: Model "claude-opus-5.5" is not available.`: an error saying `model` shortly before `is not available`, `is unavailable`, `is currently unavailable` or the like, or a `model_unavailable` phrase of the harness's definition): tries [fallbacks](#fallbacks) and otherwise holds messages, spending no attempt or delivery, and backs off `1m` doubling to `10m`. The thread's owner is told once on the thread that the ant is held for its model. If the hold lasts `1h` from the first report, a second notice carrying a level-0 `harness` escalation goes out, once; no more are sent until a message gets past the hold. A model that does not exist, or that the account has no access to, is no such error: the prompt fails as any other and is retried and dead-lettered as usual, so a wrong `model` in the ant's settings shows at once.
  - Explicit retry hints in the error (`retry after 30s`, `resets in 2h27m3s`, `retryDelay`, epoch after `|`) override the delay within the cap. Publishes `limited` (`rate_limit`, `quota` or `model_unavailable`, `since`, `until`) in `ants_colony`.
  - Retry notices the harness streams before an attempt that succeeds (Copilot's `Info: … Retrying...`, Antigravity's `⚠ API error (attempt N): …`) are dropped from the answer when the last of them ends a line, or ends a sentence the answer does not continue on the same line; status updates still show them. An answer whose own first chunk starts like an error line (`Error:` followed by more of the same sentence) is sent whole.
- **Out of open files** (an error saying `Too many open files`, EMFILE or ENFILE, at a harness start or prompt): a hold of the machine, not of the message, so no startup failure either: backs off as a rate limit (`30s` doubling to `10m`, logged as a warning), publishing `limited` of kind `open_files` ([operations.md](../operations.md#services)).
- **Startup failures** (missing/broken binary, bad flags/mode/model): retried as normal prompt failures on a single thread (dead-lettered after 5 attempts). After **3 startup failures within 10 m across ≥ 2 threads** with no success in between, a breaker opens: holds messages, publishes `failing` (`since`, `error`) in `ants_colony`, sends one direct notice with a level-0 `harness` escalation (`ants harness check --harness NAME`), and probes every 60 s with the ant's settings. After a probe succeeds, one failure before a message completes reopens the breaker immediately without re-notifying.

## Fallbacks

An ant's optional `fallback` list names harnesses and models tried in order while its own harness is signed out, out of quota, without its model or behind an open startup breaker. Rate limits and open-file exhaustion hold messages through their own backoffs. When one overlaps a model or quota outage, an eligible fallback can answer as soon as the blocking backoff ends. Each entry is one of:

- `"<harness>"`: that harness with its default model, e.g. `"claude"`.
- `"<harness>:<model>"`: that harness with that model (split at the first `:`), e.g. `"copilot:gpt-5"`.
- `":<model>"`: the ant's own harness with another model, e.g. `":claude-opus-4-1"`.

Entries must name a known harness (built-in, `[harnesses.NAME]` or `harnesses.d`), name a model after a colon, differ from the ant's own harness and model, and appear once; anything else fails config loading. A fallback runs with only its model and the ant's `history_budget`: the ant's `reasoning_effort`, `context` and `fusion_tier` belong to its own harness. An ant added from a template takes the template's `fallback` list instead, less an entry naming its own harness and model ([Ant templates](templates.md#ant-templates)).

While the ant's own harness cannot serve, each message goes to the first fallback not passed over:

- **Tasks:** the [dispatcher](tasks.md) starts task attempts on a fallback while the own harness is held, as it answers messages: a prompt of an attempt needing a trail goes to the first fallback up that [enforces the gate](#trail-gated-attempts), and with none enforcing it the attempt is not started, the task waiting for a fallback that does or for the own harness; an attempt needing none starts on the first up. The messages of a started attempt needing a trail wait in hand, spending no attempt, while only fallbacks that cannot enforce the gate are up, and go on when the own harness or a fallback that enforces it answers.
- **Sessions:** a thread whose stored session ran in another harness (recorded beside the session in `ants_sessions`, so across daemon restarts too) starts a new session seeded from the thread's history, as after a failed `session/load`; a `:<model>` fallback resumes the thread's session. A live harness on another backend is replaced once idle.
- **Turned away:** a fallback that is signed out, limited or fails to start is passed over for 5 min (or its limit's retry hint), spending no attempt and touching none of the own harness's holds; with every fallback passed over, messages wait as without fallbacks, and the owner (else the default human) gets one notice naming the fallbacks, why the last turned a message away and when one is tried again, sent again only after a fallback or the own harness answers.
- **Shown:** each reply ends with `[ants] Answered by fallback NAME, harness OWN being signed out.` (or `out of quota`, `without its model`, `failing to start`); `ants_colony` publishes `fallback` (`name`, `since`); `ants colony` shows `fallback` as the activity; `ants ask`, `ask_ant` and `route` treat the ant as served (`route` prefers ants answered by their own harness).
- **Told once:** the owner's sign-in, quota, model or breaker notice (one per outage, as without fallbacks) says the messages go to the fallbacks meanwhile.
- **Back:** a successful sign-in check or breaker probe, or after a quota or model backoff the next message the own harness answers, sends messages to the own harness again and clears `fallback`; live fallback sessions are replaced as their threads come up.
- **Caps:** prompt limits and spending caps apply to every prompt whichever harness runs it, but a spending cap counts only what that harness [reports](limits.md#prompt-limits-and-spending-caps): a cost cap (`max_thread_cost`, `max_daily_cost`, `pool_daily_cost`) never trips on a fallback reporting no cost (`codex`, `antigravity`, protocols `codex` and `antigravity`), nor any cap on built-in `copilot` or `antigravity`. The daemon warns at its start, and `ants doctor` as `ant NAME spending caps`, of each harness of the ant, its own or a fallback, that cannot count one of its caps.

## Lost sessions and context window

When ACP `session/load` fails, or the stored session was created in a directory that is no longer the thread's ([Worktrees](worktrees.md#worktrees)) or before the ant [moved to another machine](../auth.md#moving-an-ant-between-machines), the daemon opens a new session and prepends, after the ant's instructions and the provider's [brief](../architecture/providers.md#briefs), an `[ants]` notice plus the thread's stored history from `ANTS` (read with the ant's credentials: inbound messages, own outbound messages via `sentread-<ant>`, thread notes, channel posts), truncated to the history budget (each entry's text capped at 1/8 of the budget, followed by one `[ants] Attached:` line per attachment naming its name, type, size and handle for `read_attachment`, and preceded by a summary of omitted counts, senders and time span).

An unreadable record in `ants_sessions` is different from a failed ACP load of a valid record: the daemon refuses to
start that thread and preserves the record and worktree. Migrate or remove the specific record before continuing.

When a prompt overflows the model's context window (`context_length_exceeded`, `maximum context length`, `prompt is too long`, `exceeds the context window`, or `context_overflow`), the daemon immediately rebuilds the session with **half** the history budget and retries without spending an attempt, closing the overflowed session first (ACP `session/close`) when the harness offers it. If the fresh session also overflows, the daemon escalates `context_window` on the thread and acks the message without dead-lettering.

When a copilot-sdk session cannot reach the ants MCP servers before a prompt ([Copilot SDK](#copilot-sdk-protocol--copilot-sdk)), including when the CLI still does not answer `session.mcp.list` after retrying in the same session, the prompt, never sent, runs in a new session the same way, with the full history budget. If the new session cannot reach them either, the ant could not report or declare its work: the daemon escalates `harness` on the thread, the task's attempt ends lost, and the message is acked without dead-lettering.

History budget precedence: ant `history_budget` -> selected `context`'s `history_budget` or `window / 12 × 4` -> harness `history_budget` or `window / 12 × 4` -> `64 KiB`, capped at `window` bytes (1/4 of window at 4 bytes/token). Built-in `claude` sets `window = 200000` (`1000000` for `context = "1m"`), as does a definition of protocol `claude` that sets none; `copilot` and `antigravity` default to `64 KiB`. `history_budget = 0` includes only the omitted-entries summary line.

## Model, reasoning effort and context

`model` is applied before `reasoning_effort` via ACP selectors on new and resumed sessions; unsupported values or mismatched read-backs fail the session and list valid options. The ant's `ants_colony` entry publishes the ones set as `model` (`{model, reasoning_effort, context}`, each left out when unset; the whole field when none is), shown by `ants ant show` and the ant view of `ants chat`.

- **Copilot:** `context` accepts `default` or `long_context` (`--context ...`).
- **Claude:** `context` accepts `default`, or `1m` with an explicit `model` (selects `<model>[1m]`).
- **Antigravity:** no `context` selector; choose a model with the desired window.

## Memory pressure

External harness child processes dominate system memory use (see [operations.md](../operations.md#footprint)). On every idle check of an ant's harness pool (every `idle_timeout`, at most 30 s), the daemon reads the system's available memory (Linux `MemAvailable` in `/proc/meminfo`; macOS `hw.memsize × kern.memorystatus_level`; Windows `GlobalMemoryStatusEx`; elsewhere, or when unreadable, memory never counts as low). Below `min_available`:

- Every idle harness (no prompt in flight) stops at once, least recently used first, instead of after `idle_timeout`; its session resumes via `session/load` on the next message. Busy harnesses finish their prompts.
- New threads get a harness only while fewer than `max_harnesses` from `[memory_pressure]` run (capped by the ant's own `max_harnesses`); other messages wait in hand as when the pool is full.
- The daemon logs a warning, sets `memory_low` (`{since, available, max_harnesses}`) in the ant's `ants_colony` entry (shown by `ants colony` and `list_ants`) and `ants_memory_low` to `1` in `/metrics`.

Memory counts as recovered once available memory reaches 150 % of `min_available`, so the state does not flap; the daemon logs it, clears `memory_low` and admits threads up to `max_harnesses` again. Each ant checks on its own, so the lower cap applies per ant. `[memory_pressure]` applies to every ant in the file; changing it on reload restarts them.
