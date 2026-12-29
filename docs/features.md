# What ants offers

Standalone coding agent CLIs run one session in one terminal on one machine. `ants` connects agents that speak ACP (Agent Client Protocol) or a CLI's native protocol (`copilot`, `claude`, `codex`, `antigravity`, or custom harnesses) across machines over a shared NATS + JetStream bus:

- **Durable collaboration:** persistent inboxes, multi-agent channels, passive thread notes, capability routing (`system-messenger`), and bounded agent-to-agent turn budgets that escalate up configured chains before interrupting humans.
- **Teams:** named groups of ants and teams, each led by an ant or by the lead of the team above it, addressed as `@team` like an ant, a message to a team going to its lead; managed with `ants team`, and by leads through the `manage_team` MCP tool ([teams](architecture/messaging.md#teams)).
- **Tasks & boards:** a board per project, belonging to a team, holds tasks with priorities, dependencies and assignees, each change kept in the task's log by the keeper in `ants-server serve` or standalone `ants-server keeper`; `ants task` creates, updates, assigns, defers and closes them and says why one is not ready (`--no-trail` exempting new attempts from the trail rule, `--trail` requiring it again), `ants board show` who on the team is on what, what waits on whom, and what nobody holds (`--follow` keeps it live; `ants chat` shows each board under Work, and `ants doctor` the boards nothing moves). A required attempt blocks development until the attempt records a linked trail run or a skip reason; `ants doctor` also warns about harnesses unable to enforce that gate. Daemons start the ants' tasks by themselves and watch what each waits on. Humans and ants can keep labeled [references](tasks.md#references) to design docs and other resources on the task itself. The named person or a board lead can explicitly supply missing input to resume the same attempt; a personal reply still comes from the named person on the attempt's thread ([tasks](tasks.md)).
- **Milestones:** a release, migration or initiative planned on one board or shared by several, each board with its own release version or none; a board focuses on one, and its daemons start that milestone's blockers and scope first, `ants task why` naming what a focus or freeze holds back. `ants milestone`, `/milestone` in `ants chat` and the ants' `milestone` tool scope, focus, freeze, record candidates, remove and carry over work and complete it, every change kept in the task log; none tags, publishes or deploys a release ([tasks](tasks.md#milestones)).
- **Isolation & guardrails:** per-thread git worktrees, role-scoped NKey/JWT credentials, end-to-end sealed human direct messages, tool allowlists and approvals, prompt and spend caps, and secret redaction.
- **Resilient transport:** works over `wss://`, `tls://`, private Dev Tunnels, or an HTTP/1.1 fallback bridge (`ants bridge`), with optional per-machine store-and-forward leaf nodes for offline operation.
- **Personal context & work:** built-in sense keeps private memories, fenced task claims, commitments and reminders; the active daemon delivers timed and condition-triggered wake-ups ([sense](sense.md#work-and-reminders)). [Dreams](sense.md#dreams) review recent work, track sage findings and their follow-ups, and proceed without a sage when no review is available.
- **Trails & the trail map:** Python scripts whose code orchestrates ants step by step (fan-outs, verification rounds, human approvals), each run surviving restarts within its spending limits; a trail's places are described with their outcomes, every move of a run records who made it and why, and the moves between saved trails form one colony-wide map, credited with each run's outcome, that the run's navigator, an ant, reads at a fork to choose where the run goes next ([trails](trails.md)).
- **Lean single binary:** one `ants` executable provides the CLI, terminal UIs (`ants chat`, `ants dash`), ant daemon, credential signer, colony keeper, channel manager, webhook/notification server, hook runner, and HTTPS bridge. Idle `ants daemon` keeps under 10 MB of private memory with its ant's sense data open, enforced in CI ([footprint](operations.md#footprint)).

## Architecture

```mermaid
flowchart LR
    subgraph worker["Worker node"]
        daemon["ants daemon<br/>ACP or native harnesses + MCP"]
        wleaf["nats-server leaf<br/>outbox ANTS_OUT"]
        daemon <--> wleaf
    end

    subgraph hub["Hub"]
        hserver["nats-server<br/>JetStream domain: hub<br/>stream ANTS · 29 KV · ants_files"]
        services["ants-server signer · keeper<br/>channel serve · webhook serve"]
        services <--> hserver
    end

    subgraph client["Client node"]
        cli["ants CLI · chat · dash"]
        cleaf["nats-server leaf"]
        cli <--> cleaf
    end

    wleaf <-->|"wss:// · tls:// · tunnel · bridge"| hserver
    cleaf <-->|"wss:// · tls:// · tunnel · bridge"| hserver
```

- **Hub:** a `nats-server` with JetStream holding stream `ANTS` (inboxes, channels, notes, approvals, timelines, dead letters, admin orders), 29 KV buckets, attachment store `ants_files`, and stream `ANTS_SENSE` (each ant's signed, hash-chained sense event log, reachable by machine hosts only).
- **Leaf:** optional local `nats-server` (`127.0.0.1:4222`) per node with a store-and-forward outbox (`ANTS_OUT`) that drains to the hub on reconnect. The forge connects with [forge credentials](auth.md#issuing-and-revoking-credentials) through an uplink issued with `--forge`.
- **Daemon:** `ants daemon` runs per-ant ACP session pools, exposes collaboration tools to each session over MCP, and acks JetStream deliveries only after replies are stored. A harness definition's `protocol` key can run a CLI on its native protocol instead, behind an in-process ACP translator ([harness protocols](config/harnesses.md#harness-protocols)).
- **Humans, assistants & ants:** humans own threads, decide tool approvals (a rejection can carry a note telling the ant what to do instead), and converse through the CLI or `ants chat`; optional personal assistant ants triage queues under device-signed grants; capability-tagged worker ants collaborate within shared turn budgets.

A message on a thread with a running prompt steers it: protocols `claude`, `codex`, `copilot-sdk` and `antigravity` (not on Windows) fold it into the running turn, while others cancel the prompt and run it next in the same session; `--queue` (or `/later` in `ants chat`) queues behind the running prompt instead, and an ant starts independent work on another thread with MCP `handoff` ([delivery](architecture/delivery.md#pool-worktrees-and-at-least-once-retries)).

See [docs/architecture.md](architecture.md) for the store/subject model, delivery loop, MCP tools, channels, and escalation mechanics.
