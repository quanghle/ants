# ants product spec

ants runs teams of coding agents, called ants, on several machines at once, and lets them work with each other and with
the humans who own the work (quang, 2026-11-13, ants-bdh). This spec says what ants does and why, one file per area.

## Principles

1. **Headless, across machines, over one internal bus.** An ant runs on any machine of the colony without a terminal,
   and reaches every other ant and human through the bus, behind NAT and firewalls, with no inbound port and no SSH
   (quang, 2026-11-13, ants-bdh). Human clients reach the service over authenticated HTTP and follow changes
   over resumable server-sent events (planned, quang, 2026-12-16, ants-jbg).
2. **Ants settle what they can before a human is interrupted.** A question goes up a chain of ants first, and
   reaches a human only when the ants cannot settle it; conversations between ants spend bounded turn budgets so
   they cannot run on unwatched (quang, 2026-11-13, ants-lywt).
3. **Humans stay in charge.** A thread a human starts belongs to that human, who gets its answers, questions and
   escalations; what an ant's rules do not allow goes to a human, or up the ant's chain, before it runs (quang,
   2026-11-13, ants-548b; quang, 2026-11-17, ants-eszte).
4. **Nothing said is lost.** A message, a reply, a task change or a trail step survives restarts, disconnections and
   crashes, and is retried until it is answered, and answered once (quang, 2026-11-13, ants-bdh). What an ant did
   before a crash, such as a command it ran, may run again when its turn is retried.
5. **Work starts without a model.** The board assigns work and starts it; no ant has to be prompted to look for it
   (quang, 2026-12-01, ants-h38qy).
6. **Small.** The Rust CLI and service install independently (planned, quang, 2026-12-16, ants-jbg).
   An idle daemon serving one ant, with that ant's memory open, keeps under 10 MB of private memory.
   No helper process runs per session (quang, 2026-11-13, ants-bdh; quang, 2026-11-16, ants-e1b.9).
7. **ants stands alone.** ants works fully without anthub or any other service built on it, and never depends on one
   (quang, 2026-12-10, ants-lxj). anthub pins a release of ants-proto (quang, 2026-12-10, ants-y7z) and uses
   ants HTTP and SSE for identity, revocation, events and forge state (planned, quang, 2026-12-20, ants-jbg.1).
   forage, the colony's standalone scheduler, is not built on ants and depends on neither ants nor anthub. It is one
   runner backend an operator may choose for ants' [jobs](jobs.md), never required (planned, quang, 2026-12-16,
   ants-7fe).
8. **One compatibility exception.** The ants service supports the current and immediately preceding API protocols
   through upgrades (planned, quang, 2026-12-20, ants-jbg.1). Otherwise a release may change behavior, the wire,
   stored state and hooks. Operators migrate or reset incompatible state by hand (quang, 2026-12-03,
   ants-juktx; quang, 2026-12-10, ants-lxj). A breaking change to what hooks read is announced in the release notes
   (quang, 2026-12-10, ants-lxj). Compatibility from 1.0 on is for 1.0 to decide (quang, 2026-11-23, ants-a7pr0).
9. **A feature lands with its surfaces.** A feature says what it offers on each surface (the CLI, `ants chat`, the web
   client, the MCP tools of ants, admin orders, `ants doctor`, the docs and `contrib/skills/`) or why it offers nothing
   there, and lands with them or with tasks for the ones still missing (quang, 2026-11-18, ants-rjatj.12).

## The areas

| Spec                        | What it settles                                                                           |
| --------------------------- | ----------------------------------------------------------------------------------------- |
| [product](product.md)       | what ants is, who uses it, ants and anthub, what it leaves out, how this spec is kept     |
| [colony](colony.md)         | who is in a colony and how each is known and trusted: humans, ants, teams, keys, services |
| [accounts](accounts.md)     | signing up on the host, persons and handles, team colonies, what the host publishes       |
| [ants](ants.md)             | an ant and how it runs: its harness, model, workdir, tools, budgets, steering             |
| [messaging](messaging.md)   | threads, messages, questions, channels, attachments, reactions, escalations               |
| [clients](clients.md)       | the surfaces: the CLI, `ants chat`, the web client, the MCP tools, `ants doctor`          |
| [tasks](tasks.md)           | the board: tasks, assignment, attempts, waits, reviews                                    |
| [jobs](jobs.md)             | commands run durably and waited on, on ants' own runner or another backend such as forage |
| [trails](trails.md)         | scripts that orchestrate ants, saved, rated and found by the colony                       |
| [sense](sense.md)           | an ant's identity, memory and private work, and the dreams that grow them                 |
| [operations](operations.md) | installing, running and upgrading a colony, webhooks and hooks                            |
| [roadmap](roadmap.md)       | what is planned, what the build does not do yet, the open questions for quang             |
