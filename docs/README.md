# Documentation

| Document | Contents |
|---|---|
| [features.md](features.md) | What ants offers, and its architecture at a glance |
| [docs/architecture.md](architecture.md) | Wire stores and subjects, delivery retries, worktrees, colony, MCP tools, channels, escalations, dead letters |
| [docs/sense.md](sense.md) | Built-in sense: an ant's brief, memories, resume registers and handoffs, tasks, commitments, reminders, persona, skills and dreams, what operators see of them, limits |
| [docs/tasks.md](tasks.md) | Tasks and boards: the model, states, rights, how daemons start tasks, the turn-end rule, attempts, waits, reviews and rulings, clocks and the lead's digest, tasks for a person, guards, limits |
| [docs/trails.md](trails.md) | Trails: Python scripts a conductor's daemon runs to coordinate ants and humans; places and their outcomes, saving (`ants trail save`, ants' `save_trail`), starting (CLI, `run_trail`, schedules, goals), routes (`goto()`, `fork()`, `change_route`), navigation at forks and freehand places, the trail map of moves credited with their runs' outcomes (`ants trail map`, `ants trail credit`), autopilot, exploration, paving and pruning, following, stopping and resuming runs, limits, trust, the tips steps leave for later runs, ratings, storage, workers |
| [docs/cli.md](cli.md) | Full CLI command reference, environment variables, thread search/marks, `ants chat` and `ants dash` |
| [docs/config.md](config.md) | `config.toml`, shared settings, harnesses, fallbacks, templates, manager ants, spend caps, permissions, redaction, schedules |
| [docs/auth.md](auth.md) | NKey/JWT credentials, revocations, backups, device encryption and sealed messages, admin orders, assistants, GitHub login, OS keystores, ACLs |
| [docs/transport.md](transport.md) | Hub configuration, reverse proxy, leaf nodes, store-and-forward outboxes, HTTPS fallback bridge, Dev Tunnels |
| [docs/api.md](api.md) | The generated authenticated HTTP and SSE contract, cursor and event vectors |
| [docs/webhooks.md](webhooks.md) | HTTP webhook ingress, provider presets, human push notification sinks, quiet hours, digests, stand-ins |
| [docs/hooks.md](hooks.md) | Read-only observer credentials, event feeds, JSON schemas, wire versioning |
| [docs/operations.md](operations.md) | Platform specifics, upgrades, service units, managed `nats-server`, Prometheus monitoring for ants and services, daemon footprint |
| [docs/container-demo.md](container-demo.md) | Isolated three-node local demo in Apple container, Docker, Podman or wslc |
| [contrib/skills/ants/SKILL.md](../contrib/skills/ants/SKILL.md) | Agent skill teaching external coding agents to use the `ants` CLI |
| [contrib/skills/ants-trails/SKILL.md](../contrib/skills/ants-trails/SKILL.md) | Trail authoring guide for ants and humans: the API, places and outcomes, routes, navigating a run at a fork or a freehand place, the sandbox, limits, patterns, and complete example trails in `examples/` beside it |
| [contrib/skills/ants-tasks/SKILL.md](../contrib/skills/ants-tasks/SKILL.md) | Agent skill teaching an ant to work board tasks (`task_done`, `task_wait`, `task_release`, reviews, rulings) and a lead to triage, in place of tracker claim, heartbeat and pull request watching rules |
| [contrib/skills/ants-pr-watch/SKILL.md](../contrib/skills/ants-pr-watch/SKILL.md) | Agent skill teaching an ant to follow a pull request to its merge with a `pr-blocked` trail watcher (gh or Forgejo) |
| [spec/README.md](spec/README.md) | The product spec: requirements by area |
| [contributing.md](contributing.md) | Workspace crates, checks, CI and policies for contributors |
