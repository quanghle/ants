# Moving an ant to another machine

An admin's `ants ant move ANT --to MACHINE [settings]` moves an idle ant to another machine of the same bus ([auth.md](../auth.md#moving-an-ant-between-machines)). It is the same ant there, with a key of its own.

- **Moves with it:** its name, identity record, shared settings, team, channels, task assignments, messages waiting for it and, with sense, its memories; the files of its home, except its worktrees, go to `--home` (default `~/.ants/agents/ANT`).
- **Table:** a plain `[[ant]]` table on the new machine, also for an ant added from a template, which keeps the settings the template gave it; the settings flags of `ants add` go over it.
- **Threads:** a thread's next prompt starts a new session seeded from the thread's history ([Lost sessions](harnesses.md#lost-sessions-and-context-window)).
- **Stays behind:** its worktrees and their branches. The move names those with uncommitted changes or commits on no remote. The old home, renamed `<home>.moved-<order>`, is removed 7 days after the move: save such work before.
- **Has to be there:** the ant's harness, the workdir (`--workdir`, else the same path) with a checkout of the same `origin`, and the paths outside its home that its `env`, harness arguments or MCP config name (`--ignore-missing` moves it without them). `--check` tells before anything moves.

An ant goes to another bus as a file instead ([Exporting and importing an ant](export-import.md#exporting-and-importing-an-ant)).
