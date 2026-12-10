# Exporting and importing an ant

`ants ant export ANT` writes the ant to one plain JSON file (default `./ANT.ant`, mode `0600`, never overwritten) for
another bus, as for a new job; `ants ant import FILE` there adds it from the file, as `ants add` does, with a new key.
The file is `{"ants_ant": 1, "created_at", "bus", "identity", "settings", "files", "provider"}`:

- `bus`: the public key of the account of the bus exported from.
- `identity`: the ant's identity record, unmarked: its `id`, `born`, `avatar`, `color`, `prompts`, `cloned_from` and
  `sense`.
- `settings`: `whoami`, `harness`, `model`, `reasoning_effort`, `context` and `fallback`, taken from the ant's
  [shared settings](shared-settings.md#shared-settings) where the bus holds a record of them that verifies, as its daemon serves them
  (one that does not verify is left out with a warning), else from its `[[ant]]` (`harness`, the machine's, always
  from its `[[ant]]`).
- `files`: each file of its home (`home`, default `~/.ants/agents/<name>`) as `{path, kind, data}`, `data` in base64, at
  most 64 MiB in all. `kind` is `harness` for the files of its harness's [memory files](harnesses.md#memory-files) globs, taken
  relative to the home (`~/` globs are left out), and `core` for every other regular file of the home, symbolic
  links not followed.
- `provider`: what the ant's provider holds of it, `{provider, data}`, as the provider exported it, `data` its own
  form; left out when the ant's provider exports nothing, or with `--no-provider`. Only the daemon serving the ant
  reaches its provider, so the export sends this machine's daemon an `export_provider` admin order
  ([auth.md](../auth.md#admin-orders)), which needs a human device's admin credentials and the daemon online: the daemon
  stores the provider's export in `ants_files` (at most 64 MiB), where the export reads it. A provider failing fails
  the export, naming `--no-provider`. The built-in sense's part carries the ant's sense log and skill files
  ([sense's part](#senses-part)).

Left out: the home's `worktrees`, `answered`, `unsent`, `given`, `buried`, `mcp.json`, `mcp.sock`, `lifecycle`, `.git`, `.beads` and `.bd`, the
files of `.sense` but the sense id and earlier names (`.sense/id` and `.sense/names`, which the ant keeps on its new
bus; its cache and chain status are not, and its skill files, `.sense/skills`, travel in sense's part with its log), the task database `BD_DB` names when it lies in the home, the rest of the
ant's settings (its role on the bus: `capabilities`, `escalate_to`, `allow`, `memory`, `tasks`; its machine's:
`workdir`, `env`, caps and limits), its credentials, sessions, threads and history. A templated ant imports as a plain `[[ant]]`.

The export runs on the machine whose config file lists the ant, with a human's credentials. While another machine
serves the ant it warns that the home here may be behind; while this one serves it working, it waits up to 2 minutes
for its prompts in flight to end, so the files are packed between prompts. Nothing signs or encrypts the file: keep it
safe, as it may hold sensitive memory.

`--move` then marks the ant moved in its identity record. The daemon serving it drains it as on a stop (it takes no
new message, hands back those waiting and finishes the prompts in flight) and leaves the colony, every daemon listing
it waits for the mark to go before serving it, and messages to it get the notice of an ant no daemon serves. `ants
colony`, `ants doctor`, `ants ant show` and the ant view of `ants chat` show it moved. `ants ant unseal ANT` clears
the mark; `ants auth revoke ANT` ends the ant on the old bus once the import succeeded
([auth.md](../auth.md#moving-an-ant-to-another-bus)).

`ants ant import FILE [--as NEW]` takes the flags of `ants add` and:

1. Refuses a config file already listing the ant, and a home (`--home`, default `~/.ants/agents/<name>`) not empty.
2. Creates its identity record on the bus by a KV create, refused when a record holds its name, or its id under any
   name, so no bus holds two copies of one ant. The id is looked up by reading the whole `ants_identities` bucket, one
   record per ant.
3. Restores its files into its home, leaving out its harness memory files, with a warning, when the ant runs another
   harness here (`--harness`, else the exported one, else the file's top-level `harness`), and queues there the
   lifecycle events `ant_moved`, and `ant_renamed` under `--as`, for its provider
   ([architecture.md](../architecture/providers.md#lifecycle-events)). Under `--as`, it lists the old name among the ant's earlier
   names in `.sense/names`, so the ant keeps its sense data ([sense.md](../sense.md#identity)).
   When the file carries sense's part, and without `--no-provider`, it marks the home as awaiting it
   (`.sense/importing`): until sense's part lands, sense opens none of the ant's data, so nothing is written to the
   ant's log on the new bus before the log arrives, and the lifecycle events wait.
4. Lists it in `config.toml` with the exported settings, the flags given winning, and gives it a new key, as `ants
   add` does: with `--jwt` or `--enroll` its credentials complete at once, else `ants add NAME --jwt ...` completes
   them later. The first daemon serving it creates its shared settings on the new bus from that table; when the bus
   holds shared settings of the name already, those serve instead, and the import warns which imported fields they
   set otherwise.
5. Hands the file's `provider` to the ant's provider through an `import_provider` admin order to this machine's
   daemon, the export stored in `ants_files` for it, which the daemon carries out once it reads its config file
   listing the ant: only to a provider of the same name, which takes exports. Whatever stops it (credentials
   without the admin role, the daemon offline, another provider) is only a warning, the rest imported:
   `--provider-only` hands that part again, alone, to the ant the config file lists already. `--no-provider` leaves it
   out.

A failed import takes back the record it created and the files it restored. `--as NEW` imports the ant under another
name, keeping its id, birth, avatar and prompts. The ant starts with no tasks.

## sense's part

The built-in sense exports an ant's sense log, as stream `ANTS_SENSE` stores it
([architecture.md](../architecture/stores.md#stores-and-subjects)), and its skill files, `.sense/skills/**` in its home, as
`{manifest, files}`:

- `manifest`: `{version, sense, ant, events, tip, accounts, files}`: the version (1), the sense id, the ant's name,
  the log's number of events and its last one (`tip`, `{index, sha256}`, left out for an empty log), the public keys
  of the accounts whose ants' credentials signed the events (the bus exported from, and the buses before it the
  log came from; empty for a server without authentication), and each file as `{path, sha256, size}`.
- `files`: each file as `{path, data}`, `data` in base64: `log.jsonl`, each event as stored, one a line, then each
  skill file under `skills/`, its path relative to `.sense/skills`.

The export needs the daemon connected to its bus, and refuses while changes of the ant wait in its cache to be
appended. The import, under the export's sense id, which the home keeps (refused when it keeps another), takes in
nothing unless every file matches its size and hash, no file is missing or unlisted, skill paths stay under `skills/`,
and the log's chain verifies: each event at its position, chained to the one before, of the ant under its name or
the earlier names the home lists, and signed with credentials an account of `accounts` issued, valid when the event
was made, up to the `tip`. Revocations of the bus exported from are not seen on the new one, and nothing signs the
export: the checks find a file damaged or edited, not a log made anew with other credentials of the account.

The events are appended to the ant's log on the new bus as they were stored, so their hashes and signatures stay
whole, followed by an `ant_renamed` event when the ant is imported under another name, and a `log_imported` event
signed on the new bus vouching for them ([architecture.md](../architecture/stores.md#stores-and-subjects)). The log on the new
bus must be empty or hold the export's first events, as an import cut short leaves it: the import appends the rest.
A log holding the export already takes nothing more, and one holding other events refuses the import, merging
nothing. The skill files are then written into `.sense/skills`, the home stops awaiting the import, and the ant's
cache is built anew from its log.
