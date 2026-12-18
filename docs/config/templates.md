# Ant templates

An `[[ant_template]]` bounds worker ants added by manager ants. A templated `[[ant]]` sets `template`, `added_by`, `name`, `creds`, optional `nats`/`js_domain`, and any allowed request overrides below; any other key or out-of-bounds value fails config load and reload. Escalations go to `added_by` first (`escalate_to = [manager]`). The template's `allow` and `fallback` and the escalations follow the template as each load finds it, never the ant's [shared settings](shared-settings.md#shared-settings) record. Templated ants cannot be managers (`managers` and `added_by` reject them).

```toml
[[ant_template]]
name = "worker"                            # lowercase letters, digits, '-' and '_'
managers = ["lead"]                        # exact ant names allowed to add workers; default []
name_pattern = "<manager>-*"               # default; <manager> = manager name, * = any text
max_ants = 3                               # required; max templated ants listed in config
workdirs = ["~/src/repo-a", "~/src/repo-b"] # required; first is default
harnesses = ["claude"]                     # first is default; default: top-level harness only (else required)
models = { "claude-sonnet-4-5" = "high", "claude-haiku-4-5" = "max" } # model ID = max reasoning_effort
contexts = ["1m"]                          # default: harness default only
max_thread_cost = 2.0                      # ceilings + defaults: max_thread_tokens/cost, max_daily_tokens/cost
max_daily_cost = 10.0
max_harnesses = 2                          # ceiling + default (default 4)
prompt_timeout = "20m"                     # ceiling + default (default "30m"; "0" = unlimited)
stall_report = "5m"                        # ceiling + default (default "10m"; "0" = never)
stall_cancel = "15m"                       # ceiling + default (default "20m"; "0" = never)
max_tool_calls = 300                       # ceiling + default (default 300; 0 = unlimited)
turn_budget = 20                           # the turn_budget of its ants (default: the top-level one)
allow = ["read", "search"]                 # base tool rules for every ant from this template
allow_sets = { build = ["execute:cargo build*", "execute:cargo test*"] } # named rule sets a request may add
pool_daily_cost = 25.0                     # optional shared UTC daily cap across template ants; also pool_daily_tokens
whoami = "Implement what the manager assigns." # overridable defaults: whoami, memory, tasks, capabilities
capabilities = ["rust"]
dispatch = true                            # default; false: its ants start no task by themselves, unless an [[ant]] says otherwise
trails = "required"                        # default; "optional": its ants' task attempts need no trail, unless an [[ant]] says otherwise
max_building = 1                           # default 1; tasks its ants build at once, unless an [[ant]] says otherwise
max_parked_on_review = 3                   # default 3; tasks parked on review at which its ants start no new one, unless an [[ant]] says otherwise
max_held = 2                               # optional; tasks its ants hold, on any wait, at which they start no new one, unless an [[ant]] says otherwise (default: the top-level one, else no cap)
env = { CARGO_TARGET_DIR = "target" }      # fixed on template: env, worktrees (unset: the ant default),
worktrees = true                           # worktree_base, worktree_cap, publish, idle_timeout, approval_timeout,
                                           # spend_warn_percent, fallback
fallback = ["copilot", ":claude-haiku-4-5"] # fallbacks of every ant from this template, see below
ttl = "30d"                                # validity of its ants' credentials (default 30d, at least 1h), see below
signing_key = { register = ["anthub", "key", "add", "<key>"], retire = ["anthub", "key", "remove", "<fingerprint>"] } # see below
```

Allowed per-ant overrides within template bounds:

- `workdir` (in `workdirs`), `harness` (in `harnesses`), `context` (in `contexts`), `allow_sets` (keys of `allow_sets`, appended to `allow`).
- `model` (required when `models` is non-empty, forbidden when empty) and `reasoning_effort` (`low` < `medium` < `high` < `xhigh` < `max`, at most the model's ceiling).
- `whoami`, `memory`, `tasks`, `capabilities`, `paused`, `dispatch`, `trails`, `max_building`, `max_parked_on_review`, `max_held` (set in the added ant's `[[ant]]` table, as `paused`; without them, `dispatch`, `trails`, `max_building`, `max_parked_on_review` and `max_held` are the template's).
- `max_thread_tokens`, `max_thread_cost`, `max_daily_tokens`, `max_daily_cost`, `max_harnesses`, `prompt_timeout`, `stall_report`, `stall_cancel`, `max_tool_calls` — each at most the template ceiling (unset caps have no ceiling; `0` for `prompt_timeout`, `stall_report`, `stall_cancel` or `max_tool_calls` is allowed only when the template's is `0`).

A template's `fallback` list ([Fallbacks](harnesses.md#fallbacks)) is the fallback list of every ant added from it: a request cannot set or change it, and the template's `harnesses` and `models` bound what a manager picks, not the fallbacks. Its entries must name a known harness, name a model after a colon and appear once; anything else fails config loading. Each ant leaves out an entry naming the harness and model it runs (such as `":claude-haiku-4-5"` for an ant whose manager picked that model) or a fallback an earlier entry names for its harness, and keeps the rest in order.

A template's `env` is fixed, but for two placeholders in its values: `<ant>` becomes the added ant's name and `<manager>` its manager's, so that each ant gets an identity or credentials of its own while a request still sets no `env`:

```toml
env = { GIT_CONFIG_COUNT = "2", GIT_CONFIG_KEY_0 = "user.name", GIT_CONFIG_VALUE_0 = "<ant>",
        GIT_CONFIG_KEY_1 = "user.email", GIT_CONFIG_VALUE_1 = "<ant>@example.com",
        FORGE_TOKEN_FILE = "/srv/tokens/<ant>.token" }
```

For private Git origins, append the [unattended Git helper entries](worktrees.md#unattended-git) after the two identity options above, with an explicit credentials path containing `<ant>`.

The credentials `ants signer` signs for an ant added from the template expire after its `ttl`, and the ant's daemon renews them while the ant is served ([Added ants' credentials](../auth.md#added-ants-credentials)): at half of their lifetime it asks the signer, which gives new credentials valid for the template's `ttl` at that time, so a changed `ttl` reaches an ant at its next renewal. `ttl` is fixed on the template: a request cannot set it, and it is not an `[[ant]]` key. Retiring an ant revokes its keys, whose revocations the account drops once the keys' credentials have expired, so a short `ttl` (`7d`, `1d`) keeps a template whose workers come and go from filling the account's revocation list; a long one outlasts more days without a running signer. Zero and anything under `1h` fail config loading.

Removing a manager from `managers` blocks new additions and the renewal of the credentials of the workers it added, which keep running until their credentials expire; removing the template does the same for its workers.

## Commit signing keys

An ant whose template `env` has Git sign commits with an SSH key in a file (`GIT_CONFIG_*` setting `gpg.format = ssh` and `user.signingkey` to a path, `~/` the user's home) gets that key as `request_ant` adds it, before it is listed: an ed25519 key pair made on the manager's machine with `ssh-keygen` (the private key never leaving it), or the pair already there from an earlier add of the name, signing again. Its public key is listed for the ant's `user.email` in the allowed signers file (`gpg.ssh.allowedSignersFile` of the `env`, else of the user's Git configuration), replacing the lines naming that key. Then the template's `signing_key.register` command, if any, registers it where the ant's commits are checked: a program and its arguments, run in the ant's workdir with the ant's `env`, `<key>` standing for the public key's file, `<fingerprint>` for its SHA256 fingerprint, `<ant>` and `<manager>` as in `env`. ants calls no forge itself; with anthub, `anthub key add <key>` signs in with the `ANTHUB_URL` and `ANTHUB_CREDS` the `env` sets. `request_ant`'s outcome names the key made or found, and what failed: a key that could not be made does not exist, and one not registered is not verified by the forge until a human registers it; neither stops the add.

Retiring the ant (`retire_ant`, `ants retire`) runs `signing_key.retire`, if any, with the same placeholders, before its credentials are revoked, and marks the key's lines in the allowed signers file `valid-before` the retirement, so the commits it signed before stay verified and later ones are refused. The key's files stay: a later `request_ant` of the name signs with the same key, listed and registered again. A template naming a command with an empty program fails config loading.
