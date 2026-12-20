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
fusion_tiers = { "lead-a" = "high" }        # optional operator approval: exact ant name = Copilot SDK Fusion tier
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
- `model` (required when `models` is non-empty, including with an exact Fusion approval; forbidden when empty except for an approved virtual model) and `reasoning_effort` (`low` < `medium` < `high` < `xhigh` < `max`, at most the model's ceiling).
- `fusion_tiers` is template-only operator policy, not a request override: see [Copilot Fusion](#operator-approved-copilot-fusion).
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

## Operator-approved Copilot Fusion

An operator may approve `standard`, `high` or `max` for one exact worker name in its template's `fusion_tiers`. The key is a full ant name, not a glob or a manager name; each value is an exact tier, not a ceiling. An unlisted sibling keeps the ordinary `models` policy: if it lists named models only, `auto` and `fusion` are refused. The approval does not grant `fusion_tier` to a manager's `request_ant` overrides: managers may select `auto` or `fusion` only for the exact name approved in their template, and the signer checks its own template copy. A manager cannot widen the policy: an out-of-policy request reaching the signer goes to a human as usual, but human approval does not amend the template or make the resulting ant entry load outside it. The template's harnesses, contexts, tool rules, fallback and spending bounds still apply; selecting a tier requires a `copilot-sdk` harness, not the built-in ACP `copilot`.

```toml
[[ant_template]]
name = "forge-worker"
managers = ["daruk"]
max_ants = 3
workdirs = ["~/src/ants"]
harnesses = ["sdk"]
models = { "gpt-5" = "high" }
fusion_tiers = { "daruk-pulls" = "high" }

[[ant]]
name = "daruk-pulls"
template = "forge-worker"
added_by = "daruk"
model = "auto"                             # or "fusion"; explicit when the template lists named models
fusion_tier = "high"                       # optional: must equal the approved tier if written
```

With a named model explicitly selected, routing stays with that model and no tier is sent, even for an approved worker; a later SDK model switch back to `auto` or `fusion` uses the approved tier. The virtual models are not named models in `models`: they need no reasoning-effort entry and refuse `reasoning_effort` unless explicitly listed in `models`. An explicitly listed virtual model remains selectable as before, but setting a tier still needs exact operator approval. The local `fusion_tier` may be set by an admin only to the approved value; it cannot add, widen or revoke template policy. Revocation is an operator edit of `fusion_tiers`, not removal of the worker's local tier alone.

A grant or matching local tier alone never activates `auto`: named-only templates require an explicit model, and a template with no `models` keeps its harness default without applying either unless a model is explicitly selected. The grant is still available when an approved SDK worker explicitly running a named model later switches to `auto` or `fusion`; it never passes to a fallback.

To activate an existing worker, first load the template grant while leaving its named model unchanged. A seeded shared named model wins over a local edit: after the grant loads, select `auto` or `fusion` in shared settings as well. If shared `reasoning_effort` is incompatible (the virtual model has no explicit ceiling in `models`), change both fields in one order: `ants ant set daruk-pulls model=auto reasoning_effort=`. Selecting `auto` alone fails while the old effort is still present. Verify the effective model and effort with `ants ant show daruk-pulls`; a named-only template rejects a stale shared record that omits the model, and the daemon serves the machine's local named selection instead.

To roll back, replace `model = "auto"` or `"fusion"` with a named model from `models`, remove the worker's explicit `fusion_tier` if present, and remove its exact `fusion_tiers` entry, in the same config edit. Removing only the policy while the entry still selects a virtual model fails validation if that model is not explicitly listed in `models`; leaving an explicit `fusion_tier` also fails regardless of the model list. A rejected reload keeps the last valid config: the previous grant remains active. Reload the corrected file to apply revocation. If an admin previously selected `auto` in shared settings, restore a named model there too; a stale shared virtual model is refused after revocation when it is not explicitly listed and the daemon serves the machine's named config instead. An explicitly listed virtual model remains selectable without a Fusion tier. No template policy or tier is changed for siblings.

## Commit signing keys

An ant whose template `env` has Git sign commits with an SSH key in a file (`GIT_CONFIG_*` setting `gpg.format = ssh` and `user.signingkey` to a path, `~/` the user's home) gets that key as `request_ant` adds it, before it is listed: an ed25519 key pair made on the manager's machine with `ssh-keygen` (the private key never leaving it), or the pair already there from an earlier add of the name, signing again. Its public key is listed for the ant's `user.email` in the allowed signers file (`gpg.ssh.allowedSignersFile` of the `env`, else of the user's Git configuration), replacing the lines naming that key. Then the template's `signing_key.register` command, if any, registers it where the ant's commits are checked: a program and its arguments, run in the ant's workdir with the ant's `env`, `<key>` standing for the public key's file, `<fingerprint>` for its SHA256 fingerprint, `<ant>` and `<manager>` as in `env`. ants calls no forge itself; with anthub, `anthub key add <key>` signs in with the `ANTHUB_URL` and `ANTHUB_CREDS` the `env` sets. `request_ant`'s outcome names the key made or found, and what failed: a key that could not be made does not exist, and one not registered is not verified by the forge until a human registers it; neither stops the add.

Retiring the ant (`retire_ant`, `ants retire`) runs `signing_key.retire`, if any, with the same placeholders, before its credentials are revoked, and marks the key's lines in the allowed signers file `valid-before` the retirement, so the commits it signed before stay verified and later ones are refused. The key's files stay: a later `request_ant` of the name signs with the same key, listed and registered again. A template naming a command with an empty program fails config loading.
