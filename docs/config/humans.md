# Human registration

`ants signer` registers a human's new device after a GitHub sign-in (`ants login`, with the bus's bootstrap credentials) when its `--config` has a `[registration]` table, reread per request, and renews the credentials such registrations granted. Without the table, every registration is refused as not enabled. The flow, the grants, name bindings, renewal and offboarding are in [auth.md](../auth.md#registering-humans).

```toml
[registration]
client_id = "Ov23liAbCdEf"                    # the bus's GitHub OAuth App, device flow enabled (required)
orgs = ["acme"]                               # members of these organizations are signed at once
teams = ["acme/core"]                         # ... and members of these teams (org/team slug)
email_domains = ["acme.example"]              # ... and users with a verified email address in these domains
ttl = "30d"                                   # validity of a registered device's credentials (default 30d, at least 1m)
web_ttl = "7d"                                # ... and of a registered web device's (default 7d, at least 1m)
sweep = "6h"                                  # how often memberships are checked again (default 6h; "0": never)
token_file = "~/.config/ants/github-token"    # the signer's GitHub token, mode 0600 (relative to the config file)
# token_store = "github-token"                # or its entry in the OS credential store (service ants)
# github_url = "https://github.com"           # where GitHub signs users in (default)
# api_url = "https://api.github.com"          # GitHub's REST API (default)
```

- **`client_id`:** the client ID of a GitHub OAuth App of the bus with **Enable Device Flow** checked; no client secret is needed. Signing in grants it the scopes `read:org user:email`.
- **`orgs`, `teams`, `email_domains`:** the policy, checked in that order: an active member of a listed organization (grant `org`), then of a listed team (`team`), then a user with a verified email address in a listed domain (`email-domain`; that exact domain, no subdomains) is signed at once. Names are compared without case; organizations are GitHub logins and teams `org/slug`. Anyone else waits for a human's approval ([auth.md](../auth.md#registration-policy)), within `ants signer --approval-timeout` (default `15m`). An empty policy sends every registration to the humans.
- **`ttl`:** how long a registered device's credentials stay valid; a renewal keeps the lifetime they were signed with.
- **`web_ttl`:** how long the credentials of a registered [web device](../auth.md#web-devices) stay valid, a page of the web client whose registration request asks for one; a renewal keeps the lifetime they were signed with.
- **`sweep`:** how often the signer checks again, with its token, the memberships of the GitHub users of live credentials an `org` or `team` grant admitted, revoking every key of a name whose user definitely left ([auth.md](../auth.md#membership-sweep)); the first sweep runs at start. `"0"` turns it off; it is off without the signer's token too.
- **`token_file` / `token_store`:** the signer's own GitHub token, in a file readable by its owner only (`~` and paths relative to the config file allowed) or in an entry of the OS credential store (service `ants`); at most one of them. A classic token with `read:org`, or a fine-grained token with organization members read access, of a member of the listed organizations, as GitHub hides private memberships from others. Optional for registering, where the user's own token reads the memberships otherwise (an organization restricting OAuth App access then hides them unless it approved the app). Renewals never use it: the signer renews from its own records ([auth.md](../auth.md#lifetime-and-renewal)). The [membership sweep](../auth.md#membership-sweep), the only check on GitHub after a registration, needs it, and a token that sees every listed organization and team. `ants auth user NAME --human --github LOGIN` looks users up with it too.
- **`github_url`, `api_url`:** a GitHub Enterprise Server's own URL and REST API (such as `https://ghe.example/api/v3`). `ants login` shows only the device login page of its `--github-url` (default `https://github.com`), so with a GitHub Enterprise Server each person registers with `ants login --github-url https://ghe.example`; lookups by `ants auth user --github` and the membership sweep use these URLs.

`ants signer` must connect to the hub itself (`--nats`), not through a leaf node, whose uplink never carries registration requests, and signs registered devices for its `--js-domain`. `ants daemon` ignores the table. GitHub is the only identity provider.
