# Transport

One `nats-server` runs as the hub with JetStream in domain `hub`. Each worker runs a local `nats-server` leaf node on `127.0.0.1:4222` with local JetStream in domain `<machine>` for offline store-and-forward (`ANTS_OUT`). Every `ants` process on a leaf machine uses `nats://127.0.0.1:4222` and `--js-domain hub`; switching uplinks changes only `leaf.conf`. The local `nats-server` runs as a service of its own (`scripts/install-units.sh`) or, with [`[nats_server]`](config.md#managed-nats-server), under `ants daemon` ([operations.md](operations.md#managed-nats-server)). Single-machine setups can connect directly to the hub.

| Path | Endpoint | Proxy and auth | Notes |
|---|---|---|---|
| Leaf over `wss://` | `wss://hub.example.com:443/nats` (`/nats/leafnode`) | Optional `--proxy`; `leaf-<machine>.creds` | Primary uplink behind a TLS-terminating reverse proxy. |
| Leaf over private Dev Tunnel | `nats-leaf://127.0.0.1:7422` via `devtunnel connect` | CLI login or 24 h token; `leaf-<machine>.creds` | Encrypted by tunnel; no public DNS or TLS certificate needed. |
| Leaf over anonymous Dev Tunnel HTTPS | `wss://<id>-8080.<region>.devtunnels.ms:443` | Anonymous tunnel port; `leaf-<machine>.creds` | Private HTTPS ports require `X-Tunnel-Authorization`, unsupported by leaf remotes. |
| Leaf over `tls://` | `tls://hub.example.com:7422` | Optional `--proxy`; `leaf-<machine>.creds` | Direct TLS uplink to an exposed hub leafnode port. |
| Leaf over HTTPS fallback bridge | `nats-leaf://127.0.0.1:7422` via `ants bridge connect` -> `ants bridge serve` | Optional `--proxy` (Basic auth), `--header`, `--token`; `leaf-<machine>.creds` | HTTP/1.1 POST/GET pipe when proxies block WebSocket or gateways need custom headers. |
| Direct client (no leaf) | `nats://`, `tls://`, `ws://`, `wss://` to hub `:4222` or `:8080` | User `.creds`; no HTTP proxy support | Single-machine or leaf-free workers (`devtunnel connect` `:4222`); no offline outbox. |

## Hub

The hub runs JetStream, a loopback client port, a plain WebSocket listener behind a reverse proxy or tunnel, and a loopback leafnode port:

```hcl
server_name: hub
listen: 127.0.0.1:4222
ping_interval: "30s"
jetstream {
  store_dir: "/var/lib/ants/js"
  domain: hub
}
websocket {
  listen: 127.0.0.1:8080
  no_tls: true
  allowed_origins: ["https://hub.example.com"]
  compression: true
}
leafnodes {
  listen: 127.0.0.1:7422
  no_advertise: true
}
# server.conf carries feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true }: no block of the hub's own.
include "server.conf"
resolver { type: full, dir: "/var/lib/ants/jwt" }
```

Without `max_file_store` and `max_memory_store` in its `jetstream` block, the hub takes up to 75% of the disk and of the memory. The accounts `ants auth` issues do not tell these limits, so the daemons warn of a store filling up only when `[storage]` of their config file repeats them (see [JetStream storage](architecture/storage.md#jetstream-storage)).

- `include "server.conf"` resolves relative to the config directory even if prefixed with `/`. Copy `server.conf` (`ants auth init`) next to the hub config; it configures operator/account trust and `max_control_line: 65536` so permission JWTs fit in `CONNECT`.
- `server.conf` preloads three accounts: the system account, the store account `ants-store`, the only one with JetStream, and the bus's account, where every client connects, with JetStream limits of 0. The store account exports privately (each export `token_req`: only an account holding an activation JWT the store account signed imports it, see [Private store exports](auth.md#private-store-exports)), and the bus's account imports with those JWTs under the same names, the JetStream API (`$JS.API.>` and `$JS.*.API.>`, its answers streamed for pulls and batched direct gets), acks and flow control (`$JS.ACK.>`, `$JS.FC.>`), every subject a stream stores (`$KV.>`, `$O.>`, those of `ANTS`, `ANTS_SENSE` and `ANTS_OUT`) as services, and the reply inboxes (`_INBOX.>`, `_INBOX_HOST.>`) and the max-deliveries advisories as streams. A request through a service import gets a reply subject of the store account's own (`_R_.…`), so no client can have its answer stored by naming a stored subject as the reply. Permissions name the same subjects as before; the store account maps its own JetStream domain to the plain API past the import, where permissions are no longer checked, so domain credentials list the domain form of each plain right rather than a wildcard over several (see [JetStream domain](#jetstream-domain)).
- `websocket` routes paths ending in `/leafnode` to leaf connections, `/mqtt` to MQTT, and any other path (such as `/nats`) to client connections. WebSocket and TCP clients authenticate identically with `.creds`.
- `allowed_origins` names the origins of the pages the listener takes: the web client's own, as the browser sends it (scheme, host, and the port when not the scheme's default), which behind the reverse proxy is the public one (`https://hub.example.com`), not the listener's address. `nats-server` refuses a WebSocket upgrade carrying any other `Origin` header (`403 Forbidden`), so no other site's page connects. Never set `same_origin` instead: it refuses the web client's page behind a proxy that terminates TLS or rewrites `Host`, and wherever the page and the listener differ in port. Neither setting concerns a client sending no `Origin` header: the CLI over `ws://` or `wss://` and a leaf node's uplink connect as before, with their credentials. A change of the `websocket` block takes a restart of `nats-server`, which reloads none (`config reload not supported for Websocket`).
- `compression: true` lets a client that asks for it (browsers do) compress its WebSocket frames, cutting a thread's read to about a third on the wire.
- `leafnodes { no_advertise: true }` stops the hub from advertising `127.0.0.1:7422` to leaves, keeping reconnects on the proxy or tunnel address (likewise set `no_advertise: true` on clustered hubs or client WebSocket blocks).
- `resolver { type: full, dir: "..." }`, after the include, replaces `server.conf`'s `MEMORY` resolver (kept as `MEMORY` inside `server.conf` so leaf nodes can set their own directory and because `SIGHUP` cannot switch resolver types): the hub persists pushed accounts across restarts and syncs them to reconnecting leaf nodes (see [Revocation](#revocation)). Preloaded JWTs from `server.conf` apply only when newer than the stored JWT. Give an absolute `dir` (relative paths resolve against `nats-server`'s working directory), and restart the hub when first adding it. `ants auth push` and `ants doctor` check whether the hub runs a `full` resolver (`$SYS.REQ.CLAIMS.LIST`).
- `server.conf` turns on two feature flags, `feature_flags { js_ack_fc_v2: true, js_api_reply_v2: true }`; `ants auth init` and every command writing `server.conf` again write them. Whichever `feature_flags` block comes last, the hub's own or `server.conf`'s, replaces the other whole: a block of the hub's own before the include is dropped without notice, one after it drops `server.conf`'s. Leave the hub's own out, or keep both flags in it. `nats-server` reloads no change of `feature_flags` (`config reload not supported for FeatureFlags`) and then applies nothing else of the reload either, revocations included: restart the hub once after the flags change, as after the first `server.conf` that carries them.
  - `js_api_reply_v2` scopes JetStream source control replies to `$JSC.R.<machine>.*.ANTS_OUT.>`, required for hub outbox sourcing under scoped leaf credentials.
  - `js_ack_fc_v2`: credentials allow only `$JS.ACK.<domain>.<account_hash>.<stream>.<consumer>.…` and `$JS.FC.<domain>.<account_hash>.<stream>.…` (domain `_` without one). Leaf uplinks take `$JS.FC.<machine>.*.ANTS_OUT.>` for the outbox. The pinned nats-server, 2.15.3, the oldest ants runs with, leaves it off by default, so a hub without it refuses every ack (`Permissions Violation for Publish to "$JS.ACK.<stream>.<consumer>.…"`) and redelivers messages until they become dead letters, while all else works: `ants doctor` reports it as the `acks` check (`fail`, its fix naming both flags and a restart), reading the subject acking a message of the colony bucket, which it skips while the colony is empty. Every leaf node needs it too: `ants leaf config` writes it into `leaf.conf`, and `ants setup` into the local server's configuration.

### Revocation

`ants auth revoke NAME` (or `--key U...`) adds user keys to the `revocations` map of their account (the store account for a leaf node's store account uplink, the system account for its system account uplink, the bus's for every other key `issued.jsonl` records, all three for a key it does not know), rewrites `server.conf` (preserving the trusted operator JWT), and pushes the updated account JWTs to `--nats`, the bus's account first, the store account next and the system account last:

- **Hub push:** a short-lived system-account user (`system.nk`, 10 m TTL) publishes `$SYS.REQ.ACCOUNT.<account>.CLAIMS.UPDATE`, closing revoked connections immediately, then probes `$SYS.REQ.CLAIMS.LIST` to report whether a `full` resolver persisted it. Without a `full` resolver, copy `server.conf` to the hub and reload (`SIGHUP`) after every revocation, or restart it when the copy changes the hub's feature flags, as the first `server.conf` carrying them does: `nats-server` rejects such a reload whole, revocations included (`ants auth push` retries unreachable servers).
- **Leaf propagation & catch-up:** leaves join the hub's system account via `leaf-<machine>.system.creds` (subscribe `$SYS.REQ.ACCOUNT.<account>.CLAIMS.UPDATE` and `$SYS._INBOX.<machine_hash>.*`; publish `_INBOX.ants-push.>` and `$SYS.REQ.CLAIMS.PACK`; leaf connections only). Live leaves apply pushes immediately and persist them in their own `full` resolver (`interval: "10s"`). Offline leaves catch up within 10 s of reconnecting to a `full`-resolver hub via `$SYS.REQ.CLAIMS.PACK` (against a `MEMORY`-resolver hub, run `ants auth push` again after reconnect).
- **Uplinks:** revoking `leaf-<machine>` drops that leaf's uplink, store account uplink and system account uplink at the hub (all recorded under the name in `issued.jsonl`); the system account is pushed last, so the leaf hears the revocations of the bus's account before its system account uplink drops.

### Pages on a single machine or a leaf node

A single machine's `nats-server` (`ants setup`) and a leaf node's (`ants leaf config`) have no WebSocket listener, and ants adds none. For local development of the web client, add one by hand, on loopback and for the origin of the development server alone, and restart the server, which reloads no change of that block:

```hcl
websocket {
  listen: "127.0.0.1:4281"
  no_tls: true
  allowed_origins: ["http://127.0.0.1:4280"]
  compression: true
}
```

- Origins are compared as written: `http://localhost:4280` is another origin, which the listener refuses.
- A single machine's server asks for no credentials, so the origin is all that keeps another site's page, open in the same browser, from connecting as the human: `ants doctor` fails (`web listener`) a `websocket` block naming no origin in the configuration of a server without authentication, and names the `allowed_origins` to add.

## Reverse proxy

Caddy passes WebSocket upgrades with no extra config and sets no idle timeout on upgraded connections:

```caddyfile
hub.example.com {
  # tls /etc/ants/hub.pem /etc/ants/hub.key   # private CA; omit for ACME
  handle /nats* {
    reverse_proxy 127.0.0.1:8080
  }
  handle /bridge* {                            # optional: ants bridge serve
    reverse_proxy 127.0.0.1:8423
  }
  handle /hooks* {                             # optional: ants webhook serve
    reverse_proxy 127.0.0.1:8424
  }
  respond 404
}
```

Clients connect to `wss://hub.example.com/nats` (`/nats`); leaves configured with `--uplink wss://hub.example.com/nats` dial `/nats/leafnode`. Proxies with 60 s idle timeouts (such as default `nginx` `proxy_read_timeout`) stay open via 20 s client/leaf pings and 30 s hub pings.

## Client connections

- Every `ants` command accepts `--nats` (`ANTS_NATS_URL`, default `nats://127.0.0.1:4222`), `--creds` (`ANTS_CREDS`), and `--js-domain` (`ANTS_JS_DOMAIN`). Unset, each comes from the config file's `[cli]` section, else its top-level `nats` and `js_domain` (except for `ants daemon` and `ants add`), else the default. Client URLs (`--nats`, `--hub`, `nats` in the daemon and webhook configs) carrying a user and password or a token are refused before connecting, as async-nats would connect without them; authentication uses `.creds` files, whose NKey seed may sit in the OS credential store (`ants keys store`; see [auth.md](auth.md#private-keys-in-the-os-credential-store)). Leaf uplink URLs go to nats-server and are not checked, and leaf uplink credentials keep their seed in the file nats-server reads.
- `tls://` and `wss://` use `rustls` with platform root certificates. `SSL_CERT_FILE=/path/to/ca.pem` replaces the root store on direct client connections and `ants bridge connect`. Behind a local leaf, clients use `nats://127.0.0.1:4222` and private CA trust goes in `ants leaf config --ca-file`.
- Direct clients preserve URL paths and query strings on WebSocket upgrades, send no custom HTTP headers, and ignore `HTTPS_PROXY` and `HTTP_PROXY`. HTTP `CONNECT` proxies require a local leaf node or `ants bridge connect`.
- `ants add --enroll` and `ants enroll` use core NATS subjects (`ants.enroll.*`). Leaf uplinks carry a machine's requests up and their answers down (see [Enrollment behind a leaf node](#enrollment-behind-a-leaf-node)); `ants enroll` on a machine behind a leaf needs that leaf's uplink issued with `--enroll-approver`, or `--nats <hub-url>`. `ants add --hub <url>` sends the request to another server than `--nats`. A manager ant's `request_ant` asks `ants signer` for a new ant's credentials the same way, on `ants.antreq.<manager>`, and its `retire_ant` asks it there to revoke those of an ant it added (see [config.md](config/manager-ants.md#manager-ants)).
- `ants login` connects to the hub (`--hub`) with the bus's public bootstrap credentials (`ants auth bootstrap`, user `bootstrap`), which may only publish on `ants.login.*` and subscribe to `ants.login.*.reply`, with messages of at most 4 KiB (the JWT's payload limit) and no JetStream API, KV or stream access. Its registration requests are core NATS messages, repeated every 5 s for up to 15 min and stored nowhere; `ants signer`, connected to the hub too, answers each on `ants.login.<name>.reply`, sealed to the request's one-off X25519 key, as every holder of the bootstrap credentials hears every answer. Leaf uplinks never carry these subjects. Revoking the bootstrap credentials (`ants auth revoke bootstrap`) closes their connections and stops new registrations; credentials already registered are unaffected. See [auth.md](auth.md#registering-humans).
- The two machines of a [move order](auth.md#moving-an-ant-between-machines) talk on `ants.move.<source>.<order>` and `ants.move.<source>.<order>.reply` (core NATS, with the machines' host credentials, carried by leaf uplinks): a moving ant's package, in sealed chunks of up to 256 KiB. A request unanswered is sent again every 2 s, so a dropped uplink delays the transfer rather than restarting it.
- An ant's `list_reactions` asks on `ants.reactions.<ant>`, and its `react` (or `ants react` with its credentials) on `ants.reactions.<ant>.react` (core NATS, repeated every 2 s for up to 10 s, with the same request id); it hears the answer on `_INBOX.<ant>.reactions`, among its reply inboxes. `ants signer` answers both, `ants webhook serve` listings with each `[[human]]` entry's credentials, all in queue group `reactions`; a daemon without credentials answers itself (see [auth.md](auth.md#wire-acls-and-verification-invariants)). Each answer names its `responder`, `signer` or `webhook`. An answer to a repeated `react` may report no change, an earlier attempt having made it. `ants doctor` asks both as each ant of its config file with credentials, about the nil id, and reports `ant NAME reactions`: who answers, a warning when nothing answers `react` (start `ants signer`) or either.
- An ant's `save_trail` and `remove_trail` ask `ants signer` on `ants.savetrail.<ant>` (core NATS, repeated every 2 s for up to 10 s, with the same request id) to write `ants_trails` for it, and hear the answer on `_INBOX.<ant>.savetrail`, among its reply inboxes; the signers answer in queue group `savetrail`, and a daemon without credentials writes itself (see [auth.md](auth.md#wire-acls-and-verification-invariants)). An answer to a repeated request reports the change done, an earlier attempt having made it. `ants doctor` asks as each ant of its config file with credentials to remove a trail at revision 0, which changes nothing, and reports `ant NAME trail saves`, warning when nothing answers (start `ants signer`).
- An ant's `manage_team` asks `ants signer` on `ants.teamadm.<ant>` (core NATS, repeated every 2 s for up to 10 s, with the same request id) to change a team the ant leads, or one beneath it, in `ants_teams`, and hears the answer on `_INBOX.<ant>.teamadm`, among its reply inboxes; the signers answer in queue group `teamadm`, and a daemon without credentials writes itself (see [auth.md](auth.md#wire-acls-and-verification-invariants)). The request names the stream sequence of the directory as the ant read it: a directory changed meanwhile is answered `changed`, and the daemon reads it again and asks anew. A repeated request gets the first answer. `ants doctor` asks as each ant of its config file with credentials to clear the description of a team at stream sequence 0, which changes nothing, and reports `ant NAME team changes`, warning when nothing answers (start `ants signer`) or the bus keeps no `ants_teams` (`ants init`).
- A read of the milestones, a removal preview or why a task waits asks the keeper on `ants.taskread.<ant>`, `ants.taskread.<human>.person` or, from a web device, `ants.taskread.<human>.web`, and hears the answer on `_INBOX.<ant>.taskread`, `_PERSON.<human>.taskread` or `_INBOX.<human>.taskread.web` ([Tasks](architecture/tasks.md#tasks)).
- The `review_blockers` task read uses those same routes and optional `board` and `task` selectors; over HTTP it is `GET …/review-blockers` ([api.md](api.md)). A board or task the keeper does not hold is denied as not found. The `review_blockers` outcome is an object with `reviews`: each projection carries `task`, optional `episode`, `pull_request`, nullable `head`, `verified_nanos`, `status` (`gap`, `unknown`, `held` or `resolved`), `cause_code`, `cause` and `next_safe_action`. It never exposes forge credentials or private dispatch inputs.
- A task change, an ant's or a human's, asks the keeper in `ants-server serve` on `ants.taskadm.<ant>` or `ants.taskadm.<human>.person` (core NATS, repeated every 2 s for up to 10 s, with the same request id) and hears the answer on `_INBOX.<user>.taskadm`; the service answers in queue group `taskadm`, and a daemon without credentials keeps the log itself (see [architecture.md](architecture/tasks.md#tasks)). A request naming the stream sequence of the task's last record as read is answered `changed` once the task changed meanwhile. A repeated request gets the first answer, from whichever service keeper answers. `ants doctor` asks as each ant of its config file with credentials to note on a task of a board no bus has, which changes nothing, and reports `ant NAME task changes`, warning when nothing answers (start `ants-server serve`) or the bus keeps no `ants_tasks` (`ants init`); it asks as the CLI's human too (`task changes`). Credentials that lack the right to publish on that subject are told apart before anything is asked: the server drops what is asked with them whether a keeper runs or not, so renewing the credentials is the fix.
- The [keeper's blocker ledger](design/colony-blockers.md#keeper-rpc-implementation) uses the ant task-admin subject
  and reply inbox. These operations carry neither a task revision nor an attempt fence. They bypass the task-log reply
  cache, so Take rechecks current lead authority on replay. A receiver passes the inbox envelope ID to Take and
  prompts with the keeper's text. It calls Abandon for terminal non-delivery. After a successful turn, it calls
  Settle before acknowledging JetStream, including when the daemon recovers a stored answer marker. The sender
  integration is planned. A missing-review alert additionally claims `{task, episode, claim, escalate_after?, digest?}`
  on that subject: `claim: false` probes a prior publication and `true` records it once per episode and lead.
  `escalate_after` is the lead's configured interval in nanoseconds; absent or zero permits only the board's lead.
  `digest` carries the published wake `id` and stable `change` (no elapsed time); the claimed outcome returns the
  prior or newly recorded digest. The private episode fences the claim and the shared ledger stores its route
  (`missing_review:TASK`, the episode ID), digest and optional `review_digest_at`; a read resolves that route once
  a fresh ending is known.

## Leaf nodes

`ants leaf config <machine> --uplink <url>` writes the leaf file selected by the active colony’s daemon config (`leaf_config`, then `[nats_server].config`, then the auth directory default). Without a colony config, the default is `~/.config/ants/leaf.conf`. An unavailable named config or an existing managed server file without a recognized uplink requires an explicit path. Use `--out` when writing or `--leaf-config` for outbox membership lookup.

```sh
ants leaf config worker-1 --uplink wss://hub.example.com/nats
ants leaf config worker-1 --uplink wss://hub.example.com/nats --ca-file ca.pem --proxy http://proxy.corp:3128
ants leaf config worker-1 --uplink nats-leaf://127.0.0.1:7422
```

Generated configuration:

```hcl
server_name: "worker-1"
listen: "127.0.0.1:4222"
ping_interval: "20s"
include "auth/server.conf"
resolver { type: full, dir: "/home/alice/.config/ants/jwt", interval: "10s" }
jetstream {
  domain: "worker-1"
  store_dir: "/home/alice/.config/ants/jetstream"
  max_memory_store: 64MB
  max_file_store: 1GB
}
leafnodes {
  remotes: [
    {
      urls: ["wss://hub.example.com:443/nats"]
      account: "A..."
      credentials: "/home/alice/.config/ants/auth/leaf-worker-1.creds"
      tls {}
    }
    {
      urls: ["wss://hub.example.com:443/nats"]
      account: "A..."   # the store account
      credentials: "/home/alice/.config/ants/auth/leaf-worker-1.store.creds"
      tls {}
    }
    {
      urls: ["wss://hub.example.com:443/nats"]
      account: "A..."   # the system account
      credentials: "/home/alice/.config/ants/auth/leaf-worker-1.system.creds"
      tls {}
    }
  ]
}
```

- `--listen` accepts loopback addresses only (default `127.0.0.1:4222`).
- Beside the configuration, `ants leaf config` creates the store account's directory in the JetStream store (`jetstream/jetstream/<store account>/`, holding the file `ants-store-account`), so `nats-server` registers the store account as JetStream starts, before the remotes. Without it, on a first start the team and store accounts' remotes load the store account at once, and `nats-server` (2.15.3 and 2.15.4) may leave the team account without some of its imports from it, the outbox's among them, until the leaf node restarts: while the uplink is up the hub answers everything, and once it drops a send finds no outbox. `ants doctor` checks the directory as `leaf store`.
- Explicit ports (`443`, `80`, `7422`) are always written because `nats-server` defaults portless remote URLs to `7422`.
- Multiple `--uplink` URLs must share one scheme. `tls://` and `wss://` always emit `tls {}` (or `tls { ca_file: "..." }`), preventing plaintext fallback and satisfying `nats-server` when `proxy { url: "..." }` is set. `--proxy` takes `http://host:port` or `https://host:port` without credentials.
- The second remote joins the hub's store account with `leaf-<machine>.store.creds` beside the uplink credentials (written by `ants auth leaf`, required), so the hub's `ANTS_IN` sources the machine's `ANTS_OUT`: it carries the outbox's JetStream API in the machine's domain and its flow control down, and its deliveries and the answers to the hub's requests (`_R_.>`) up. The first remote carries the members' rights in the bus's account. Nothing of the hub's domain crosses the second remote, so a local client's request or put to the hub takes the first remote alone and is stored once: were it allowed there too, the leaf's bus account would also hand a put in the domain form (`$JS.hub.API.$KV.…`) to the leaf's store account through its import, which would pass it up again, storing it twice. A local client's request to the hub's domain crosses the service import of the bus's account on the hub, so its reply mapping (`_R_.…`) lives there; when the uplink reconnects (a renewal applied by reload, a network drop), a pull request in flight keeps waiting on the hub but what is sent through its mapping no longer reaches the client, and a message delivered to it comes again only after its ack wait. Daemons, the push notifications of `ants webhook serve` and `ants hook run` therefore pull with 2 s idle heartbeats and make a new pull request, on a new reply subject, once two missed in a row are told missing a second time, within 6 s of the first (about 8 s of silence): told once, they may only have waited unread behind a process stalled under load, and a request given up then would leave what is delivered to it meanwhile to its ack wait; a daemon that has its leaf node reconnect the uplink (add and retire orders) does so at once for every pull of the process. Dropping the old reply subject withdraws its interest, so the hub's next heartbeat to the old request reaches nobody, which drops it. Readers thus go on within seconds of a reconnect; a message stored in the window between a dropped uplink and the old request's drop may still be delivered to it, and comes again only after its ack wait: 6 s for admin orders, which a daemon decides in stream order per ant all the same ([auth.md](auth.md#admin-orders)). A request crossing the uplink to a responder that does not exist on the hub, such as a direct get of a missing bucket, times out rather than failing at once with no responders, as the hub's import shows interest in every `$JS.*.API.>` subject across the uplink, so the leaf node forwards the request and nothing on the hub answers it: on a hub `ants init` set up, such a read finds its bucket, and a timeout means the hub is out of reach or lacks it. A direct get of a KV bucket that times out so asks the hub's stream list (`STREAM.LIST` filtered on the key's subject, which every user's credentials allow) and reads as a missing bucket when the list, answered within 2 s, names no stream of the bucket; otherwise the timeout stays an error. Routing the hub's domain through the store uplink instead would let a leaf node name a stored subject as the reply of a request into the store account, the hole the layout closes. `ants doctor` checks them as `leaf store uplink`: `leaf.conf` uses them, they are the store account uplink of the leaf's machine, and their permissions version and expiry.
- The first remote connects with `--uplink-creds` (default: `leaf-<machine>.creds` in the auth directory, `--dir`), the uplink credentials `ants auth leaf` wrote, and includes `--server-conf` (default: `server.conf` in `--dir`).
- The third remote joins the hub's system account with `--system-creds` (default: `leaf-<machine>.system.creds` beside the uplink credentials, required), so account pushes reach the leaf (see [Revocation](#revocation)). The `full` resolver after the include overrides `server.conf`'s `MEMORY` one and keeps the last pushed account in `jwt/` beside `leaf.conf`; every 10 s it asks the hub's resolver for newer accounts, to catch up on pushes made while the uplink was down.
- Switch uplinks by rerunning `ants leaf config`: it sends `SIGHUP` through the leaf node service `scripts/install-units.sh` installed for that `leaf.conf` (`launchctl kill SIGHUP gui/<uid>/ants.nats`, `systemctl --user reload ants-nats`) when it runs, or `kill -HUP` to the nats-server an `ants daemon` runs from that `leaf.conf` ([operations.md](operations.md#managed-nats-server)), and otherwise prints the commands to run by hand; local clients stay connected. `nats-server` reloads remotes added and dropped (a remote being its URLs, account and credentials) and their TLS settings, and refuses a reload changing anything else, so other changes (listen address, machine name, `server.conf` path, the proxy of an unchanged uplink) restart the leaf node instead (`launchctl kickstart -k`, `systemctl --user restart`, or `kill -TERM` to the daemon's nats-server, which the daemon starts again), cutting local connections until they reconnect.
- The leaf node's service starts nats-server again after any exit, also a clean one on a `SIGTERM` it did not send, within its 5 s throttle, so the machine's ants rejoin the colony on their own; `launchctl bootout gui/$(id -u)/ants.nats` or `systemctl --user stop ants-nats` keeps it stopped ([operations.md](operations.md#services)).

### JetStream domain

With `jetstream { domain: hub }` on the hub, every `ants` process sets `--js-domain hub` (`ANTS_JS_DOMAIN=hub` or `js_domain = "hub"` in `~/.ants/config.toml`), sending JetStream API and KV requests to `$JS.hub.API.>`. Domain credentials list the domain form of each JetStream API and KV right they allow (`$JS.hub.API.STREAM.INFO.ANTS` beside `$JS.API.STREAM.INFO.ANTS`), never a wildcard over several domains' forms.

- Each leaf runs local JetStream in domain `<machine>` (never `hub`) solely for `ANTS_OUT`. Plain `$JS.API.>` resolves to the leaf, so local clients reach the hub stream and KV buckets only via `$JS.hub.API.>`. The leaf blocks local `$JS.<machine>.API.>` traffic from crossing up while allowing the hub to query `$JS.<machine>.API.>` for outbox sourcing, through the store account uplink only.
- Issue all user, leaf, keeper, and channel-manager credentials with `--js-domain hub`. Because the hub checks publish permissions before and after mapping `$JS.hub.API.>` to `$JS.API.>` (and `$JS.hub.API.$KV.>` to `$KV.>`), domain credentials allow both forms and work on the hub and on leaves. Leaf uplink credentials allow the domain form only: between a hub and a leaf of different domains, `nats-server` denies `$JS.API.>`, `$KV.>` and `$OBJ.>` on the leaf connection both ways and checks what the leaf sends before mapping, so the plain forms never cross the uplink.

### Leaf nodes on a shared cluster

A colony on a shared cluster ([auth.md](auth.md#shared-cluster)) has no system account of the hub's to join: the host keeps it, and the colony's seeds never include it. Its leaf node has two uplinks, the bus's and the store's, and no third. `ants auth leaf` writes `leaf-<machine>.creds`, `leaf-<machine>.store.creds` and `leaf-server.conf` (no `leaf-<machine>.system.creds`); `ants leaf config` takes the shared mode from the missing system account credentials beside the uplink credentials when `leaf-server.conf` is in the auth directory, or with `--no-system` (which also makes `leaf-server.conf` the default `--server-conf`):

```sh
ants auth leaf worker-1 --ant dev-a --human alice --js-domain hub     # in a directory of `ants auth init --shared`
ants leaf config worker-1 --uplink wss://shared.example.com/nats
ants leaf config worker-1 --uplink wss://shared.example.com/nats --no-system --server-conf ~/leaf-server.conf
```

The configuration differs from the one above in two places: it includes `leaf-server.conf` and has no `resolver` block (the file's memory resolver holds the colony's accounts, so a reload or restart never leaves a stale pushed copy), and it has two remotes. A comment line says `A colony on a shared cluster: no uplink to the hub's system account.`, which `ants doctor` reads. A `server.conf` of a self-hosted colony is refused with `--no-system`, and a `leaf-server.conf` without it.

- **Local clients** connect to the leaf node with their own credentials and are checked against the colony's bus and store accounts as `leaf-server.conf` names them, signed by an operator of the leaf node's own (`leaf-operator.nk`), so the leaf node needs neither the host's operator nor its system account. The hub checks the uplinks against the host's account JWTs, which carry the same account keys.
- **Outbox:** the second remote joins the store account exactly as above, so the hub's `ANTS_IN` sources `ANTS_OUT` over it: what the machine's ants send while the uplink is down waits on the leaf node and the hub takes it once back (`ants leaf outbox`, with the feature flag `js_api_reply_v2` on the host's servers).
- **Revocation:** no push reaches the leaf node, as a leaf node of a shared cluster hears no system account. A revocation reaches its local clients by copying a new `leaf-server.conf` (from `ants auth leaf MACHINE`, which writes it again with the revocations in force) to the leaf node's machine and reloading the leaf node (`SIGHUP`, as for an uplink switch): `nats-server` 2.15.3 reads the included accounts again, closes the revoked client's connection and refuses its credentials from then on, and leaves the other local connections open (a restart does the same, cutting them all). The uplinks' revocation is the host's, at the hub.
- **Doctor:** `ants doctor` reports `ok leaf system uplink: shared-cluster leaf (no hub system account uplink)` and checks the rest as for a self-hosted leaf node: the uplink and store uplink credentials, the local listener and the hub's sourcing of the outbox.

A machine running more than one leaf node (a colony on each) gives each `--listen 127.0.0.1:<port>` and `--out ~/.config/ants/colonies/<name>/leaf.conf`; its JetStream store sits beside that file, so the outboxes never collide.

### Leaf uplink credentials

```sh
ants auth leaf worker-1 --ant dev-a --ant dev-b --ant system-messenger --human human --human alice --js-domain hub
ants auth leaf worker-1 --ant dev-a --webhook github --js-domain hub
ants auth leaf worker-1 --add-ant dev-c --remove-webhook github --js-domain hub
ants auth leaf worker-1 --js-domain hub                  # the same members again
ants auth leaf forge-host --forge --js-domain hub
```

`--forge` adds the forge's hub rights to the uplink independently of its member list. Reissuing the uplink keeps those
rights unless `--no-forge` is given. The forge connects to the leaf using its own `ants auth user anthub --forge`
credentials. Forge traffic does not use the leaf outbox.

`--keeper` likewise adds the keeper's rights ([auth.md](auth.md#keeper-credentials)), without the buckets held in memory, which
only a keeper connected to the hub keeps; `--no-keeper` takes them off again.

`ants auth leaf` writes `leaf-<machine>.creds` (`leafnodes.remotes[].credentials`) and `leaf-<machine>.store.creds`, the store account's outbox sourcing credentials, recorded in `issued.jsonl` with the uplink's name and lifetime (kind `leaf-store`) and revoked with it (`ants auth revoke leaf-<machine>`) (`$JS.<machine>.API.*.ANTS_OUT`, the durable consumer's lookups and resets `$JS.<machine>.API.CONSUMER.INFO.ANTS_OUT.ANTS_IN` and `$JS.<machine>.API.CONSUMER.RESET.ANTS_OUT.ANTS_IN` and its flow control down; `$JS.S.<machine>.>`, `$JSC.R.<machine>.*.ANTS_OUT.>` and `_R_.>` up). Those of the uplink:

- Sets `allowed_connection_types: ["LEAFNODE", "LEAFNODE_WS"]`, rejecting client connections.
- Grants the union of listed `--ant`, `--human` (`--ant human` also counts as human), and `--webhook` permissions (read from `<webhook>.creds`), an `--ant` that `issued.jsonl` records as a human's assistant (credentials neither revoked nor expired) taking an assistant's rights ([auth.md](auth.md#assistants)), plus subject anchors without a `*` (such as `ants.inbox.dev-a.dev-a`, `$JS.ACK._._.ANTS.admin-worker-1.>`) so hub wildcard stream, ack and flow control interest crosses the uplink, also after the hub takes an update of the bus's account.
- Carries enrollment requests up (publish `ants.enroll.*`) and their answers down (subscribe `ants.enroll.*.reply`), and likewise each of its ants' requests for new ants (`ants.antreq.<ant>`, answered on `ants.antreq.<ant>.reply`) for reactions (`ants.reactions.<ant>` and `ants.reactions.<ant>.react`, answered in its reply inboxes, `_INBOX.<ant>.reactions`) to save or remove trails (`ants.savetrail.<ant>`, answered on `_INBOX.<ant>.savetrail`) and to change teams (`ants.teamadm.<ant>`, answered on `_INBOX.<ant>.teamadm`), never other machines' requests or answers from the machine.
- Carries the admin orders and approval decisions each `--human` member sends up (literal anchors `ants.admin.<human>.<human>` and `ants.approvals.<human>.<human>`, so the hub stream's `ants.admin.>` and `ants.approvals.>` interest crosses the uplink, also after the hub takes an update of the bus's account such as a pushed revocation) and, for the host of the machine, its consumer `admin-<machine>` of those orders down, their outcomes up, its enrollment requests for [add and retire orders](auth.md#adding-and-retiring-an-ant-by-order), and the creation of, appends to and direct gets of sense's event logs in `ANTS_SENSE` ([architecture.md](architecture/stores.md#stores-and-subjects)).
- Carries renewal requests up (publish `ants.renew.*`) and their answers down (subscribe `ants.renew.*.reply`), so `ants renew` works behind the leaf; each request proves the credentials it renews by signature (see [auth.md](auth.md#renewing-over-nats)). A human's credentials carry the request of the uplink itself, which connects as no client.
- Never carries registration requests (`ants.login.*`) or their answers, even with `--enroll-approver`: `ants login` and the `ants signer` answering it connect to the hub (see [auth.md](auth.md#registering-humans)).
- With `--enroll-approver`, for the machine holding the account key, also carries what `ants enroll` and `ants signer` need: every request down, answers up, tool requests to humans up and their decisions down, the admission of a new ant into `ANTS`, `ants_links` and `OBJ_ants_files` (stream info and update, replies under `_INBOX._enroll`), ants' reactions requests down with the reads of `ANTS` and `ants_reactions`, the reaction writes and the answers up, ants' trail saves down with the reads and writes of `ants_trails` and the answers up, ants' team changes down with the reads of `ants_teams` and `ants_identities`, the directory's writes and the answers up, and the task requests of ants and humans down with the reads of `ants_tasks`, `ants_boards`, `ants_task_queue`, `ants_teams`, `ants_identities` and `ants_humans`, the writes of the task log and the queue and the answers up. Later runs keep it until `--no-enroll-approver`.
- Excludes `ants.out.>`. Local clients authenticate individually against `server.conf`; the leaf filters traffic to uplink bounds so unauthorized local clients cannot drop the uplink. Each run records members in `issued.jsonl` so a bare `ants auth leaf <machine>` reissues the previous set (`--add-ant`, `--add-human`, `--add-webhook` and the `--remove-*` counterparts adjust it, `--remove-ant` also taking an ant an earlier run had that left since, as a retired ant does when the machine could not write the uplink credentials a retire order renewed without it; see [auth.md](auth.md#credentials-across-upgrades)).
- **Taking reissued credentials:** `ants auth leaf` issues new user keys for all three uplinks and writes them over the files in place, but `nats-server` (2.15.3) reads an uplink's credentials file only when the uplink connects, and a reload (`SIGHUP`) of an unchanged `leaf.conf` keeps every uplink connected as the users before, members and revocations of the old credentials included. So when this machine's `leaf.conf` (the active colony's, else `~/.config/ants/leaf.conf`) uses the reissued files, `ants auth leaf` respells their `credentials` paths there (as `ants renew` does for the uplink alone) and reloads the leaf node, which connects those uplinks again with the new users and keeps local connections up; when it does not, as on the machine holding the account key, it prints, for the leaf node's machine once the files are in place there, to restart the leaf node's `nats-server` for the reissued uplink credentials to take effect, or to run `ants leaf config` again there. `ants leaf config` run over an unchanged configuration respells the kept uplinks' paths before its reload in the same way. Where credentials and an `ants` binary of another permissions version move together, stage the reissued files and swap them in with the binary, then restart the leaf node ([auth.md](auth.md#credentials-across-upgrades)). `ants doctor` checks it as `leaf uplink keys` ([operations.md](operations.md#services)).
- **Size ceiling:** each ant adds ~5.5 KB (~5.9 KB with `--js-domain`, which allows the JetStream API and KV in their domain form only), an assistant ~4.1 KB (~4.5 KB), as it holds none of an ant's reader consumers, plus ~2.4 KB (~2.7 KB) once for the human reads all assistants share. `ants auth leaf`, `ants enroll approve` and `ants signer` refuse uplink JWTs over `252 KiB` (~42 ants with a domain, ~46 without), well within the `16 × max_control_line` (1 MiB) `nats-server` takes in a leaf's `CONNECT`, so the replies carrying a renewed one stay within the 1 MB `max_payload`; run extra ants behind a second leaf under another machine name. The store account uplink's JWT stays ~1.2 KB, whatever the members.

### Enrollment behind a leaf node

```sh
ants auth enroll dev-c                                            # account-key machine
ants add dev-c --workdir ~/src/app --enroll enroll-dev-c.creds    # leaf machine
ants enroll approve dev-c --js-domain hub                         # account-key machine
```

- **Request & verification:** `ants add --enroll` reads `server_name` and uplink credentials from `leaf.conf` (`--leaf-config`), signing the request with both the enrollment key and the leaf uplink key; host credentials asked for too are those of the leaf's machine, the only ones an approval through that uplink grants ([auth.md](auth.md#host-credentials-over-nats)). `ants enroll` rejects expired, revoked or mismatched enrollment/uplink JWTs or invalid signatures.
- **Approval & uplink reconnect:** `ants enroll approve` re-signs the leaf uplink JWT to add the ant (`leaf_jwt`), records the ant in `issued.jsonl`, and admits it to `ANTS` and `ants_links` outbox sourcing if `ANTS_IN` sources the machine. `ants add` writes `<ant>.creds` and the renewed uplink credentials (unless modified concurrently), reloads `ants.daemon`, and then has `ants.nats` connect the uplink again with the new file: it toggles `./` on the remote's `credentials` path in `leaf.conf` and reloads `ants.nats` (`SIGHUP`), or the nats-server an `ants daemon` runs from `leaf.conf`, reconnecting only the uplink while local clients stay connected. Without either, it prints the commands. `ants renew` does the same when the renewed file is the leaf's uplink credentials.
- **Add and retire orders:** the daemon of a machine running a leaf node (`~/.config/ants/leaf.conf`) asks `ants signer` about an `add` order's key across the uplink, with its host credentials and the uplink credentials of `leaf.conf`; the signer renews the uplink JWT and admits the ant into outbox sourcing, and the daemon writes the renewed uplink credentials and reconnects the uplink as above before listing the ant (see [auth.md](auth.md#adding-and-retiring-an-ant-by-order)). A `retire` order asks the same way, as a manager's `retire_ant` does: once the signer revoked the ant's keys, it renews the uplink JWT for the same key without what it allowed only for the ant, drops the ant from the leaf's members in `issued.jsonl` and from outbox sourcing, and the machine writes the renewed uplink credentials (asking again when they changed meanwhile) and reconnects the uplink as above, so a long-lived leaf's uplink JWT does not grow toward its size limit. The ant is retired even when this fails (signer without the uplink credentials, renewal refused, write failed); the outcome then says so and that `ants auth leaf M --remove-ant ANT` and `ants leaf outbox M --remove-ant ANT` drop it.
- **`ants retire` and `ants auth revoke`:** where the account key is, revoking an ant's last live key drops it the same way from the leaf node of the machine they run on: the uplink credentials of `leaf.conf` renewed without it and reconnected, then the ant dropped from the members in `issued.jsonl` and from outbox sourcing. For a leaf node of another machine they print `ants auth leaf M --remove-ant ANT` and `ants leaf outbox M --remove-ant ANT` to run ([auth.md](auth.md#issuing-and-revoking-credentials)).
- **Manager `request_ant`:** signs with the manager's credentials instead of enrollment credentials (`ants signer` renews the uplink JWT and outbox admission). To avoid dropping local client connections on restart, the daemon toggles `./` on the remote's `credentials` path in `leaf.conf` and reloads `ants.nats`, or the nats-server it runs from `leaf.conf` (`SIGHUP`), reconnecting only the uplink.

## Store and forward

Run `ants leaf outbox` as a human while the leaf is connected to the hub, on the machine (through its leaf node) or off it (and rerun when ants or humans on the machine change). Without `--ant` or `--human`, it admits those the uplink credentials of the machine's `leaf.conf` carry (`--leaf-config FILE`), changed by `--add-ant`, `--add-human`, `--remove-ant` and `--remove-human` (`--remove-ant` also taking an ant the uplink credentials no longer carry, as after `ants auth leaf M --remove-ant ANT`, when the hub still takes from the outbox for it or the auth directory, `~/.config/ants/auth`, kept it among the members once; the hub then takes nothing more of it):

```sh
ants leaf outbox worker-1 --ant dev-a --ant dev-b --ant system-messenger --human human --human alice
ants leaf outbox worker-1
ants leaf outbox worker-1 --remove
```

```mermaid
flowchart LR
    subgraph leaf["Leaf node (domain: worker-1)"]
        out["ANTS_OUT<br/>ants.out.>"]
        cons["Durable consumer<br/>ANTS_IN"]
        out --> cons
    end

    subgraph hub["Hub (domain: hub)"]
        intake["ANTS_IN<br/>ants.in.worker-1.>"]
        ants["Stream ANTS<br/>ants.*"]
        links["KV ants_links"]
        owners["KV ants_owners"]
        files["OBJ_ants_files"]
        intake --> ants
        intake --> links
        intake --> owners
        intake --> files
    end

    cons -->|"leaf uplink"| intake
```

JetStream sources move buffered messages to the hub automatically across outages and restarts:

1. **Leaf outbox (`ANTS_OUT`)**: in domain `<machine>` (`ants.out.>`, file storage, 30 d retention). When publishing to `ANTS` fails with no stream / no responders or times out, clients write the same payload and `Nats-Msg-Id` to `ants.out.<rest>`; likewise each chunk of an attachment the hub's store `OBJ_ants_files` does not take goes to `ants.out.files.<handle>.<n>` with its `Ants-Attachment` header and `Nats-Msg-Id` (`<handle>.<n>`).
2. **Hub intake (`ANTS_IN`)**: sources each machine's `ANTS_OUT` via `$JS.<machine>.API` under `ants.in.<machine>.>`, isolating machines from each other, through the durable push consumer `ANTS_IN` on `ANTS_OUT` (delivery `$JS.S.<machine>.ANTS_IN`, acked by flow control, 1 s heartbeats) that `ants leaf outbox` creates on the leaf node (nats-server durable sourcing, 2.14+).
3. **Hub admission (`ANTS`, `ants_links`, `ants_owners` and `OBJ_ants_files`)**: `ANTS` sources from `ANTS_IN` per admitted user only subjects allowed for that role (`ants.out.inbox.*.<ant>`, `ants.out.notes.*.<user>`, `ants.out.chan.*.<user>`, `ants.out.dead.<ant>`, `ants.out.timeline.*.<ant>`, or `ants.out.inbox.>` for all machine inboxes when a human is listed), rewriting them to `ants.*`. `ants_links` sources `ants.in.<machine>.ants.out.links.<ant>.*.*` into `$KV.ants_links.<ant>.<thread>.<recipient>`. When a human is listed, `ants_owners` sources `ants.in.<machine>.ants.out.owners.*.*` into `$KV.ants_owners.<thread>.<recipient>`; its stream refuses a second record of a key, but drops one repeating the first's `Nats-Msg-Id` (`owner.<key>`) for as long as it keeps records, so no record from an outbox is refused, which would stall the source. When the store `ants_files` exists, `OBJ_ants_files` sources `ants.in.<machine>.ants.out.files.<ant>.>` per ant into `$O.ants_files.C.<ant>.>`, or `ants.in.<machine>.ants.out.files.>` into `$O.ants_files.C.>` once for all senders when a human is listed, as a human writes under any sender; it drops a chunk repeating one's `Nats-Msg-Id` within its 24 h window, so a chunk stored directly and its buffered twin are stored once and none is refused. Unadmitted subjects stay in `ANTS_IN`. New admissions start after current `ANTS_IN` entries, and `Nats-Msg-Id` deduplicates within `ANTS`'s 24 h window. Only `ANTS` needs that window: a message stored directly never passes through `ANTS_OUT` or `ANTS_IN`, so it and its buffered twin meet in `ANTS`, which drops whichever lands second, sourced or published.

`ants leaf outbox` creates the consumer `ANTS_IN` unless the leaf node holds it already, updates sources, and waits up to 10 s for `ANTS_IN` to hear from `ANTS_OUT`. If inactive, it fails naming both feature flags of `server.conf` (`js_ack_fc_v2` and `js_api_reply_v2`) for the hub, as `ants doctor` does, while leaving the setup in place. When the leaf node lost the consumer with its store, it creates it again to start after the last message `ANTS_IN` took from the outbox, so nothing is taken twice. `ants leaf outbox --remove` leaves the consumer on the leaf node, holding its place, from which setting the outbox up again goes on.

After the hub's `nats-server` restarts, `ANTS_IN` asks each leaf node to reset its consumer `ANTS_IN` (`CONSUMER.RESET`) at once; a leaf node not yet connected misses that request, which times out after 5 s. The hub then listens on the consumer's delivery subject and asks again as soon as the leaf node, back, sends the consumer's first heartbeat, so the source resumes within seconds of the leaf node or the hub coming back, after the consumer's ack floor. Until then the source reports `active: -1` (nothing heard since the start) and `ants doctor` warns. The source resumes by itself; to cut the wait short, run `ants leaf outbox` again with the leaf node connected: finding its source of `ANTS_IN` silent, or last heard from over 10 s before, it drops that source and adds it back, which has the hub ask at once and go on after the last message `ANTS_IN` took from the outbox, or from where the consumer is.

| Operation | While leaf uplink is down |
|---|---|
| Inbox messages and replies (`ants ask`, daemon replies, ant messages) | Buffered in `ANTS_OUT`; daemons record unacked requests in `<home>/answered` and ack redeliveries on reconnect (ignoring `"no responders"`) without re-prompting. A message in hand whose handling needs the hub (its attempt marker, its thread's session) waits in hand, spending no attempt and starting no new prompt, until the hub answers ([architecture.md](architecture/storage.md#dead-letters)). |
| Unsequenced notes (`ants notes <thread> TEXT`), channel posts (`ants post`, daemon replies), passed links (`ants_links`) | Buffered in `ANTS_OUT` and sourced into `ANTS` or `ants_links` on reconnect. |
| Daemon dead letters (`ants.dead.<ant>`) | Buffered in `ANTS_OUT` and noted in `<home>/buried`; notice and `+TERM` run on redelivery (or within 30 s of reconnect on the 6th extra delivery) after checking `deadread-<ant>` against duplicates landing past the 24 h window. |
| Pull consumers, acks, stream reads (`ants inbox`, `ants channel read`, `ants notes`, `ants dead list`/`replay`) | Fail immediately; require the hub stream. |
| Sequenced `post_notes`, tool approvals (`ants.approvals.*`), channel admin (`ants.chanadm.*`), `ants cancel` of a prompt on another machine (`ants.cancel.*`), `ants queue` of an ant on another machine (`ants.queue.*`), an assistant's cancel, queue and withdrawal requests for its human | Fail immediately; require live hub coordination or optimistic concurrency. |
| Admin orders (`ants.admin.*`) | No outbox keeps an order: sending one from the machine fails at once, saying the hub is out of reach and the order was not stored, so none lands late; send it again once the uplink is back. One sent from elsewhere waits in `ANTS`, pending, until the uplink is back and the machine's daemon takes it from consumer `admin-<machine>`. |
| Enrollment (`ants.enroll.*`) | `ants add --enroll` keeps repeating its request until the uplink is back and an answer comes or the enrollment credentials expire or are refused. |
| Requests for new ants (`ants.antreq.*`) | `request_ant` keeps repeating its request until the uplink is back and an answer comes or its timeout passes. |
| Requests for reactions (`ants.reactions.*`, `ants.reactions.*.react`) | `list_reactions`, `react` and an ant's `ants react` repeat the request for up to 10 s, then report that no answer came (for `react`, that the reaction may not be made). |
| Renewal (`ants.renew.*`) | `ants renew` keeps repeating its request until the uplink is back and an answer comes or the credentials expire. |
| KV writes (`ants_colony`, `ants_sessions`, `ants_attempts` (`ants withdraw` included), `ants_channels`, `ants_humans`, `ants_chains`, `ants_machines`, `ants_read`, `ants_presence`, `ants_devices`, `ants_notify`, `ants_reactions`, `ants_threads`, `ants_identities`, `ants_trails`, `ants_trail_runs`, `ants_trail_tips`, `ants_trail_ratings`, `ants_trail_map`, `ants_teams`, `ants_webhooks`) | Fail immediately so late puts cannot overwrite newer keys; daemons refresh `ants_colony` every 10 s on reconnect (after a restart of nats-server, once `ants signer` or a CLI keeping a presence created the bucket again, or at once a daemon connected without credentials). |
| Attachments (`ants_files`) | Chunks the store does not take are buffered in `ANTS_OUT` and sourced into `OBJ_ants_files` on reconnect, the same chunk at most once within 24 h. `ANTS` and `OBJ_ants_files` source apart, so a reader missing a chunk of an attachment made within the hour (by the time in its UUIDv7 id, the start of the hour-long period it was made in, so within two hours of that), or carried by a message the hub stored within the hour (a message kept in an outbox through a longer outage is stored on reconnect), retries for up to 60 s before showing it unavailable. Readers holding the message (prompt images, the `read_attachment` MCP tool on the handled message's handles, `ants chat`) go by its stored time; `ants attachment get` looks the carrying message up among those stored on its subject within the hour: with a human's or an assistant's credentials by message gets, with an ant's through a spare `inbox-<ant>_<n>`, `notes-<ant>_<n>` or `chanread-<ant>_<n>` filtering that subject (an inbox message the ant sent, which only its daemon reads back through `sentread-<ant>`, is not looked up). |
| Owner records (`ants_owners`, from `ants ask`) | Buffered in `ANTS_OUT` ahead of the message and sourced into `ants_owners` on reconnect; a second record of a thread and ant is dropped as a repeat. `ANTS` and `ants_owners` source apart, so a daemon holds a human's message sourced from an outbox (`Nats-Stream-Source`) up to 10 s until its thread's owner is recorded for the ant. Webhooks reach the hub directly and record no owner in an outbox, nor does an assistant's `send_for_human` its owner record for its human. |

### Republishing and live waiters

Sourced messages enter `ANTS` without a core NATS publish on `ants.inbox.*`. `ants init` configures `ANTS` to republish stored `ants.inbox.*.>` messages to `_INBOX.{{wildcard(1)}}.stored.>`. Live inbox waiters subscribe to both `ants.inbox.<user>.>` and `_INBOX.<user>.stored.>` (deduplicating the last 1,024 messages by `Nats-Msg-Id`), accepting `_INBOX.<user>.stored.<rest>` messages only when they carry no reply subject, a single `Nats-Stream: ANTS` header and a single `Nats-Subject: ants.inbox.<user>.<rest>` header (blocking spoofed direct-get or push-consumer deliveries).

Because core NATS republishes do not cross a down uplink, waiters also poll `ANTS` across outages:

- **`ants ask --wait` / `--follow`**: polls `ANTS` every 5 s (up to 100 messages/round from the starting sequence): humans via batched direct gets (`$JS.API.DIRECT.GET.ANTS`, `next_by_subj`) updating `ants_read`, assistants via the same gets; other ants via short-lived no-ack spare consumers `inbox-<ant>_1..2` (`inactive_threshold` 30 s, state in memory: a consumer created right after a deleted one of the same name could otherwise start from the state that one left on disk).
- **Daemon `ask_ant` and escalation waiters**: listen on live subscriptions while connected and receive outage replies via durable consumer `inbox-<ant>` on reconnect.
- **`ants post --wait` / `--follow`**: subscribes to `ants.chan.<channel>.>` and polls stored channel posts every 5 s (humans and assistants via batched direct gets; other ants via `chanread-<ant>_1..2`), starting from the publish ack sequence or 5 m before send time if buffered in `ANTS_OUT`, deduplicating the last 1,024 post IDs.
- **Reactions while following** (`ants inbox -f`, `ants ask -f`, `ants post -f`): credentials holding `$JS.API.CONSUMER.CREATE.KV_ants_reactions` (humans) open one ordered push consumer (`DeliverPolicy::New`, headers only) on `$KV.ants_reactions.>` before the message is sent or the inbox read, and print changes to shown messages; ant credentials skip it silently, and a consumer that cannot be created logs one warning while following continues.

## HTTPS fallback bridge

Where TLS-inspecting proxies block WebSocket upgrades, `ants bridge` carries a leaf's TCP uplink over HTTP/1.1 requests:

```mermaid
flowchart LR
    leaf["nats-server leaf"] -->|"nats-leaf://127.0.0.1:7422"| connect["ants bridge connect"]
    connect ==>|"HTTPS POST / GET"| proxy["Reverse proxy"]
    proxy --> serve["ants bridge serve"]
    serve -->|"127.0.0.1:7422"| hub["Hub nats-server"]
```

```sh
# hub (behind reverse proxy /bridge* -> 127.0.0.1:8423)
ANTS_BRIDGE_TOKEN=... ants bridge serve                                     # --listen 127.0.0.1:8423 --upstream 127.0.0.1:7422

# worker
ANTS_BRIDGE_TOKEN=... ants bridge connect https://hub.example.com/bridge    # --listen 127.0.0.1:7422
ants leaf config worker-1 --uplink nats-leaf://127.0.0.1:7422
```

`--token-file FILE` reads the token from `FILE` at start instead of `--token` or `ANTS_BRIDGE_TOKEN`, keeping it out of the command line and environment.

- **Protocol**: under `<path>`, `POST /open` dials `--upstream` (10 s timeout, max 256 sessions) and returns a 128-bit hex id; `POST /s/<id>?off=N` sends upstream bytes at offset `N` (`204`); `GET /s/<id>?off=N` acks bytes before `N` and long-polls up to 20 s for bytes from `N` (empty `200` on timeout, `410` on EOF); `DELETE /s/<id>` closes the session. One request per direction is in flight, max 128 KiB per body, 1 MiB downstream buffer per session.
- **Retries and lifetime**: byte offsets make retries idempotent. `ants bridge connect` retries connection and `5xx` errors with backoff up to 4 s for 60 s; `ants bridge serve` expires sessions idle for 60 s, after which the worker drops the local socket and the leaf opens a new session.
- **Auth, TLS, proxies, headers**: `LEAFNODE` auth (`leaf-<machine>.creds`) runs inside the TCP stream; `--token` (`ANTS_BRIDGE_TOKEN`) adds constant-time `Bearer` checks on HTTP requests. `ants bridge connect` uses `rustls` (`SSL_CERT_FILE`), supports `--proxy http://[user:password@]host:port` (Basic auth), and sends repeatable `--header 'Name: value'`. Prefer `wss://` where WebSocket works.

### `ants bridge` as a service

Write the shared bearer token to a file (`0600`) on both machines, e.g. `openssl rand -hex 32 > ~/.config/ants/bridge.token`, then:

```sh
# hub
scripts/install-units.sh --nats-conf ~/.config/ants/hub.conf --no-daemon --bridge-serve --bridge-token ~/.config/ants/bridge.token
# worker
scripts/install-units.sh --bridge https://hub.example.com/bridge --bridge-token ~/.config/ants/bridge.token \
    [--bridge-proxy http://[user:password@]proxy:3128] [--bridge-ca corp-ca.pem]
```

- **Units**: `--bridge-serve` installs `contrib/launchd/ants.bridge-serve.plist` or `contrib/systemd/ants-bridge-serve.service` (`ants bridge serve --token-file FILE`, default `--listen` and `--upstream`); `--bridge URL` installs `contrib/launchd/ants.bridge.plist` or `contrib/systemd/ants-bridge.service` (`ants bridge connect --token-file FILE [--proxy URL] URL`, `SSL_CERT_FILE` from `--bridge-ca`). Both restart at most every 10 s after any exit (`~/Library/Logs/ants/bridge.log`, `bridge-serve.log`, or `journalctl --user -u ants-bridge -u ants-bridge-serve`). `--bridge` excludes `--devtunnel`: both listen on `127.0.0.1:7422`.
- **Start order**: systemd starts `ants-nats` after `ants-bridge` on the worker, and `ants-bridge-serve` after `ants-nats` (pulling it in) on the hub. launchd has no start order: the worker's leaf node retries its uplink until `ants.bridge` listens, and on the hub, sessions opened before `ants.nats` listens fail and the leaves retry them.
- **Token rotation**: the token file is read at each start; replace it on both ends and restart `ants.bridge-serve` / `ants-bridge-serve` and `ants.bridge` / `ants-bridge` (`launchctl kickstart -k gui/$(id -u)/<label>` or `systemctl --user restart <unit>`).
- **Checks**: `ants doctor` finds the installed units and checks that each runs, that its token file exists with mode `0600`, that its bridge answers within 5 s and takes the token (`bridge url` through the unit's proxy, `--header` values and `SSL_CERT_FILE`, `bridge serve url` on the listen address), and that it carries a connection to the hub's leafnode port (`bridge pipe`, `bridge serve pipe`), naming the fix of each problem. The pipe check opens a session of its own and takes within 5 s the first line the upstream sends, which must be the INFO a leaf node takes from a leafnode port only (a client id, and `leafnode_urls` or `info_on_connect`); on the worker, a connection to `ants bridge connect`'s listen address then takes it as the leaf node's uplink does. Neither sends anything up, so the hub sees a leafnode connection come and go unauthenticated; `ants bridge connect` carries each local connection in a session of its own, so the leaf node's uplink is left alone (a leaf node from `ants leaf config` has no monitoring port telling its remotes' state). The check fails, naming the fix, when `ants bridge serve` reaches nothing at `--upstream` (`502`, the hub's nats-server down or not listening for leaf nodes there), when the upstream is another port (such as the client port), when the session opened is not found by the next request (requests reaching different `ants bridge serve` processes), and when the running `ants bridge connect` carries nothing though a session of the doctor's does: it was started with another token, URL or proxy than its unit and token file now give, and a restart reads them again.
- **Proxy credentials**: `--bridge-proxy` credentials appear in the installed unit and the process arguments. `--header` values (e.g. `X-Tunnel-Authorization`) and other `--listen` or `--upstream` addresses need an edit of the installed unit.

## Dev Tunnels

Host a persistent private tunnel on the hub after signing in (`devtunnel user login -g -d`):

```sh
devtunnel create ants-hub
devtunnel port create ants-hub -p 7422                   # TCP leafnode port for worker leaves
devtunnel port create ants-hub -p 4222                   # optional: TCP client port for leaf-free workers
devtunnel port create ants-hub -p 8080 --protocol http   # optional: WebSocket listener (https/wss URL)
devtunnel host ants-hub                                  # or as a service: install-units.sh --devtunnel-host ants-hub
```

Connect from a worker:

```sh
devtunnel connect ants-hub.<region>                      # or -t "$(cat connect.token)"
```

`devtunnel connect` binds forwarded ports on loopback (`127.0.0.1` and IPv6 loopback) with identical port numbers, requiring NATS clients or the leaf in the same network namespace. Point a worker leaf at `nats-leaf://127.0.0.1:7422`; when running a local leaf on `127.0.0.1:4222`, omit port `4222` from the tunnel or move `--listen` to avoid port collision.

Direct `wss://` to `https://<tunnel-id>-8080.<region>.devtunnels.ms` requires anonymous port access (`devtunnel access create ants-hub -p 8080 --anonymous`) with NATS `.creds` enforcing auth; never expose the NATS monitoring port. Private HTTPS ports require a cookie or `X-Tunnel-Authorization: tunnel <token>`, which only `ants bridge connect --header` can send.

### `devtunnel host` as a service

On the hub, `scripts/install-units.sh --devtunnel-host ants-hub` (`--devtunnel-bin PATH`) installs `contrib/launchd/ants.devtunnel-host.plist` or `contrib/systemd/ants-devtunnel-host.service`, restarting `devtunnel host` at most every 30 s whenever it exits (`~/Library/Logs/ants/devtunnel-host.log` or `journalctl --user -u ants-devtunnel-host`). systemd starts `ants-devtunnel-host` after `ants-nats` (and pulls it in); under launchd, connections arriving before `ants.nats` listens fail and the leaves retry them. Combine with the hub's own units, e.g. `scripts/install-units.sh --nats-conf ~/.config/ants/hub.conf --no-daemon --channel-manager CREDS --devtunnel-host ants-hub`.

`devtunnel host` requires the CLI login of the tunnel owner (or an account with host access):

- **Sign in** as the service user before installing: `devtunnel user login -g -d` (GitHub, device code; `-e` for Microsoft Entra). Check the login with `devtunnel user show`.
- **Renew the login** before it expires (keychain credentials last several days): re-run `devtunnel user login -g -d` as the same user. An expired login makes `devtunnel host` exit or fail to start; after a new login the next 30 s restart recovers, without reinstalling. Restart immediately with `launchctl kickstart -k gui/$(id -u)/ants.devtunnel-host` or `systemctl --user restart ants-devtunnel-host`.
- **Checks**: `ants doctor` runs `devtunnel user show` for an installed `ants.devtunnel-host` / `ants-devtunnel-host` and fails without a login, warning within a day of an expiry the CLI reports.
- **Headless hubs**: sign in with an Entra service principal (`devtunnel user login --sp-tenant-id ID --sp-client-id ID --sp-certificate-file FILE`) or managed identity (`--mi-client-id ID`) that owns or may host the tunnel, avoiding interactive renewal.
- **While the host is down**: worker `devtunnel connect` and leaf uplinks fail and retry; leaves queue outbound traffic in `ANTS_OUT` (see "Store and forward").

### `devtunnel connect` as a service

`scripts/install-units.sh --devtunnel ants-hub.<region>` (`--devtunnel-bin PATH`) installs `contrib/launchd/ants.devtunnel.plist` or `contrib/systemd/ants-devtunnel.service`, restarting `devtunnel connect` at most every 30 s (`~/Library/Logs/ants/devtunnel.log` or `journalctl --user -u ants-devtunnel`). systemd starts `ants-nats` after `ants-devtunnel`; launchd relies on leaf remote retries.

- **CLI login (default)**: run `devtunnel user login -g -d` as the service user with the tunnel owner or an authorized org/tenant account (`devtunnel access create ants-hub --org ORG` or `--tenant`). Keychain credentials last several days; re-running `devtunnel user login -g -d` after expiry recovers on the next 30 s retry without restart. Headless workers can use Entra service principals (`--sp-tenant-id`, `--sp-client-id`, `--sp-certificate-file`) or managed identities (`--mi-client-id`).
- **Connect token (`--devtunnel-token FILE`)**: issue a 24 h token (`devtunnel token ants-hub --scopes connect`), write `FILE` (`0600`), and install with `--devtunnel-token FILE` (`--access-token -` on stdin). Replace `FILE` before expiry and restart `ants.devtunnel` / `ants-devtunnel`.
- **Checks**: `ants doctor` checks the installed unit: running, and either the CLI login (as for `devtunnel host`) or the token file, present with mode `0600` and failing once its token has expired, warning 6 h before (the JWT's `exp`; a day after the file was written for a token that is no JWT).

Stopping `devtunnel connect` leaves the hub-side socket from `devtunnel host` to `nats-server` open until hub `ping_interval: "30s"` reaps it.

## Keepalive and limits

| Mechanism | Value | Behavior |
|---|---|---|
| Client and leaf `PING` | `20s` (2 missed drops) | Detects silent links (sleep, dead tunnel) in ~60 s and keeps 60 s idle-timeout proxies open. |
| Hub `ping_interval` | `30s` (default `2m`) | Reaps dead client, leaf, and `devtunnel host` sockets promptly. |
| Reconnect backoff | Unlimited; client `4s`, leaf `1–2s` | Reconnects across proxy restarts, tunnel drops, and `SIGHUP` switches; core subscribers miss offline traffic, durable consumers resume. |
| Daemon startup retry | `1s` doubling to `30s` | `ants daemon` and `ants channel serve` retry unreachable NATS TCP/DNS and unanswered JetStream requests (the info of the user's own inbox consumer) until the leaf uplink joins; bad URLs, TLS errors, bad `.creds`, and permission violations fail immediately (as do other CLI commands). |
| Pull idle heartbeat | `2s` (2 missed, told twice in a row, make a new pull) | A daemon's pull request silenced by an uplink reconnect is replaced within about 8 s, or at once after the daemon's own reload of the uplink; a runtime stalled past two heartbeats keeps its request. |
| Progress ack and `ack_wait` | `20s` progress / `60s` `ack_wait` | Daemons renew in-hand messages every 20 s; silent links or crashes hold at most one message per pull slot for up to 60 s before redelivery (in-hand duplicates are ignored). |
| Colony heartbeat / TTL | `10s` refresh / `30s` TTL (`20s` stale) | Disconnected daemons expire within 30 s and reappear within 10 s of reconnect. |
| Retention and deduplication | `30d` streams/KV (`ants_trail_runs` `37d`, `ants_webhooks` `7d`); `24h` dup window on `ANTS` and `OBJ_ants_files` (`ants_owners` 30 d, others `2m`) | `ANTS`, `ANTS_OUT`, `ANTS_IN`, `ants_sessions`, `ants_attempts`, `ants_links`, `ants_owners`, `ants_reactions` and `ants_files` retain 30 d (`ants_trail_runs` 37 d, `ants_webhooks` 7 d). Outbox messages land after what reached the hub meanwhile: usually within a second of reconnect, and within seconds after a hub restart through the durable consumer `ANTS_IN`. Readers keep stream order rather than sorting by `sent_at`, as machine clocks differ. A timed-out publish that reached the hub after all stores once if its outbox copy lands within 24 h. |
| `max_control_line` | `65536` (64 KiB) | Set in `server.conf` on hub and leaves so user JWT permissions fit in a client's `CONNECT`: a JWT grows with its user's name and the JetStream domain, up to ~29 KB for an ant whose name and domain take 64 characters each. A leaf's `CONNECT` may take 16 times as much; `ants auth leaf` and enrollment approval refuse uplink JWTs over 252 KiB. |
