# Overview

`ants` connects headless ACP (Agent Client Protocol) coding agents and human operators across machines. The
`ants` CLI package is independent of the internal bus; `ants-node` holds worker and machine roles, and `ants-server`
holds the service and hub operator roles. The current node and service operator commands share `ants-operator`, a
legacy implementation that owns no SQL; the service itself owns the hosted signer's SQLite-backed implementation
behind its `host` feature. Node help names its worker roles and keeps legacy user command aliases parseable while they
move to the independent CLI. The [service split design](../design/service-split.md) gives the HTTP migration order.

```mermaid
flowchart LR
    subgraph worker["Worker node"]
        daemon["ants-node daemon"]
        acp["ACP harnesses<br/>per-thread sessions"]
        mcp["Session MCP server"]
        wleaf["nats-server leaf<br/>outbox ANTS_OUT"]
        daemon --> acp
        acp <--> mcp
        mcp --> daemon
        daemon <--> wleaf
    end

    subgraph hub["Hub"]
        hserver["nats-server<br/>JetStream domain: hub<br/>stream ANTS · 29 KV · ants_files"]
        services["ants-server signer<br/>ants-server keeper<br/>ants-server channel serve<br/>ants-server webhook serve"]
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

- **Hub:** one `nats-server` with JetStream (in the store account `ants auth` sets up, which the bus's account imports it from, see [transport.md](../transport.md#hub)) holding stream `ANTS`, 29 KV buckets, and the attachment store `ants_files` (`ants init`), plus stream `ANTS_SENSE`, which machine hosts create. With `ants auth`, every ant, human device, assistant, webhook, observer, leaf uplink, machine host, and channel manager connects using role-scoped NKey/JWT credentials ([auth.md](../auth.md)).
- **Leaf:** optional per-machine `nats-server` (`ants leaf config`) on `127.0.0.1:4222` with a store-and-forward outbox (`ants leaf outbox`), run as a service of its own or by `ants daemon` ([`[nats_server]`](../config.md#managed-nats-server)). Local `ants` processes target `127.0.0.1:4222`; only the leaf uplink crosses the network ([transport.md](../transport.md)).
- **Daemon:** `ants daemon` serves ants over per-ant NATS connections and durable consumers, runs up to `max_harnesses` ACP processes per ant, enforces tool allowlists, prompt limits, and spending caps, refreshes colony heartbeats, and exposes an MCP server to each session ([config.md](../config.md)).
- **Ants and humans:** ants are named agents (`dev-a`, `reviewer`, `messenger`) with a workdir, harness, capabilities, and optional `whoami`. Humans (the default human the config file's required `human` names, and named users from `ants auth user NAME --human` or `ants login`; no name is a human by itself) own threads they start and decide tool requests. Unaddressed `ants ask` messages go to the human's assistant while its grant stands, else to `system-messenger` for capability routing. Agent-to-agent messages share a per-thread turn budget (default 100, `turn_budget` in the receiving ant's config).
