# CoAgent

Embeddable real-time coordination for humans + AI agents. Rust engine, WebSockets, bring your own data/context/auth.

```
src/
  protocol.rs   wire messages, scopes, patches, leases, overlays, agent streams
  engine.rs     the coordination brain (leases, human priority, shadow overlays, guardrails)
  room.rs       per-room live state
  crdt.rs       built-in CRDT state (swap for your own DB via adapters.rs)
  adapters.rs   StateAdapter / ContextAdapter / AuthAdapter / RoomRegistryAdapter traits
  store.rs      KvStore (Memory / File / Redis / Postgres) + room registry + built-in context memory
  server.rs     axum WebSocket router (mount into your app; optional Redis broadcast bus)
  bin/server.rs demo server on :8787
react/          @coagent/react — client + hooks + components
demo/           design-canvas app + agents.mjs (3 live agents)
```

Run it (3 terminals):
```
cargo run --bin coagent-server
pnpm install && pnpm --filter @coagent/react build && pnpm demo
pnpm agents     # then click a block in the browser BEFORE agents propose
```

## Persistence (survives restarts)

Everything durable goes through one tiny trait, `KvStore` (`get`/`set`): the document, leases,
pending overlays, patch log, and agent context memory. What lands there falls into three tiers,
with very different guarantees — read this before relying on any of it in production.

### 1. Registry: `room_id` ↔ your objects

The engine automatically registers durable rooms (via `KvRoomRegistry`) under `meta:` keys in
the same `KvStore`: `meta:{room_id}` → metadata (incl. opaque `external_ref` and `tenant_id`),
`meta-byref:{external_ref}` → `room_id`, plus a `meta-index`. CoAgent never interprets
`external_ref`; it is your pointer (e.g. `"project:123"`) back to your own objects.

Prefer your own database? Implement `RoomRegistryAdapter` there instead. Or skip a lookup
entirely: **derive `room_id` deterministically** from your external id/tenant in the host app
(e.g. `tenant/project/123`), so the mapping exists by construction. Note the trade-offs:
deterministic ids leak structure, can collide if your derivation is not injective, and are
painful to change later — a registry keeps `room_id` opaque and re-mappable.

Eviction warning: CoAgent applies no TTL/eviction of its own, and persistence failures are
logged (`warn!`) — but if the underlying store evicts keys (e.g. Redis `maxmemory` policy,
a wiped `.coagent-data` dir), registry entries and room state can simply disappear. Treat
evictions as data loss: back the store up, and don't configure it to evict `coagent:` keys.

### 2. Document state (through `KvStore`)

```
cargo run --bin coagent-server                                   # files in ./.coagent-data (dev)
REDIS_URL=redis://127.0.0.1:6379 cargo run --bin coagent-server  # Redis
cargo run --features postgres --bin coagent-server               # Postgres via POSTGRES_URL / DATABASE_URL
```

Storage priority in the standalone server: Postgres (`POSTGRES_URL`, falling back to
`DATABASE_URL`) > Redis (`REDIS_URL`) > files (`COAGENT_DATA_DIR`, default `./.coagent-data`).
Only the storage *kind* is logged — never a URL, which may contain credentials.

- **File** — zero setup, single-server dev. One file per key, atomic renames.
- **Redis** — convenient and already needed for the broadcast bus, but do **not** make it your
  sole system of record unless you run it durably: no replication/persistence guarantees come
  from CoAgent, and an evicting Redis config will silently eat rooms (see above).
- **Postgres** (production recommendation) — build with `--features postgres`, set
  `POSTGRES_URL` (or `DATABASE_URL`). On connect it creates a **relational** schema if absent
  (real tables/rows, queryable and joinable from your own app):
  - `coagent_rooms(room_id PK, tenant_id, external_ref, created_at_ms, updated_at_ms, schema_version)`
    — the room↔host link. `external_ref` is your opaque pointer (e.g. `project:123`); a unique
    index on `(tenant_id, external_ref)` lets your tables join straight to rooms, e.g.
    `JOIN coagent_rooms r ON r.external_ref = 'project:' || p.id::text`.
  - `coagent_doc_state`, `coagent_registers` (one row per document path, value as JSONB),
    `coagent_scope_versions`, `coagent_undo_journal` — the CRDT document, normalized.
  - `coagent_leases`, `coagent_overlays`, `coagent_streams`, `coagent_budgets` — coordination state.
  - `coagent_patches` — append-style patch ledger per room (actor, scope, intent, ops, versions).
  - `coagent_context_events` — agent context memory, one row per event.

  Unknown key families are rejected with an error — there is no generic blob table.
  Setting a Postgres URL without the feature panics with a clear message instead of
  silently falling back to files.

Embed it: `CoordinationEngine::with_store(Arc::new(RedisKv::connect(url).await?))`.
Need DynamoDB/S3/your own DB? Implement `KvStore` (all methods). Need Supermemory/Mem0? Implement `ContextAdapter`.

Agents read memory with `await client.requestContext("nodes/hero", "intent")`.

### 3. Ephemeral state (per-instance — not shared, not durable by itself)

Presence, leases, and live agent streams live in each server instance's memory. With
`REDIS_URL` set, the standalone server also connects a Redis pub/sub bus
(`coagent:bus:{room_id}`): a room broadcast on one instance is published to Redis and
delivered to clients connected to *other* instances — so **broadcasts** cross instances.
But leases are still decided per-instance, so two instances can each grant conflicting
leases on the same scope, and stream/presence state still diverges.

Honest status: multiple instances sharing one room are **not yet fully supported**. Until
leases move into shared storage, run a single instance per room (sticky routing by
`room_id`, or just one instance) — the bus keeps spectators in sync, it does not make
coordination multi-instance-safe.

## Auth & guardrails (standalone server)

- `COAGENT_TOKEN` — when set, clients must pass that shared secret as `token` in `join_room`
  (`TokenAuthAdapter`). When unset, the server falls back to allow-all auth and logs a
  development-only warning on startup. Embedders should implement `AuthAdapter` against
  their real auth instead.
- `COAGENT_MAX_AGENT_ACTIONS` — when set to a positive number, caps how many patch actions
  an agent may take before being paused for human review (per-agent `max_actions` in
  `join_room` still applies per participant). `0`/unset = engine default.

## Not yet

- Shared leases/presence across instances (see tier 3 above) — multi-instance coordination.
- Anything beyond the shared-secret token check in the standalone binary; real deployments
  should plug in their own `AuthAdapter`.
