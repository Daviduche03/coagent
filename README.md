# CoAgent

Embeddable real-time multiplayer coordination for humans + AI agents.
Pure Rust coordination engine embedded directly in Node.js via `napi-rs` (or run standalone over Axum WebSockets), with bring-your-own data, context/memory, and auth.

```
crates/
  coagent/src/
    protocol.rs   wire messages, scopes, patches, leases, overlays, agent streams
    engine.rs     coordination brain (shared CAS leases, human priority, shadow overlays, guardrails)
    room.rs       per-room live state
    crdt.rs       built-in CRDT state (swap for your own DB via adapters.rs)
    adapters.rs   StateAdapter / ContextAdapter / AuthAdapter / RoomRegistryAdapter traits
    store.rs      KvStore (Memory / File / Redis) + room registry + built-in context memory
    postgres.rs   relational Postgres KvStore backend (--features postgres)
    server.rs     Axum WebSocket router (mount into a Rust app; optional Redis broadcast bus)
    bin/server.rs standalone Rust dev server on :8787
  coagent-node/   @coagent/native — napi-rs in-process Node binding + JS adapter bridge
packages/
  server/         @coagent/server — attachCoagent(httpServer), local transport, JS adapters
  react/          @coagent/react — CoAgentClient, hooks, components, AI SDK transports
examples/
  excel/          multiplayer spreadsheet demo with coordinated AI agents (Revenue, Hiring, Costs)
```

## Quickstart

```bash
pnpm install
pnpm run build:native   # compiles crates/coagent-node (.node addon)
pnpm run build          # builds @coagent/react, @coagent/server, and examples/excel
pnpm run test           # runs @coagent/server tests
cargo test --workspace  # runs Rust engine, CRDT, persistence & multi-instance lease tests
```

Run the Excel multiplayer demo:
```bash
pnpm run start:excel:server   # terminal 1: Express + embedded Rust engine
pnpm run dev:excel            # terminal 2: Vite frontend
```

Or run the standalone Rust WebSocket server:
```bash
cargo run --bin coagent-server                                   # files in ./.coagent-data (dev)
REDIS_URL=redis://127.0.0.1:6379 cargo run --bin coagent-server  # Redis + pub/sub bus
cargo run --features postgres --bin coagent-server               # Postgres via POSTGRES_URL / DATABASE_URL
```

## Embedding in Node / TypeScript (`@coagent/server`)

Attach CoAgent to any existing Node `http.Server` / Express app — no sidecar process required. Plug in your own memory backend (Supermemory, Mem0, Zep, RAG) and auth (JWT, RBAC) directly in TypeScript:

```ts
import http from "node:http";
import express from "express";
import { attachCoagent } from "@coagent/server";

const app = express();
const server = http.createServer(app);

const coagent = await attachCoagent(server, {
  path: "/ws",
  postgresUrl: process.env.POSTGRES_URL,
  redisUrl: process.env.REDIS_URL,
  contextAdapter: {
    async onEvent(event) {
      // Forward coordination events to Supermemory / Mem0 / your DB
    },
    async getContext({ roomId, actorId, scope, intent }) {
      // Return relevant memory when an agent calls client.requestContext(scope, intent)
      return null;
    },
  },
  authAdapter: {
    async verify({ roomId, actorId, kind, token }) {
      // Verify JWT / RBAC on every join_room; return false or throw to reject
      return true;
    },
  },
});

// Server-side agents can connect in-process with zero localhost WebSocket overhead:
const transport = coagent.createTransport();
```

## Persistence & Multi-Instance Coordination

Everything durable goes through `KvStore` (`get`, `set`, `delete`, `list_keys`, `compare_and_set`). Storage priority: Postgres (`POSTGRES_URL` / `DATABASE_URL`) > Redis (`REDIS_URL`) > files (`COAGENT_DATA_DIR`, default `./.coagent-data`). Only the storage *kind* is logged — never a URL.

1. **Room registry (`meta:`):** `KvRoomRegistry` links opaque `room_id`s to your app's `external_ref` (e.g. `"project:123"`) and `tenant_id`. In Postgres, `coagent_rooms` has a unique index on `(tenant_id, external_ref)` so your own queries can `JOIN` directly to CoAgent rooms.
2. **Document state (`doc:`):** Normalized relational tables in Postgres (`coagent_doc_state`, `coagent_registers`, `coagent_scope_versions`, `coagent_undo_journal`), or JSON keys in Redis/FileKv.
3. **Shared multi-instance leases (`leases:`):** Leases are claimed and released atomically via `KvStore::compare_and_set` (Redis Lua `SET`/`GET` CAS, Postgres `pg_advisory_xact_lock` on `coagent_leases`, or mutex-guarded CAS in `FileKv`/`MemoryKv`). Two server instances sharing Redis or Postgres cannot grant conflicting leases on overlapping scopes, and patch conflict checks always read fresh shared leases.
4. **Broadcasts & ephemeral presence:** With `REDIS_URL` set, instances publish room broadcasts over Redis pub/sub (`coagent:bus:{room_id}`) so clients on other instances stay in sync. Live presence/cursors and in-flight stream chunks remain per-connection ephemeral state.

> **Eviction warning:** CoAgent applies no TTL/eviction to durable keys. Do not configure Redis with an evicting `maxmemory` policy if you use Redis as your primary store — use Postgres (`--features postgres`) as system of record and Redis for the pub/sub bus.

## Streaming Transports (`@coagent/react`)

- **WebSockets (default):** All room sync, presence, leases, shadow overlays, and live `AgentStream` token chunks flow over a single WebSocket connection (`CoAgentClient`).
- **Vercel AI SDK (`@coagent/react/ai-sdk`):**
  - `createCoagentWsChatTransport` — drives `useChat` directly from WebSocket `AgentStream` frames (no extra SSE connection).
  - `useCoagentChat` / `createCoagentChatTransport` — adapts a standard HTTP `POST /api/chat` SSE endpoint when integrating with existing AI SDK route handlers.

## Auth & Guardrails (standalone server)

- `COAGENT_TOKEN` — when set, requires matching `token` in `join_room` (`TokenAuthAdapter`). When unset, falls back to allow-all auth with a dev warning.
- `COAGENT_MAX_AGENT_ACTIONS` — caps how many patch actions an agent may take before being paused for human review.
