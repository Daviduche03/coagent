# CoAgent

Embeddable real-time coordination for humans + AI agents. Rust engine, WebSockets, bring your own data/context/auth.

```
src/
  protocol.rs   wire messages, scopes, patches, leases, overlays, agent streams
  engine.rs     the coordination brain (leases, human priority, shadow overlays, guardrails)
  room.rs       per-room live state
  crdt.rs       built-in CRDT state (swap for your own DB via adapters.rs)
  adapters.rs   StateAdapter / ContextAdapter / AuthAdapter traits
  server.rs     axum WebSocket router (mount into your app)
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
