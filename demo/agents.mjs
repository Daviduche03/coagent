// Run: node agents.mjs  — 3 agents connect to the engine over WebSocket, like real server-side agents.
import { CoAgentClient } from "../react/dist/client.js";
const URL = process.env.COAGENT_URL ?? "ws://localhost:8787/ws";
const defs = [
  ["agent-layout","LayoutBot","#a855f7","navbar","Simplify navbar links","CoAgent · Product · Docs · Launch","#0f172a",160,52],
  ["agent-copy","CopyBot","#ec4899","hero","Sharpen hero headline","Real-Time Multiplayer for Humans + AI Swarms","#1e1b4b",210,195],
  ["agent-pricing","PricingBot","#14b8a6","pricing","Update Pro tier pricing","Free $0 | Pro $29/mo | Scale $99/mo","#064e3b",300,380],
];
for (const [actorId,name,color,node,intent,text,bg,x,y] of defs) run({actorId,name,color,node,intent,text,bg,x,y});
function run(o) {
  const a = new CoAgentClient({ url: URL, roomId: "design-canvas", actorId: o.actorId, name: o.name, kind: "agent", color: o.color });
  a.connect();
  const scope = "nodes/" + o.node, streamId = "s_" + o.actorId + "_" + Date.now();
  const chunks = ["Inspecting " + scope + "... ", "Checking contrast & spacing... ", "Drafting: " + o.text + " ", "Proposing patch."];
  let cancelled = false, i = 0;
  a.subscribe(() => { const s = a.getSnapshot().streams.find(s => s.stream_id === streamId); if (s?.status === "cancelled") cancelled = true; });
  setTimeout(async () => {
    const ctx = await a.requestContext(scope, o.intent);
    chunks.unshift(ctx ? "Recalled memory: " + ctx.split("\n")[0] + " " : "No prior context. ");
    a.updateFocus({ scope, cursor: { x: o.x, y: o.y, label: o.intent }, status: "Working" });
    a.claimLease(scope, o.intent, 60000);
    a.startStream({ streamId, scope, intent: o.intent, kind: "tokens" });
    const t = setInterval(() => {
      if (cancelled) { clearInterval(t); console.log(o.name, "cancelled by human"); return setTimeout(() => a.disconnect(), 500); }
      if (i < chunks.length) { a.pushStreamChunk({ streamId, seq: i + 1, textDelta: chunks[i++] }); return; }
      clearInterval(t);
      a.proposePatch({ scope, intent: o.intent, baseVersion: 0, mode: "direct",
        ops: [{ op: "set", path: scope + "/text", value: o.text }, { op: "set", path: scope + "/bg", value: o.bg }] });
      a.endStream({ streamId, status: "completed", summary: o.intent });
      console.log(o.name, "proposed patch");
      setTimeout(() => a.disconnect(), 60000);
    }, 2500);
  }, 1000);
}
