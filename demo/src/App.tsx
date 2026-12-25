import React, { useRef, useState } from "react";
import {
  ActivityAndLeasesPanel,
  AgentStreamPanel,
  CoAgentClient,
  CoAgentProvider,
  LiveCursors,
  PresenceBar,
  ShadowOverlayTray,
  usePresence,
  useRoomState,
  useShadowOverlays,
} from "@coagent/react";

interface CanvasNode {
  id: string;
  label: string;
  x: number;
  y: number;
  w: number;
  h: number;
  bg: string;
  color: string;
  text: string;
}

const WS_URL = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`;
const ROOM_ID = "design-canvas";

/** Spawns a real WebSocket AI agent client that streams tokens, moves its cursor, claims a scope, and proposes a patch. */
function runSimulatedAgent(opts: {
  actorId: string;
  name: string;
  color: string;
  nodeId: string;
  intent: string;
  newText: string;
  newBg: string;
  targetX: number;
  targetY: number;
}) {
  const agent = new CoAgentClient({
    url: WS_URL,
    roomId: ROOM_ID,
    actorId: opts.actorId,
    name: opts.name,
    kind: "agent",
    color: opts.color,
  });
  agent.connect();

  const streamId = `stream_${opts.actorId}_${Date.now()}`;
  const scope = `nodes/${opts.nodeId}`;
  const chunks = [
    `Inspecting ${scope}... `,
    `Checking contrast & spacing tokens... `,
    `Drafting update: "${opts.newText}" `,
    `Proposing CRDT patch to coordination gatekeeper.`,
  ];

  let step = 0;
  let cancelled = false;

  // Watch for human mid-stream cancellation
  const unsub = agent.subscribe(() => {
    const s = agent.getSnapshot().streams.find((st) => st.stream_id === streamId);
    if (s && s.status === "cancelled") {
      cancelled = true;
    }
  });

  setTimeout(() => {
    if (cancelled) return;
    agent.updateFocus({
      scope,
      cursor: { x: opts.targetX, y: opts.targetY, label: opts.intent },
      status: "Claiming lease",
    });
    agent.claimLease(scope, opts.intent, 20_000);
    agent.startStream({ streamId, scope, intent: opts.intent, kind: "tokens" });

    const interval = setInterval(() => {
      if (cancelled) {
        clearInterval(interval);
        unsub();
        setTimeout(() => agent.disconnect(), 400);
        return;
      }
      if (step < chunks.length) {
        agent.pushStreamChunk({ streamId, seq: step + 1, textDelta: chunks[step] });
        agent.updateFocus({
          cursor: {
            x: opts.targetX + step * 18,
            y: opts.targetY + (step % 2 === 0 ? 10 : -8),
            label: "Streaming...",
          },
        });
        step++;
      } else {
        clearInterval(interval);
        agent.proposePatch({
          scope,
          intent: opts.intent,
          baseVersion: 0,
          mode: "direct",
          ops: [
            { op: "set", path: `${scope}/text`, value: opts.newText },
            { op: "set", path: `${scope}/bg`, value: opts.newBg },
          ],
        });
        agent.endStream({ streamId, status: "completed", summary: opts.intent });
        unsub();
        setTimeout(() => agent.disconnect(), 2500);
      }
    }, 650);
  }, 350);
}

function CanvasWorkspace() {
  const { state, proposePatch } = useRoomState<{ nodes?: Record<string, CanvasNode> }>();
  const { updateFocus } = usePresence();
  const { pendingOverlays } = useShadowOverlays();
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [draftText, setDraftText] = useState("");
  const boardRef = useRef<HTMLDivElement>(null);

  const nodes = Object.values(state.nodes ?? {});

  const handleSelectNode = (node: CanvasNode) => {
    setSelectedId(node.id);
    setDraftText(node.text);
    // Human focus automatically activates Human Priority on this scope!
    updateFocus({ scope: `nodes/${node.id}`, status: `Editing ${node.label}` });
  };

  const handleSaveHumanEdit = () => {
    if (!selectedId) return;
    proposePatch({
      scope: `nodes/${selectedId}`,
      intent: `Human updated ${selectedId} copy`,
      ops: [{ op: "set", path: `nodes/${selectedId}/text`, value: draftText }],
    });
  };

  const handlePointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const rect = boardRef.current?.getBoundingClientRect();
    if (!rect) return;
    updateFocus({
      cursor: {
        x: Math.round(e.clientX - rect.left),
        y: Math.round(e.clientY - rect.top),
      },
    });
  };

  const launchSwarm = () => {
    runSimulatedAgent({
      actorId: "agent-layout",
      name: "LayoutBot",
      color: "#a855f7",
      nodeId: "navbar",
      intent: "Simplify navbar links",
      newText: "CoAgent  ·  Product  ·  Docs  ·  Launch",
      newBg: "#0f172a",
      targetX: 160,
      targetY: 52,
    });
    runSimulatedAgent({
      actorId: "agent-copy",
      name: "CopyBot",
      color: "#ec4899",
      nodeId: "hero",
      intent: "Sharpen hero headline",
      newText: "Real-Time Multiplayer for Humans + AI Swarms",
      newBg: "#1e1b4b",
      targetX: 210,
      targetY: 195,
    });
    runSimulatedAgent({
      actorId: "agent-pricing",
      name: "PricingBot",
      color: "#14b8a6",
      nodeId: "pricing",
      intent: "Update Pro tier pricing",
      newText: "Free $0  |  Pro $29/mo  |  Scale $99/mo",
      newBg: "#064e3b",
      targetX: 300,
      targetY: 380,
    });
  };

  return (
    <div style={{ maxWidth: 1240, margin: "0 auto", padding: 20, display: "flex", flexDirection: "column", gap: 16 }}>
      <header style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 12, flexWrap: "wrap" }}>
        <div>
          <h1 style={{ margin: 0, fontSize: 20 }}>CoAgent — Collaborative Design Canvas</h1>
          <p style={{ margin: "4px 0 0", fontSize: 13, opacity: 0.7 }}>
            Click any block to lock it with <strong>Human Priority</strong>, then launch the AI swarm. Agents targeting your active block automatically route to a <strong>Shadow Overlay</strong> instead of clobbering you.
          </p>
        </div>
        <button
          type="button"
          onClick={launchSwarm}
          style={{
            padding: "10px 16px",
            borderRadius: 10,
            border: "none",
            background: "linear-gradient(135deg, #6366f1, #a855f7)",
            color: "#fff",
            fontWeight: 700,
            fontSize: 13,
            cursor: "pointer",
          }}
        >
          Launch 3 Streaming Agents
        </button>
      </header>

      <PresenceBar />

      <div style={{ display: "grid", gridTemplateColumns: "1fr 360px", gap: 16, alignItems: "start" }}>
        <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
          <div
            ref={boardRef}
            onPointerMove={handlePointerMove}
            style={{
              position: "relative",
              height: 510,
              borderRadius: 16,
              background: "radial-gradient(circle at 1px 1px, rgba(148,163,184,0.16) 1px, transparent 0)",
              backgroundSize: "24px 24px",
              backgroundColor: "#0b1120",
              border: "1px solid rgba(148,163,184,0.2)",
              overflow: "hidden",
            }}
          >
            <LiveCursors excludeActorId="human-designer" />

            {nodes.map((node) => {
              const isSelected = selectedId === node.id;
              const hasShadow = pendingOverlays.some((o) => o.patch.scope === `nodes/${node.id}`);
              return (
                <div
                  key={node.id}
                  onClick={() => handleSelectNode(node)}
                  style={{
                    position: "absolute",
                    left: node.x,
                    top: node.y,
                    width: node.w,
                    height: node.h,
                    background: node.bg,
                    color: node.color,
                    borderRadius: 12,
                    padding: 16,
                    boxSizing: "border-box",
                    cursor: "pointer",
                    border: isSelected
                      ? "2px solid #3b82f6"
                      : hasShadow
                      ? "2px dashed #818cf8"
                      : "1px solid rgba(255,255,255,0.12)",
                    boxShadow: isSelected ? "0 0 0 4px rgba(59,130,246,0.22)" : "none",
                    display: "flex",
                    flexDirection: "column",
                    justifyContent: "space-between",
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, opacity: 0.75 }}>
                    <span>{node.label}</span>
                    <span>
                      {isSelected ? "Human Priority" : hasShadow ? "Shadow Proposal" : `nodes/${node.id}`}
                    </span>
                  </div>
                  <div style={{ fontSize: 16, fontWeight: 600 }}>{node.text}</div>
                </div>
              );
            })}
          </div>

          {selectedId && (
            <div
              style={{
                display: "flex",
                gap: 8,
                alignItems: "center",
                padding: 12,
                borderRadius: 12,
                background: "rgba(15, 23, 42, 0.9)",
                border: "1px solid rgba(59,130,246,0.4)",
              }}
            >
              <span style={{ fontSize: 12, fontWeight: 600 }}>Editing <code>nodes/{selectedId}</code>:</span>
              <input
                value={draftText}
                onChange={(e) => setDraftText(e.target.value)}
                style={{
                  flex: 1,
                  padding: "8px 10px",
                  borderRadius: 8,
                  border: "1px solid rgba(148,163,184,0.3)",
                  background: "#020617",
                  color: "#f8fafc",
                  fontSize: 13,
                }}
              />
              <button
                type="button"
                onClick={handleSaveHumanEdit}
                style={{
                  padding: "8px 14px",
                  borderRadius: 8,
                  border: "none",
                  background: "#3b82f6",
                  color: "#fff",
                  fontWeight: 600,
                  cursor: "pointer",
                }}
              >
                Commit Edit
              </button>
            </div>
          )}
        </div>

        <aside
          style={{
            display: "flex",
            flexDirection: "column",
            gap: 16,
            padding: 14,
            borderRadius: 16,
            background: "rgba(15, 23, 42, 0.85)",
            border: "1px solid rgba(148, 163, 184, 0.2)",
          }}
        >
          <ShadowOverlayTray />
          <AgentStreamPanel />
          <ActivityAndLeasesPanel />
        </aside>
      </div>
    </div>
  );
}

export function App() {
  return (
    <CoAgentProvider
      url={WS_URL}
      roomId={ROOM_ID}
      actorId="human-designer"
      name="You (Designer)"
      kind="human"
      color="#3b82f6"
    >
      <CanvasWorkspace />
    </CoAgentProvider>
  );
}
