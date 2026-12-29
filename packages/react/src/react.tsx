import React, { createContext, useContext, useEffect, useMemo, useSyncExternalStore } from "react";
import { CoAgentClient, type CoAgentClientOptions, type CoAgentRoomState } from "./client.js";

const CoAgentContext = createContext<CoAgentClient | null>(null);

export interface CoAgentProviderProps extends CoAgentClientOptions {
  children: React.ReactNode;
}

export function CoAgentProvider({
  url,
  roomId,
  actorId,
  name,
  kind = "human",
  color,
  token,
  maxActions,
  externalRef,
  tenantId,
  children,
}: CoAgentProviderProps) {
  const client = useMemo(
    () =>
      new CoAgentClient({
        url,
        roomId,
        actorId,
        name,
        kind,
        color,
        token,
        maxActions,
        externalRef,
        tenantId,
      }),
    [url, roomId, actorId, name, kind, color, token, maxActions, externalRef, tenantId]
  );

  useEffect(() => {
    client.connect();
    return () => client.disconnect();
  }, [client]);

  return <CoAgentContext.Provider value={client}>{children}</CoAgentContext.Provider>;
}

export function useCoAgentClient(): CoAgentClient {
  const client = useContext(CoAgentContext);
  if (!client) {
    throw new Error("useCoAgentClient must be used inside a <CoAgentProvider>");
  }
  return client;
}

export function useCoAgent(): CoAgentRoomState & { client: CoAgentClient } {
  const client = useCoAgentClient();
  const state = useSyncExternalStore(client.subscribe, client.getSnapshot, client.getSnapshot);
  return { ...state, client };
}

export function usePresence() {
  const { participants, client } = useCoAgent();
  return {
    participants,
    humans: participants.filter((p) => p.kind === "human"),
    agents: participants.filter((p) => p.kind === "agent"),
    updateFocus: client.updateFocus.bind(client),
    resumeAgent: client.resumeAgent.bind(client),
  };
}

export function useLeases() {
  const { leases, client } = useCoAgent();
  return {
    leases,
    claimLease: client.claimLease.bind(client),
    releaseLease: client.releaseLease.bind(client),
  };
}

export function useShadowOverlays() {
  const { overlays, client } = useCoAgent();
  return {
    overlays,
    pendingOverlays: overlays.filter(
      (o) => o.status === "pending" || o.status === "needs_rebase"
    ),
    acceptOverlay: (overlayId: string) => client.reviewOverlay(overlayId, true),
    rejectOverlay: (overlayId: string) => client.reviewOverlay(overlayId, false),
  };
}

export function useAgentStreams() {
  const { streams, client } = useCoAgent();
  return {
    streams,
    activeStreams: streams.filter((s) => s.status === "streaming"),
    cancelStream: client.cancelStream.bind(client),
  };
}

export function useRoomState<T = Record<string, unknown>>() {
  const { state, version, recentPatches, client } = useCoAgent();
  return {
    state: state as T,
    version,
    recentPatches,
    proposePatch: client.proposePatch.bind(client),
    revertPatch: client.revertPatch.bind(client),
  };
}


const badgeBase: React.CSSProperties = {
  display: "inline-flex",
  alignItems: "center",
  gap: 6,
  padding: "4px 10px",
  borderRadius: 999,
  fontSize: 12,
  fontWeight: 500,
  border: "1px solid rgba(148, 163, 184, 0.25)",
  background: "rgba(15, 23, 42, 0.7)",
  color: "#e2e8f0",
};

/** Displays live human & agent presence pills, active scopes, and Resume buttons for paused agents. */
export function PresenceBar() {
  const { status } = useCoAgent();
  const { participants, resumeAgent } = usePresence();

  return (
    <div
      style={{
        display: "flex",
        flexWrap: "wrap",
        alignItems: "center",
        gap: 8,
        padding: "8px 12px",
        borderRadius: 12,
        background: "rgba(15, 23, 42, 0.85)",
        border: "1px solid rgba(148, 163, 184, 0.2)",
      }}
    >
      <span
        style={{
          ...badgeBase,
          borderColor: status === "connected" ? "#22c55e" : "#f59e0b",
          color: status === "connected" ? "#86efac" : "#fde68a",
        }}
      >
        <span
          style={{
            width: 7,
            height: 7,
            borderRadius: "50%",
            background: status === "connected" ? "#22c55e" : "#f59e0b",
          }}
        />
        {status}
      </span>

      {participants.map((p) => (
        <span key={p.actor_id} style={badgeBase}>
          <span
            style={{
              width: 8,
              height: 8,
              borderRadius: p.kind === "human" ? "50%" : 2,
              background: p.color ?? (p.kind === "human" ? "#3b82f6" : "#a855f7"),
            }}
          />
          <strong>{p.name}</strong>
          <span style={{ opacity: 0.65, fontSize: 11 }}>
            {p.kind === "human" ? "Human" : "Agent"}
          </span>
          {p.focus && (
            <code
              style={{
                fontSize: 10,
                padding: "1px 5px",
                borderRadius: 4,
                background: "rgba(148,163,184,0.16)",
              }}
            >
              {p.focus}
            </code>
          )}
          {p.paused && (
            <button
              type="button"
              onClick={() => resumeAgent(p.actor_id)}
              style={{
                marginLeft: 4,
                padding: "2px 6px",
                fontSize: 10,
                borderRadius: 6,
                border: "none",
                background: "#f59e0b",
                color: "#0f172a",
                fontWeight: 700,
                cursor: "pointer",
              }}
            >
              Resume
            </button>
          )}
        </span>
      ))}
    </div>
  );
}

/** Renders live floating human & agent cursors inside a position:relative container. */
export function LiveCursors({ excludeActorId }: { excludeActorId?: string }) {
  const { participants } = usePresence();

  return (
    <div
      style={{
        position: "absolute",
        inset: 0,
        pointerEvents: "none",
        overflow: "hidden",
        zIndex: 30,
      }}
    >
      {participants
        .filter((p) => p.cursor && p.actor_id !== excludeActorId)
        .map((p) => {
          const color = p.color ?? (p.kind === "human" ? "#3b82f6" : "#a855f7");
          return (
            <div
              key={p.actor_id}
              style={{
                position: "absolute",
                transform: `translate(${p.cursor!.x}px, ${p.cursor!.y}px)`,
                transition: "transform 90ms linear",
                display: "flex",
                alignItems: "center",
                gap: 4,
              }}
            >
              <svg width="14" height="14" viewBox="0 0 16 16" fill={color}>
                <path d="M1 1l6 14 2-6 6-2L1 1z" />
              </svg>
              <span
                style={{
                  background: color,
                  color: "#fff",
                  fontSize: 11,
                  fontWeight: 600,
                  padding: "2px 7px",
                  borderRadius: 999,
                  whiteSpace: "nowrap",
                  boxShadow: "0 2px 8px rgba(0,0,0,0.35)",
                }}
              >
                {p.name}
                {p.cursor?.label ? ` · ${p.cursor.label}` : ""}
              </span>
            </div>
          );
        })}
    </div>
  );
}

/** Displays real-time streaming outputs from agents with 1-click mid-stream Stop/Interrupt. */
export function AgentStreamPanel() {
  const { streams, cancelStream } = useAgentStreams();

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
      <div style={{ fontSize: 12, fontWeight: 700, textTransform: "uppercase", letterSpacing: 0.6, opacity: 0.7 }}>
        Live Agent Streams ({streams.filter((s) => s.status === "streaming").length} active)
      </div>
      {streams.length === 0 ? (
        <div style={{ fontSize: 12, opacity: 0.55 }}>No active agent streams.</div>
      ) : (
        streams.slice(0, 6).map((s) => (
          <div
            key={s.stream_id}
            style={{
              padding: 10,
              borderRadius: 10,
              background: "rgba(30, 41, 59, 0.75)",
              border:
                s.status === "streaming"
                  ? "1px solid rgba(168, 85, 247, 0.55)"
                  : "1px solid rgba(148, 163, 184, 0.2)",
              fontSize: 12,
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
              <div>
                <strong>{s.actor_id}</strong>{" "}
                <span style={{ opacity: 0.65 }}>on {s.scope}</span>
              </div>
              <div style={{ display: "flex", alignItems: "center", gap: 6 }}>
                <span
                  style={{
                    fontSize: 10,
                    padding: "2px 6px",
                    borderRadius: 999,
                    background:
                      s.status === "streaming"
                        ? "rgba(168, 85, 247, 0.25)"
                        : s.status === "cancelled"
                        ? "rgba(239, 68, 68, 0.25)"
                        : "rgba(34, 197, 94, 0.2)",
                    color: "#e2e8f0",
                  }}
                >
                  {s.status}
                </span>
                {s.status === "streaming" && (
                  <button
                    type="button"
                    onClick={() => cancelStream(s.stream_id, "Stopped by human")}
                    style={{
                      padding: "2px 8px",
                      fontSize: 11,
                      borderRadius: 6,
                      border: "none",
                      background: "#ef4444",
                      color: "#fff",
                      fontWeight: 600,
                      cursor: "pointer",
                    }}
                  >
                    Stop
                  </button>
                )}
              </div>
            </div>
            <div style={{ opacity: 0.75, marginTop: 4 }}>{s.intent}</div>
            {s.content && (
              <pre
                style={{
                  margin: "6px 0 0",
                  padding: 8,
                  borderRadius: 6,
                  background: "rgba(15, 23, 42, 0.8)",
                  fontSize: 11,
                  whiteSpace: "pre-wrap",
                  wordBreak: "break-word",
                  color: "#cbd5e1",
                }}
              >
                {s.content}
              </pre>
            )}
          </div>
        ))
      )}
    </div>
  );
}

/** Displays non-disruptive staged agent Shadow Overlays with 1-click Accept / Reject. */
export function ShadowOverlayTray() {
  const { pendingOverlays, acceptOverlay, rejectOverlay } = useShadowOverlays();

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 8 }}>
      <div style={{ fontSize: 12, fontWeight: 700, textTransform: "uppercase", letterSpacing: 0.6, opacity: 0.7 }}>
        Shadow Overlays ({pendingOverlays.length} pending)
      </div>
      {pendingOverlays.length === 0 ? (
        <div style={{ fontSize: 12, opacity: 0.55 }}>No pending agent proposals.</div>
      ) : (
        pendingOverlays.map((ovl) => (
          <div
            key={ovl.overlay_id}
            style={{
              padding: 10,
              borderRadius: 10,
              background: "rgba(49, 46, 129, 0.35)",
              border: "1px dashed rgba(129, 140, 248, 0.65)",
              fontSize: 12,
            }}
          >
            <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
              <strong>{ovl.patch.actor_id}</strong>
              <span
                style={{
                  fontSize: 10,
                  padding: "2px 6px",
                  borderRadius: 999,
                  background:
                    ovl.status === "needs_rebase"
                      ? "rgba(245, 158, 11, 0.25)"
                      : "rgba(99, 102, 241, 0.3)",
                  color: "#e0e7ff",
                }}
              >
                {ovl.status === "needs_rebase" ? "Needs Rebase" : "Ghost Preview"}
              </span>
            </div>
            <div style={{ marginTop: 4, color: "#e2e8f0" }}>{ovl.patch.intent}</div>
            <div style={{ fontSize: 11, opacity: 0.65, marginTop: 2 }}>
              Scope: <code>{ovl.patch.scope}</code> · Reason: {ovl.reason}
            </div>
            <div style={{ display: "flex", gap: 8, marginTop: 8 }}>
              <button
                type="button"
                onClick={() => acceptOverlay(ovl.overlay_id)}
                style={{
                  padding: "4px 10px",
                  fontSize: 11,
                  borderRadius: 6,
                  border: "none",
                  background: "#22c55e",
                  color: "#052e16",
                  fontWeight: 700,
                  cursor: "pointer",
                }}
              >
                Accept
              </button>
              <button
                type="button"
                onClick={() => rejectOverlay(ovl.overlay_id)}
                style={{
                  padding: "4px 10px",
                  fontSize: 11,
                  borderRadius: 6,
                  border: "1px solid rgba(148,163,184,0.35)",
                  background: "transparent",
                  color: "#e2e8f0",
                  cursor: "pointer",
                }}
              >
                Reject
              </button>
            </div>
          </div>
        ))
      )}
    </div>
  );
}

/** Shows active scope leases and attributed patch history with 1-click per-patch Undo. */
export function ActivityAndLeasesPanel() {
  const { leases } = useLeases();
  const { recentPatches, revertPatch } = useRoomState();

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: 12 }}>
      <div>
        <div style={{ fontSize: 12, fontWeight: 700, textTransform: "uppercase", letterSpacing: 0.6, opacity: 0.7, marginBottom: 6 }}>
          Active Leases ({leases.length})
        </div>
        {leases.length === 0 ? (
          <div style={{ fontSize: 12, opacity: 0.55 }}>No scopes currently claimed.</div>
        ) : (
          <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
            {leases.map((l) => (
              <div
                key={l.lease_id}
                style={{
                  padding: "6px 8px",
                  borderRadius: 8,
                  background: "rgba(30, 41, 59, 0.6)",
                  border: "1px solid rgba(148, 163, 184, 0.2)",
                  fontSize: 11,
                }}
              >
                <strong>{l.actor_id}</strong> locked <code>{l.scope}</code> — {l.intent}
              </div>
            ))}
          </div>
        )}
      </div>

      <div>
        <div style={{ fontSize: 12, fontWeight: 700, textTransform: "uppercase", letterSpacing: 0.6, opacity: 0.7, marginBottom: 6 }}>
          Patch Attribution & Undo
        </div>
        <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
          {[...recentPatches].reverse().slice(0, 8).map((p) => (
            <div
              key={p.patch_id}
              style={{
                display: "flex",
                justifyContent: "space-between",
                alignItems: "center",
                gap: 8,
                padding: "6px 8px",
                borderRadius: 8,
                background: "rgba(15, 23, 42, 0.65)",
                border: "1px solid rgba(148, 163, 184, 0.15)",
                fontSize: 11,
                opacity: p.reverted ? 0.5 : 1,
              }}
            >
              <div>
                <strong>{p.actor_id}</strong>: {p.intent}{" "}
                {p.scope && <code style={{ opacity: 0.7 }}>({p.scope})</code>}
              </div>
              {!p.reverted && !p.patch_id.startsWith("revert_") && (
                <button
                  type="button"
                  onClick={() => revertPatch(p.patch_id)}
                  style={{
                    padding: "2px 7px",
                    fontSize: 10,
                    borderRadius: 5,
                    border: "1px solid rgba(148,163,184,0.3)",
                    background: "transparent",
                    color: "#e2e8f0",
                    cursor: "pointer",
                  }}
                >
                  Undo
                </button>
              )}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
