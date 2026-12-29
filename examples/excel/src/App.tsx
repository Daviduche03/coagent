import { useEffect, useRef, useState } from "react";
import { CoAgentProvider, useCoAgent, type AgentStream } from "@coagent/react";
// Assumed wrapper (Slice A): useCoagentChat({ url }) mirrors useChat's
// { messages, sendMessage, status } return shape from @ai-sdk/react.
import { useCoagentChat } from "@coagent/react/ai-sdk";
import {
  SEED_TABLES,
  TABLE_ORDER,
  formatCell,
  scopeForCell,
  type SheetState,
  type TablesState,
} from "./sheet";

const WS_URL = `${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`;

const STATIC_AGENTS = [
  { id: "agent-revenue", name: "Revenue" },
  { id: "agent-hiring", name: "Hiring" },
  { id: "agent-costs", name: "Costs" },
  { id: "agent-marketing", name: "Marketing" },
  { id: "agent-analyst", name: "Analyst" },
] as const;

function gridDims(sheet: SheetState): { cols: string[]; rows: number[] } {
  let maxCol = 0;
  let maxRow = 0;
  for (const ref of Object.keys(sheet)) {
    const m = /^([A-Z]+)(\d+)$/.exec(ref);
    if (!m) continue;
    let col = 0;
    for (const ch of m[1]) col = col * 26 + (ch.charCodeAt(0) - 64);
    maxCol = Math.max(maxCol, col);
    maxRow = Math.max(maxRow, parseInt(m[2], 10));
  }
  if (maxCol === 0) maxCol = 8;
  if (maxRow === 0) maxRow = 10;
  const cols: string[] = [];
  for (let c = 1; c <= maxCol; c += 1) {
    let s = "";
    let n = c;
    while (n > 0) {
      const rem = (n - 1) % 26;
      s = String.fromCharCode(65 + rem) + s;
      n = Math.floor((n - 1) / 26);
    }
    cols.push(s);
  }
  const rows = Array.from({ length: maxRow }, (_v, i) => i + 1);
  return { cols, rows };
}

type AgentStatus = "paused" | "working" | "idle";

function parseCommitValue(table: string, ref: string, raw: string): string | number {
  const trimmed = raw.trim();
  if (trimmed === "") return "";
  // Budget B9 is displayed as a percent (e.g. "21%") but stored as 0.21.
  if (table === "budget" && ref.toUpperCase() === "B9" && trimmed.endsWith("%")) {
    const n = Number(trimmed.slice(0, -1).replace(/[$,]/g, ""));
    return Number.isNaN(n) ? raw : n / 100;
  }
  if (/^[+-]?[\d,$.%][\d,$.%]*$/.test(trimmed)) {
    const n = Number(trimmed.replace(/[$,%]/g, ""));
    return Number.isNaN(n) ? raw : n;
  }
  return raw;
}

/* Latest stream line for an agent: prefer a streaming stream, else the
   most recently started one; last non-empty trimmed line of its content. */
function latestStreamLine(streams: AgentStream[], actorId: string): string {
  const own = streams.filter((s) => s.actor_id === actorId);
  if (own.length === 0) return "";
  const streaming = own.filter((s) => s.status === "streaming");
  const pool = streaming.length > 0 ? streaming : own;
  const latest = pool.reduce((best, s) => (s.started_at_ms >= best.started_at_ms ? s : best));
  const lines = latest.content
    .split("\n")
    .map((l) => l.trim())
    .filter((l) => l !== "");
  return lines.length > 0 ? lines[lines.length - 1] : "";
}

function messageText(message: {
  parts?: Array<{ type?: string; text?: string }>;
  content?: unknown;
}): string {
  if (Array.isArray(message.parts)) {
    const text = message.parts
      .filter((p) => p.type === "text" && typeof p.text === "string")
      .map((p) => p.text as string)
      .join("");
    if (text) return text;
  }
  if (typeof message.content === "string") return message.content;
  return "";
}

/* One editable spreadsheet cell. Shows the formatted value until focused,
   then edits a local draft; commits on blur (Enter blurs). */
function CellInput({
  table,
  cellRef,
  value,
  selected,
  onSelect,
  onCommit,
}: {
  table: string;
  cellRef: string;
  value: string | number | undefined;
  selected: boolean;
  onSelect: (ref: string) => void;
  onCommit: (ref: string, raw: string) => void;
}) {
  const [draft, setDraft] = useState("");
  const [editing, setEditing] = useState(false);
  const numeric = typeof value === "number";
  const display = editing ? draft : formatCell(table, cellRef, value);

  return (
    <td className={selected ? "selected" : undefined}>
      <input
        className={`cell-input ${numeric ? "numeric" : "string"}`}
        value={display}
        aria-label={cellRef}
        onFocus={() => {
          setEditing(true);
          setDraft(formatCell(table, cellRef, value));
          onSelect(cellRef);
        }}
        onChange={(e) => setDraft(e.target.value)}
        onClick={() => onSelect(cellRef)}
        onBlur={() => {
          setEditing(false);
          if (draft !== formatCell(table, cellRef, value)) onCommit(cellRef, draft);
        }}
        onKeyDown={(e) => {
          if (e.key === "Enter") (e.target as HTMLInputElement).blur();
        }}
      />
    </td>
  );
}

interface ChatMessageShape {
  id: string;
  role: string;
  parts?: Array<{ type?: string; text?: string }>;
  content?: unknown;
}

function ChatPanel() {
  const chat = useCoagentChat({ url: "/api/chat" }) as unknown as {
    messages: ChatMessageShape[];
    sendMessage: (message: { text: string }) => void;
    status?: string;
    isLoading?: boolean;
  };
  const { messages, sendMessage, status, isLoading } = chat;
  const [text, setText] = useState("");
  const endRef = useRef<HTMLDivElement>(null);
  const busy = status === "submitted" || status === "streaming" || isLoading === true;

  useEffect(() => {
    endRef.current?.scrollIntoView({ behavior: "auto" });
  }, [messages.length]);

  const send = () => {
    const value = text.trim();
    if (!value || busy) return;
    sendMessage({ text: value });
    setText("");
  };

  return (
    <section className="section chat-section">
      <div className="section-title">Chat</div>
      <div className="chat-messages">
        {messages.length === 0 ? (
          <div className="muted">Ask the agents about the budget.</div>
        ) : (
          messages.map((m) => (
            <div key={m.id} className={`msg ${m.role === "user" ? "user" : "assistant"}`}>
              {messageText(m)}
            </div>
          ))
        )}
        <div ref={endRef} />
      </div>
      <form
        className="chat-form"
        onSubmit={(e) => {
          e.preventDefault();
          send();
        }}
      >
        <input
          className="chat-input"
          value={text}
          onChange={(e) => setText(e.target.value)}
          placeholder="Message…"
          disabled={busy}
          aria-label="Chat message"
        />
        <button type="submit" className="btn btn-primary" disabled={busy || text.trim() === ""}>
          Send
        </button>
      </form>
    </section>
  );
}

function Workspace() {
  const { status, participants, overlays, streams, state, client } = useCoAgent();
  const [selected, setSelected] = useState<string | null>(null);
  const [activeTable, setActiveTable] = useState<string>("budget");

  const tablesFromState = state.tables as TablesState | undefined;
  const tables: TablesState =
    tablesFromState && Object.keys(tablesFromState).length > 0 ? tablesFromState : SEED_TABLES;
  const tableNames: string[] = [
    ...TABLE_ORDER.filter((t) => tables[t] || SEED_TABLES[t]),
    ...Object.keys(tables).filter((t) => !(TABLE_ORDER as readonly string[]).includes(t)),
  ];
  const active: string = tableNames.includes(activeTable) ? activeTable : "budget";
  const sheet: SheetState = tables[active] ?? SEED_TABLES[active] ?? {};
  const { cols: COLUMNS, rows: ROWS } = gridDims(sheet);

  const handleSelect = (ref: string) => {
    setSelected(`${active}:${ref}`);
    client.updateFocus({ scope: scopeForCell(active, ref) });
  };

  const handleCommit = (ref: string, raw: string) => {
    client.proposePatch({
      scope: scopeForCell(active, ref),
      intent: "human edit",
      ops: [
        { op: "set", path: `tables/${active}/${ref}`, value: parseCommitValue(active, ref, raw) },
      ],
    });
  };

  // Agents: static defs unioned with live agent participants.
  const agentIds = new Map<string, string>();
  for (const def of STATIC_AGENTS) agentIds.set(def.id, def.name);
  for (const p of participants) {
    if (p.kind === "agent") agentIds.set(p.actor_id, p.name);
  }
  const agents = [...agentIds.entries()].map(([id, name]) => {
    const participant = participants.find((p) => p.actor_id === id);
    const st: AgentStatus = participant?.paused
      ? "paused"
      : streams.some((s) => s.actor_id === id && s.status === "streaming")
        ? "working"
        : "idle";
    return { id, name, status: st, streamLine: latestStreamLine(streams, id) };
  });

  const pending = overlays.filter((o) => o.status === "pending");

  return (
    <div className="app">
      <header className="topbar">
        <div className="topbar-title">FY26 Budget - Sheet</div>
        <div className="topbar-right">
          <span className={`dot ${status === "connected" ? "connected" : ""}`} />
          <span>{status}</span>
          <span>5 agents</span>
        </div>
      </header>

      <div className="content">
        <main className="sheet-main">
          <div style={{ display: "flex", gap: 4, marginBottom: 10 }}>
            {tableNames.map((t) => (
              <button
                key={t}
                type="button"
                onClick={() => setActiveTable(t)}
                style={{
                  fontSize: 12,
                  padding: "4px 10px",
                  background: "transparent",
                  border: "none",
                  borderBottom: t === active ? "2px solid #111" : "2px solid transparent",
                  fontWeight: t === active ? 600 : 400,
                  color: "#111",
                  cursor: "pointer",
                  textTransform: "capitalize",
                }}
              >
                {t}
              </button>
            ))}
          </div>
          <table className="sheet-table" aria-label={`${active} spreadsheet`}>
            <thead>
              <tr>
                <th className="row-header" />
                {COLUMNS.map((col) => (
                  <th key={col}>{col}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {ROWS.map((row) => (
                <tr key={row} className={row === 1 ? "header-row" : undefined}>
                  <th>{row}</th>
                  {COLUMNS.map((col) => {
                    const ref = `${col}${row}`;
                    return (
                      <CellInput
                        key={`${active}:${ref}`}
                        table={active}
                        cellRef={ref}
                        value={sheet[ref]}
                        selected={selected === `${active}:${ref}`}
                        onSelect={handleSelect}
                        onCommit={handleCommit}
                      />
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </main>

        <aside className="sidebar">
          <section className="section">
            <div className="section-title">Agents</div>
            {agents.map((agent) => (
              <div key={agent.id}>
                <div className="agent-row">
                  <span className={`dot ${agent.status}`} />
                  <span>{agent.name}</span>
                  <span className="agent-status">{agent.status}</span>
                </div>
                {agent.streamLine ? (
                  <div
                    title={agent.streamLine}
                    style={{
                      marginLeft: 15,
                      fontSize: 11,
                      color: "#777",
                      whiteSpace: "nowrap",
                      overflow: "hidden",
                      textOverflow: "ellipsis",
                    }}
                  >
                    {agent.streamLine}
                  </div>
                ) : null}
              </div>
            ))}
          </section>

          <section className="section">
            <div className="section-title">Pending proposals ({pending.length})</div>
            {pending.length === 0 ? (
              <div className="muted">No pending proposals.</div>
            ) : (
              pending.map((overlay) => (
                <div key={overlay.overlay_id} className="proposal">
                  <div className="proposal-intent">{overlay.patch.intent}</div>
                  <div className="proposal-meta">
                    Scope: {overlay.patch.scope}
                    <br />
                    Reason: {overlay.reason}
                  </div>
                  <div className="proposal-actions">
                    <button
                      type="button"
                      className="btn btn-primary"
                      onClick={() => client.reviewOverlay(overlay.overlay_id, true)}
                    >
                      Accept
                    </button>
                    <button
                      type="button"
                      className="btn"
                      onClick={() => client.reviewOverlay(overlay.overlay_id, false)}
                    >
                      Reject
                    </button>
                  </div>
                </div>
              ))
            )}
          </section>

          <ChatPanel />
        </aside>
      </div>
    </div>
  );
}

export function App() {
  return (
    <CoAgentProvider
      url={WS_URL}
      roomId="excel-demo"
      actorId="human-1"
      name="You"
      kind="human"
      externalRef="project:excel-demo"
    >
      <Workspace />
    </CoAgentProvider>
  );
}
