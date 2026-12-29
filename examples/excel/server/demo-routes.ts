import type { Express } from "express";
import type { CoAgentTransport } from "@coagent/react/client.js";
import { AGENTS, ensureSeeded, runSwarm, type SwarmResult } from "./demo-agents.js";

export interface DemoRoutesOptions {
  coagentWsUrl?: string;
  createTransport?: () => CoAgentTransport;
  roomId: string;
}

const DEFAULT_TASK =
  "Build the downside plan across all three tables: (1) Budget — apply monthly churn of 4%, 5%, 6%, 5%, 4%, 3% (Jan-Jun) to revenue, set COGS to 40% of adjusted revenue, cut Other costs by 10% from April, set marketing to 12% of adjusted revenue, recompute after-tax profit at 21% tax; (2) Hiring — freeze headcount at March levels from April and recompute total payroll; (3) align Budget payroll to the Hiring totals, rebuild Cashflow (opening, inflows, outflows, loan, closing, reserve checks), update totals and best month, add margin notes and flag the worst month.";

function textFromPart(part: unknown): string {
  if (!part || typeof part !== "object") return "";
  const p = part as Record<string, unknown>;
  if (p.type === "text" && typeof p.text === "string") return p.text;
  return "";
}

function messageText(message: unknown): string {
  if (!message || typeof message !== "object") return "";
  const msg = message as Record<string, unknown>;

  if (typeof msg.content === "string") return msg.content;
  if (Array.isArray(msg.content)) {
    const joined = msg.content.map(textFromPart).filter(Boolean).join("");
    if (joined) return joined;
  }
  if (Array.isArray(msg.parts)) {
    const joined = msg.parts.map(textFromPart).filter(Boolean).join("");
    if (joined) return joined;
  }
  if (typeof msg.text === "string") return msg.text;
  return "";
}

function extractTask(messages: unknown): string {
  if (!Array.isArray(messages) || messages.length === 0) return DEFAULT_TASK;

  let lastAny = "";
  for (let i = messages.length - 1; i >= 0; i--) {
    const msg = messages[i] as Record<string, unknown> | null;
    const text = messageText(msg).trim();
    if (text && !lastAny) lastAny = text;
    if (text && msg?.role === "user") return text;
  }
  return lastAny || DEFAULT_TASK;
}

function buildSummary(task: string, results: SwarmResult[]): string {
  const lines: string[] = [
    `Done — here's what the swarm changed for "${task}":`,
  ];

  for (const result of results) {
    const def = AGENTS.find((agent) => agent.id === result.agentId);
    const name = def?.name ?? result.agentId;
    lines.push(`- ${name} (${result.patches.length} cells): ${result.summary}`);
  }

  const analyst = results.find((result) => result.agentId === "agent-analyst");
  const find = (table: string, ref: string) =>
    analyst?.patches.find((p) => p.table === table && p.ref === ref)?.value;
  const b8 = find("budget", "B8");
  if (b8 !== undefined) {
    let closing = `Row 8 totals are now Revenue ${b8}, COGS ${find("budget", "C8")}, Marketing ${find("budget", "D8")}, Payroll ${find("budget", "E8")}, Other ${find("budget", "F8")}`;
    const g8 = find("budget", "G8");
    if (g8 !== undefined) closing += `, Profit ${g8}`;
    const minCash = find("cashflow", "B8");
    if (minCash !== undefined) closing += `, Min closing cash ${minCash}`;
    closing += ".";
    const best = find("budget", "B10");
    if (best !== undefined) closing += ` Best month: ${best}.`;
    lines.push(closing);
  }

  return lines.join("\n");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function registerDemoRoutes(app: Express, options: DemoRoutesOptions): void {
  const { coagentWsUrl, createTransport, roomId } = options;

  ensureSeeded({ coagentWsUrl, createTransport, roomId }).catch((err) => {
    console.error("[demo] seeding failed", err);
  });

  app.get("/api/swarm/agents", (_req, res) => {
    res.json(AGENTS);
  });

  app.post("/api/seed", async (_req, res) => {
    try {
      await ensureSeeded({ coagentWsUrl, createTransport, roomId });
      res.json({ ok: true });
    } catch (err) {
      console.error("[demo] seeding failed", err);
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : String(err),
      });
    }
  });

  app.post("/api/chat", async (req, res) => {
    const task = extractTask((req.body as Record<string, unknown> | undefined)?.messages);

    const controller = new AbortController();
    let clientGone = false;
    res.on("close", () => {
      if (!res.writableEnded) {
        clientGone = true;
        controller.abort();
      }
    });

    let results: SwarmResult[];
    try {
      await ensureSeeded({ coagentWsUrl, createTransport, roomId });
      results = await runSwarm({
        coagentWsUrl,
        createTransport,
        roomId,
        task,
        signal: controller.signal,
      });
    } catch (err) {
      if (clientGone || controller.signal.aborted) {
        if (!res.writableEnded) res.end();
        return;
      }
      console.error("[demo] swarm failed", err);
      if (!res.headersSent) {
        res.status(500).json({
          error: err instanceof Error ? err.message : String(err),
        });
      } else if (!res.writableEnded) {
        res.end();
      }
      return;
    }

    const summary = buildSummary(task, results);

    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    });

    const writeChunk = (chunk: Record<string, unknown>) => {
      res.write(`data: ${JSON.stringify(chunk)}\n\n`);
    };

    writeChunk({ type: "text-start", id: "swarm-text" });

    const words = summary.split(" ");
    for (let i = 0; i < words.length; i++) {
      if (clientGone || controller.signal.aborted) break;
      const delta = i < words.length - 1 ? `${words[i]} ` : words[i];
      writeChunk({ type: "text-delta", id: "swarm-text", delta });
      if (i < words.length - 1) await sleep(20);
    }

    if (!clientGone && !controller.signal.aborted && !res.writableEnded) {
      writeChunk({ type: "text-end", id: "swarm-text" });
      writeChunk({ type: "finish", finishReason: "stop" });
      res.write("data: [DONE]\n\n");
    }
    if (!res.writableEnded) res.end();
  });
}
