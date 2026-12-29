import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { unlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { CoAgentClient, type CoAgentTransport, type PatchOp } from "@coagent/react/client.js";
import {
  fallbackPatches,
  SEED_TABLES,
  type CellPatch,
  type Sheet,
  type Tables,
} from "./demo-seed.js";

export interface DemoAgentDef {
  id: string;
  agentId: string;
  name: string;
  scope: string;
  /** Allowed cells keyed by table: table -> refs. */
  refsByTable: Record<string, string[]>;
  /** Flattened "table/ref" list (compat for /api/swarm/agents consumers). */
  refs: string[];
  allowedRefs: string[];
  color: string;
}

const brow = (col: string) => [2, 3, 4, 5, 6, 7].map((r) => `${col}${r}`);
const mcol = (row: number) => ["C", "D", "E", "F", "G", "H"].map((c) => `${c}${row}`);

function defineAgent(
  id: string,
  name: string,
  scope: string,
  refsByTable: Record<string, string[]>,
  color: string,
): DemoAgentDef {
  const refs = Object.entries(refsByTable).flatMap(([table, rs]) =>
    rs.map((r) => `${table}/${r}`),
  );
  return { id, agentId: id, name, scope, refsByTable, refs, allowedRefs: refs, color };
}

export const AGENTS: DemoAgentDef[] = [
  defineAgent("agent-revenue", "Revenue", "tables/budget/revenue", { budget: brow("B") }, "#2563eb"),
  defineAgent(
    "agent-hiring",
    "Hiring",
    "tables/hiring/payroll",
    { hiring: [...mcol(2), ...mcol(3), ...mcol(4), ...mcol(5), ...mcol(6)] },
    "#0891b2",
  ),
  defineAgent(
    "agent-costs",
    "Costs",
    "tables/budget/costs",
    { budget: [...brow("C"), ...brow("E"), "F5", "F6", "F7"] },
    "#dc2626",
  ),
  defineAgent("agent-marketing", "Marketing", "tables/budget/marketing", { budget: brow("D") }, "#9333ea"),
  defineAgent(
    "agent-analyst",
    "Analyst",
    "tables",
    {
      budget: [...brow("G"), "G8", "B8", "C8", "D8", "E8", "F8", "B10", ...brow("H")],
      cashflow: [...mcol(2), ...mcol(3), ...mcol(4), ...mcol(5), ...mcol(6), ...mcol(7), "B8", "B10"],
      hiring: [...mcol(5), ...mcol(6)],
    },
    "#d97706",
  ),
];

export interface SwarmResult {
  agentId: string;
  patches: CellPatch[];
  summary: string;
}

export interface RunSwarmOptions {
  coagentWsUrl?: string;
  createTransport?: () => CoAgentTransport;
  roomId: string;
  task: string;
  signal?: AbortSignal;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(abortError());
      return;
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(abortError());
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function abortError(): Error {
  const err = new Error("Aborted");
  err.name = "AbortError";
  return err;
}

function throwIfAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw abortError();
}

function getTables(client: CoAgentClient): Tables {
  const tables = (client.getSnapshot().state as { tables?: unknown } | undefined)?.tables;
  if (tables && typeof tables === "object" && !Array.isArray(tables)) {
    return tables as Tables;
  }
  return {};
}

async function waitForTables(
  client: CoAgentClient,
  timeoutMs = 6000,
  signal?: AbortSignal,
): Promise<Tables> {
  const deadline = Date.now() + timeoutMs;
  let tables = getTables(client);
  while (Object.keys(tables.budget ?? {}).length === 0 && Date.now() < deadline) {
    throwIfAborted(signal);
    await sleep(100, signal);
    tables = getTables(client);
  }
  return tables;
}

function patchesMatch(tables: Tables, expected: CellPatch[]): boolean {
  return expected.every((p) => {
    const actual = tables[p.table]?.[p.ref];
    if (actual === undefined) return false;
    if (typeof p.value === "number" && typeof actual === "number") return actual === p.value;
    return String(actual) === String(p.value);
  });
}

async function waitForExpected(
  client: CoAgentClient,
  expected: CellPatch[],
  timeoutMs = 2000,
  signal?: AbortSignal,
): Promise<Tables> {
  const deadline = Date.now() + timeoutMs;
  let tables = getTables(client);
  while (!patchesMatch(tables, expected) && Date.now() < deadline) {
    throwIfAborted(signal);
    await sleep(100, signal);
    tables = getTables(client);
  }
  return tables;
}

function num(v: string | number | undefined): number {
  if (typeof v === "number") return Number.isFinite(v) ? v : 0;
  const n = parseFloat(String(v ?? ""));
  return Number.isFinite(n) ? n : 0;
}

function summaryFor(def: DemoAgentDef, patches: CellPatch[], rationale?: string): string {
  const get = (table: string, ref: string) =>
    patches.find((p) => p.table === table && p.ref === ref)?.value;
  let summary: string;
  switch (def.id) {
    case "agent-revenue":
      summary = "Applied monthly churn of 4%, 5%, 6%, 5%, 4%, 3% (Jan-Jun) to Budget revenue B2:B7";
      break;
    case "agent-hiring":
      summary =
        "Froze headcount at March levels from April (Engineer 7, Sales 4, Ops 2) and recomputed Hiring totals + payroll row";
      break;
    case "agent-costs":
      summary =
        "Set COGS to 40% of adjusted revenue, aligned Budget payroll to the Hiring table totals, and cut Other costs 10% from April";
      break;
    case "agent-marketing":
      summary = "Set marketing to 12% of adjusted revenue across Budget D2:D7";
      break;
    case "agent-analyst":
      summary = `Recomputed after-tax profit, rebuilt Cashflow (min closing ${String(get("cashflow", "B8") ?? "")}), updated Budget totals and best month (${String(get("budget", "B10") ?? "")}), flagged the worst month`;
      break;
    default:
      summary = `${def.name} updated ${patches.length} cells`;
  }
  if (rationale) summary += ` — ${rationale.slice(0, 140)}`;
  return summary;
}

// --- Muse exec runner -----------------------------------------------------

async function museGenerate(
  prompt: string,
  signal?: AbortSignal,
): Promise<{ cells: Record<string, number | string>; rationale?: string } | null> {
  const bin = process.env.COAGENT_MUSE_BIN || "muse";
  const model = process.env.COAGENT_META_MODEL || "muse-ember-1.1";
  const effort = process.env.COAGENT_META_EFFORT || "medium";
  const file = join(tmpdir(), `coagent-swarm-${process.pid}-${randomUUID()}.txt`);

  let timer: NodeJS.Timeout | undefined;
  let onAbort: (() => void) | undefined;

  try {
    await writeFile(file, prompt, "utf8");
    const proc = spawn(bin, [
      "exec",
      "--json",
      "--model",
      model,
      "--reasoning-effort",
      effort,
      "--prompt-file",
      file,
    ]);

    const stdout = await new Promise<string>((resolve, reject) => {
      let out = "";
      let errOut = "";
      timer = setTimeout(() => {
        try {
          proc.kill("SIGTERM");
        } catch {
          // ignore
        }
        reject(new Error("muse exec timed out after 240s"));
      }, 240_000);
      onAbort = () => {
        try {
          proc.kill("SIGTERM");
        } catch {
          // ignore
        }
        reject(abortError());
      };
      if (signal?.aborted) {
        onAbort();
        return;
      }
      signal?.addEventListener("abort", onAbort, { once: true });
      proc.stdout?.on("data", (chunk: Buffer | string) => {
        out += chunk.toString();
      });
      proc.stderr?.on("data", (chunk: Buffer | string) => {
        errOut += chunk.toString();
      });
      proc.on("error", (err) => reject(err));
      proc.on("close", (code) => {
        if (code === 0 || out) resolve(out);
        else reject(new Error(errOut.trim().slice(0, 200) || `muse exec exited ${code}`));
      });
    });

    let terminalText: string | undefined;
    for (const line of stdout.split(/\r?\n/)) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        const record = JSON.parse(trimmed) as { payload?: { kind?: unknown; text?: unknown } };
        if (record?.payload?.kind === "run_terminal" && typeof record.payload.text === "string") {
          terminalText = record.payload.text;
        }
      } catch {
        // not a JSON line; ignore
      }
    }
    if (terminalText === undefined) {
      console.error("[demo] museGenerate: no run_terminal record in output");
      return null;
    }
    const start = terminalText.indexOf("{");
    const end = terminalText.lastIndexOf("}");
    if (start < 0 || end <= start) {
      console.error("[demo] museGenerate: no JSON object in terminal text");
      return null;
    }
    const parsed = JSON.parse(terminalText.slice(start, end + 1)) as {
      cells?: Record<string, number | string>;
      rationale?: unknown;
    };
    return {
      cells: parsed.cells ?? {},
      rationale: typeof parsed.rationale === "string" ? parsed.rationale : undefined,
    };
  } catch (err) {
    if (signal?.aborted || (err instanceof Error && err.name === "AbortError")) throw err;
    console.error(
      "[demo] museGenerate failed:",
      err instanceof Error ? err.message.slice(0, 200) : String(err).slice(0, 200),
    );
    return null;
  } finally {
    if (timer) clearTimeout(timer);
    if (signal && onAbort) signal.removeEventListener("abort", onAbort);
    await unlink(file).catch(() => undefined);
  }
}

// --- Prompts / validation ---------------------------------------------------

function rulesForAgent(def: DemoAgentDef): string {
  switch (def.id) {
    case "agent-revenue":
      return [
        "Exact rule: for each month Jan-Jun (budget rows 2-7), B_i = round(B_i * (1 - churn_i)), churn Jan-Jun = [4%,5%,6%,5%,4%,3%].",
        "Cell keys must be budget/B2 .. budget/B7.",
      ].join("\n");
    case "agent-hiring":
      return [
        "Hiring table: rows 2-4 are Engineer/Sales/Ops, B2:B4 are cost-per-head-per-month, columns C-H are Jan-Jun headcount, E is March.",
        "Rule: freeze headcount at March level from April: set F,G,H (Apr-Jun) equal to E for each role row. Do not change C or D columns.",
        "Cell keys must be hiring/{col}{row} e.g. hiring/F2. Only include headcount cells you change (F2:H4); totals are recomputed by the system.",
      ].join("\n");
    case "agent-costs":
      return [
        "Exact rules (budget table, use NEW post-revenue B values and the latest hiring table):",
        "- budget/C2:C7: C_i = round(40% of NEW B_i).",
        "- budget/E2:E7: payroll from hiring — E2=hiring/C6, E3=hiring/D6, E4=hiring/E6, E5=hiring/F6, E6=hiring/G6, E7=hiring/H6.",
        "- budget/F5:F7 = round(90% of current F) (April-June rows 5-7 only).",
        "Cell keys must be budget/C2 etc. The system will overwrite E2:E7 with the exact hiring mapping, so focus on C and F.",
      ].join("\n");
    case "agent-marketing":
      return "Exact rule: budget/D_i = round(12% of NEW B_i) for rows 2-7, using NEW post-revenue B values. Cell keys budget/D2..D7.";
    case "agent-analyst":
      return [
        "You are the cross-table checker. Explain in rationale how profit, cashflow and totals derive from the budget/hiring tables.",
        "Propose cells for budget/G2:G8 (after-tax profit), budget/B8:F8 + B10 (totals, best month), budget/H2:H7 (Margin N% notes, worst month flagged),",
        "cashflow rows C2:H7 (opening chain, inflows, outflows, loan, closing, OK/LOW reserve checks), cashflow/B8 (min closing) and B10 (low-month count), hiring/C5:H6 totals.",
        "Cell keys must be like budget/G2, cashflow/C6, hiring/C5. The system recomputes all numerics deterministically from the sheet, so prioritize a correct rationale.",
      ].join("\n");
    default:
      return "Update only the allowed cells.";
  }
}

function buildPrompt(def: DemoAgentDef, task: string, tables: Tables): string {
  return [
    `You are the ${def.name} agent (scope ${def.scope}) in a 5-agent spreadsheet swarm applying a downside plan across three tables (budget, hiring, cashflow).`,
    `Full hard task: ${task}`,
    `Current tables (state.tables): ${JSON.stringify(tables)}`,
    `Allowed cell keys (set ONLY these): ${def.refs.join(", ")}`,
    rulesForAgent(def),
    'Reply with ONLY a JSON object {"cells": {"budget/B2": 123, ...}, "rationale": "..."} with no markdown fences, no extra text.',
    "Numbers must be integers (money/headcount) except text cells (month names, margin notes, OK/LOW).",
    "Do not include any keys outside the allowed list.",
  ].join("\n");
}

function isTextPatch(table: string, ref: string): boolean {
  if (table === "budget") return ref === "B10" || ref.startsWith("H");
  if (table === "cashflow") return ref.endsWith("7") && ["C", "D", "E", "F", "G", "H"].includes(ref[0]);
  return false;
}

function validatePatches(def: DemoAgentDef, raw: Record<string, unknown>): CellPatch[] {
  const allowed = new Set(def.allowedRefs);
  const patches: CellPatch[] = [];
  for (const [key, value] of Object.entries(raw ?? {})) {
    if (!allowed.has(key)) continue;
    const slash = key.indexOf("/");
    const table = key.slice(0, slash);
    const ref = key.slice(slash + 1);
    if (isTextPatch(table, ref)) {
      if (typeof value === "string" || typeof value === "number") {
        patches.push({ table, ref, value: String(value) });
      }
      continue;
    }
    if (typeof value === "number" && Number.isFinite(value)) {
      patches.push({ table, ref, value: Math.round(value) });
    } else if (typeof value === "string" && value.trim() !== "") {
      const parsed = Number(value);
      if (Number.isFinite(parsed)) patches.push({ table, ref, value: Math.round(parsed) });
    }
  }
  return patches;
}

function dedupePatches(patches: CellPatch[]): CellPatch[] {
  const map = new Map<string, CellPatch>();
  for (const p of patches) map.set(`${p.table}/${p.ref}`, p);
  return [...map.values()];
}

/** Deterministic cross-table overrides (hiring totals/payroll, budget payroll from hiring). */
function applyDeterministicOverrides(def: DemoAgentDef, tables: Tables, patches: CellPatch[]): CellPatch[] {
  const out = [...patches];
  const set = (table: string, ref: string, value: string | number) => {
    const i = out.findIndex((p) => p.table === table && p.ref === ref);
    const patch = { table, ref, value };
    if (i >= 0) out[i] = patch;
    else out.push(patch);
  };

  if (def.id === "agent-hiring") {
    const merged: Sheet = { ...(tables.hiring ?? {}) };
    for (const p of patches) if (p.table === "hiring") merged[p.ref] = p.value;
    const mcols = ["C", "D", "E", "F", "G", "H"];
    for (const col of mcols) {
      const eng = num(merged[`${col}2`]);
      const sales = num(merged[`${col}3`]);
      const ops = num(merged[`${col}4`]);
      set("hiring", `${col}5`, eng + sales + ops);
      set(
        "hiring",
        `${col}6`,
        eng * num(merged.B2) + sales * num(merged.B3) + ops * num(merged.B4),
      );
    }
  }

  if (def.id === "agent-costs") {
    const hiring = tables.hiring ?? {};
    const mcols = ["C", "D", "E", "F", "G", "H"];
    mcols.forEach((col, idx) => {
      set("budget", `E${idx + 2}`, num(hiring[`${col}6`]));
    });
  }

  return out;
}

async function computePatches(
  def: DemoAgentDef,
  task: string,
  tables: Tables,
  signal?: AbortSignal,
): Promise<{ patches: CellPatch[]; rationale?: string }> {
  if (def.id === "agent-analyst") {
    let rationale: string | undefined;
    if (process.env.COAGENT_META !== "off") {
      const muse = await museGenerate(buildPrompt(def, task, tables), signal);
      rationale = muse?.rationale;
    }
    return { patches: fallbackPatches(def.id, tables), rationale };
  }

  if (process.env.COAGENT_META !== "off") {
    const muse = await museGenerate(buildPrompt(def, task, tables), signal);
    if (muse) {
      const validated = validatePatches(def, muse.cells as Record<string, unknown>);
      if (validated.length > 0) {
        return { patches: applyDeterministicOverrides(def, tables, validated), rationale: muse.rationale };
      }
    }
  }
  return { patches: fallbackPatches(def.id, tables) };
}

// --- Agent runner -----------------------------------------------------------

const PROGRESS_CHUNKS = [
  "Modeling month-by-month churn... ",
  "Recomputing margins... ",
  "Validating totals... ",
  "Cross-checking against the latest sheet... ",
  "Applying the downside plan cell by cell... ",
];

async function runAgent(
  def: DemoAgentDef,
  options: RunSwarmOptions,
  expected?: CellPatch[],
): Promise<SwarmResult> {
  const { coagentWsUrl, createTransport, roomId, task, signal } = options;
  const client = new CoAgentClient({
    url: coagentWsUrl,
    transport: createTransport?.(),
    roomId,
    actorId: def.id,
    name: def.name,
    kind: "agent",
    color: def.color,
  });
  client.connect();

  const intent = `${def.name}: ${task}`.slice(0, 200);
  const streamId = `${def.id}-${Date.now()}`;
  let tables: Tables = {};
  let streamStarted = false;
  let interval: NodeJS.Timeout | undefined;

  try {
    tables = await waitForTables(client, 6000, signal);
    if (expected && expected.length > 0) {
      tables = await waitForExpected(client, expected, 2000, signal);
    }
    throwIfAborted(signal);

    client.claimLease(def.scope, intent, 60000);
    client.startStream({ streamId, scope: def.scope, intent, kind: "status" });
    streamStarted = true;

    let seq = 0;
    const pushChunk = (textDelta: string) => {
      client.pushStreamChunk({ streamId, seq: seq++, textDelta });
    };

    pushChunk("Analyzing... ");
    let progressIndex = 0;
    interval = setInterval(() => {
      if (signal?.aborted) return;
      try {
        pushChunk(PROGRESS_CHUNKS[progressIndex % PROGRESS_CHUNKS.length]);
        progressIndex += 1;
      } catch {
        // stream may have ended; ignore
      }
    }, 3000);

    let result: { patches: CellPatch[]; rationale?: string };
    try {
      result = await computePatches(def, task, tables, signal);
    } finally {
      if (interval) {
        clearInterval(interval);
        interval = undefined;
      }
    }

    throwIfAborted(signal);
    const patches = dedupePatches(result.patches);
    const summary = summaryFor(def, patches, result.rationale);

    const ops: PatchOp[] = patches.map((p) => ({
      op: "set" as const,
      path: `tables/${p.table}/${p.ref}`,
      value: p.value,
    }));
    if (ops.length > 0) {
      client.proposePatch({ scope: def.scope, intent, ops, mode: "direct" });
    }
    client.endStream({ streamId, status: "completed", summary });
    return { agentId: def.id, patches, summary };
  } catch (err) {
    if (interval) clearInterval(interval);
    if (signal?.aborted || (err instanceof Error && err.name === "AbortError")) throw err;
    if (streamStarted) {
      try {
        client.endStream({
          streamId,
          status: "failed",
          summary: err instanceof Error ? err.message : String(err),
        });
      } catch {
        // best effort
      }
    }
    const patches = fallbackPatches(def.id, tables);
    return { agentId: def.id, patches, summary: summaryFor(def, patches) };
  } finally {
    if (interval) clearInterval(interval);
    client.disconnect();
  }
}

export async function runSwarm(options: RunSwarmOptions): Promise<SwarmResult[]> {
  const byId = (id: string) => AGENTS.find((a) => a.id === id)!;

  // Phase 1: revenue + hiring in parallel.
  const [revenueResult, hiringResult] = await Promise.all([
    runAgent(byId("agent-revenue"), options),
    runAgent(byId("agent-hiring"), options),
  ]);

  const prior: CellPatch[] = [...revenueResult.patches, ...hiringResult.patches];

  // Phase 2: costs (reads hiring payroll) + marketing (reads new revenue) in parallel.
  const [costsResult, marketingResult] = await Promise.all([
    runAgent(byId("agent-costs"), options, prior),
    runAgent(byId("agent-marketing"), options, prior),
  ]);
  prior.push(...costsResult.patches, ...marketingResult.patches);

  // Phase 3: analyst — profit, cashflow, totals, checks (deterministic numerics).
  const analystResult = await runAgent(byId("agent-analyst"), options, prior);

  return [revenueResult, hiringResult, costsResult, marketingResult, analystResult];
}

async function waitForTablesOrSettle(
  client: CoAgentClient,
  timeoutMs = 6000,
  graceMs = 1000,
): Promise<Tables> {
  const deadline = Date.now() + timeoutMs;
  let connectedSince: number | null = null;
  let tables = getTables(client);
  while (Date.now() < deadline) {
    tables = getTables(client);
    if (Object.keys(tables.budget ?? {}).length > 0) return tables;
    if (client.getSnapshot().status === "connected") {
      connectedSince ??= Date.now();
      if (Date.now() - connectedSince > graceMs) return tables;
    }
    await sleep(100);
  }
  return getTables(client);
}

export async function ensureSeeded(options: {
  coagentWsUrl?: string;
  createTransport?: () => CoAgentTransport;
  roomId: string;
}): Promise<void> {
  const client = new CoAgentClient({
    url: options.coagentWsUrl,
    transport: options.createTransport?.(),
    roomId: options.roomId,
    actorId: "system-seed",
    name: "Seed",
    kind: "human",
  });
  client.connect();
  try {
    const tables = await waitForTablesOrSettle(client, 6000);
    if (Object.keys(tables.budget ?? {}).length > 0) return;

    const ops: PatchOp[] = Object.entries(SEED_TABLES).flatMap(([table, sheet]) =>
      Object.entries(sheet).map(([ref, value]) => ({
        op: "set" as const,
        path: `tables/${table}/${ref}`,
        value,
      })),
    );
    client.proposePatch({
      scope: "tables",
      intent: "Seed demo spreadsheets (budget, hiring, cashflow)",
      ops,
      mode: "direct",
    });
    await sleep(400);
  } finally {
    client.disconnect();
  }
}
