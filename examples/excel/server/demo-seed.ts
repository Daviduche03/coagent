export type Sheet = Record<string, string | number>;
export type Tables = Record<string, Sheet>;

export interface CellPatch {
  table: string;
  ref: string;
  value: string | number;
}

export const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun"] as const;

export const TAX_RATE = 0.21;
export const RESERVE = 15000;
export const LOAN_PAYMENT = 3000;
export const OPENING_CASH = 50000;

const ROWS = [2, 3, 4, 5, 6, 7];
const MCOLS = ["C", "D", "E", "F", "G", "H"]; // months Jan-Jun as columns (hiring/cashflow)

const REVENUE = [42000, 45500, 43800, 49200, 52100, 56800];
const COGS = [16800, 18200, 17520, 19680, 20840, 22720];
const MARKETING = [6000, 6500, 5800, 7200, 7500, 8100];
const OTHER = [1800, 1750, 1900, 2050, 1990, 2100];

// Hiring: cost per head per month, and headcount by month Jan-Jun.
const SALARIES = [1000, 800, 500];
const HEADCOUNT: number[][] = [
  [6, 6, 7, 7, 8, 8], // Engineer
  [3, 3, 4, 4, 5, 5], // Sales
  [2, 2, 2, 3, 3, 4], // Ops
];
const ROLE_NAMES = ["Engineer", "Sales", "Ops"];

// Budget payroll is defined BY the hiring table (row 6), so the seed stays coherent.
export const SEED_PAYROLL: number[] = MCOLS.map(
  (_col, i) => HEADCOUNT[0][i] * SALARIES[0] + HEADCOUNT[1][i] * SALARIES[1] + HEADCOUNT[2][i] * SALARIES[2],
);

export function computeProfit(
  revenue: number,
  costsArray: number[],
  taxRate: number = TAX_RATE
): number {
  const costs = costsArray.reduce((sum, cost) => sum + (cost || 0), 0);
  return Math.round((revenue - costs) * (1 - taxRate));
}

function buildBudget(): Sheet {
  const sheet: Sheet = {
    A1: "Item",
    B1: "Revenue",
    C1: "COGS",
    D1: "Marketing",
    E1: "Payroll",
    F1: "Other",
    G1: "Profit",
    H1: "Notes",
  };
  const totals = { B: 0, C: 0, D: 0, E: 0, F: 0, G: 0 };
  let bestMonth: string = MONTHS[0];
  let bestProfit = -Infinity;
  MONTHS.forEach((month, index) => {
    const row = index + 2;
    const profit = computeProfit(REVENUE[index], [
      COGS[index],
      MARKETING[index],
      SEED_PAYROLL[index],
      OTHER[index],
    ]);
    sheet[`A${row}`] = month;
    sheet[`B${row}`] = REVENUE[index];
    sheet[`C${row}`] = COGS[index];
    sheet[`D${row}`] = MARKETING[index];
    sheet[`E${row}`] = SEED_PAYROLL[index];
    sheet[`F${row}`] = OTHER[index];
    sheet[`G${row}`] = profit;
    sheet[`H${row}`] = "";
    totals.B += REVENUE[index];
    totals.C += COGS[index];
    totals.D += MARKETING[index];
    totals.E += SEED_PAYROLL[index];
    totals.F += OTHER[index];
    totals.G += profit;
    if (profit > bestProfit) {
      bestProfit = profit;
      bestMonth = month;
    }
  });
  sheet.A8 = "Total";
  sheet.B8 = totals.B;
  sheet.C8 = totals.C;
  sheet.D8 = totals.D;
  sheet.E8 = totals.E;
  sheet.F8 = totals.F;
  sheet.G8 = totals.G;
  sheet.A9 = "Tax rate";
  sheet.B9 = TAX_RATE;
  sheet.A10 = "Best month";
  sheet.B10 = bestMonth;
  return sheet;
}

function buildHiring(): Sheet {
  const sheet: Sheet = {
    A1: "Role",
    B1: "Cost/mo",
    C1: "Jan",
    D1: "Feb",
    E1: "Mar",
    F1: "Apr",
    G1: "May",
    H1: "Jun",
  };
  ROLE_NAMES.forEach((role, r) => {
    const row = r + 2;
    sheet[`A${row}`] = role;
    sheet[`B${row}`] = SALARIES[r];
    MCOLS.forEach((col, i) => {
      sheet[`${col}${row}`] = HEADCOUNT[r][i];
    });
  });
  sheet.A5 = "Total headcount";
  sheet.A6 = "Total payroll";
  MCOLS.forEach((col, i) => {
    sheet[`${col}5`] = HEADCOUNT[0][i] + HEADCOUNT[1][i] + HEADCOUNT[2][i];
    sheet[`${col}6`] = SEED_PAYROLL[i];
  });
  return sheet;
}

function buildCashflow(budget: Sheet): Sheet {
  const sheet: Sheet = {
    A1: "Item",
    B1: "",
    C1: "Jan",
    D1: "Feb",
    E1: "Mar",
    F1: "Apr",
    G1: "May",
    H1: "Jun",
    A2: "Opening cash",
    A3: "Inflows (revenue)",
    A4: "Outflows (costs)",
    A5: "Loan payment",
    A6: "Closing cash",
    A7: "Reserve check",
    A8: "Min closing cash",
    A9: "Reserve",
    B9: RESERVE,
    A10: "Low months",
  };
  let opening = OPENING_CASH;
  let minClosing = Infinity;
  let lowMonths = 0;
  MCOLS.forEach((col, i) => {
    const row = i + 2;
    const inflow = Number(budget[`B${row}`] ?? 0);
    const outflow =
      Number(budget[`C${row}`] ?? 0) +
      Number(budget[`D${row}`] ?? 0) +
      Number(budget[`E${row}`] ?? 0) +
      Number(budget[`F${row}`] ?? 0);
    const closing = opening + inflow - outflow - LOAN_PAYMENT;
    sheet[`${col}2`] = opening;
    sheet[`${col}3`] = inflow;
    sheet[`${col}4`] = outflow;
    sheet[`${col}5`] = LOAN_PAYMENT;
    sheet[`${col}6`] = closing;
    const ok = closing >= RESERVE;
    sheet[`${col}7`] = ok ? "OK" : "LOW";
    if (!ok) lowMonths += 1;
    if (closing < minClosing) minClosing = closing;
    opening = closing;
  });
  sheet.B8 = minClosing;
  sheet.B10 = lowMonths;
  return sheet;
}

function buildSeedTables(): Tables {
  const budget = buildBudget();
  return {
    budget,
    hiring: buildHiring(),
    cashflow: buildCashflow(budget),
  };
}

export const SEED_TABLES: Tables = buildSeedTables();

/** Back-compat alias (v1 single-sheet seed was the budget table). */
export const SEED_SHEET: Sheet = SEED_TABLES.budget;

function num(value: string | number | undefined): number {
  if (typeof value === "number") return Number.isFinite(value) ? value : 0;
  const parsed = parseFloat(String(value ?? ""));
  return Number.isFinite(parsed) ? parsed : 0;
}

const REVENUE_CHURN = [0.04, 0.05, 0.06, 0.05, 0.04, 0.03];

/** Deterministic downside-plan patches for one agent, from the latest tables. */
export function fallbackPatches(agentId: string, tables: Tables): CellPatch[] {
  const patches: CellPatch[] = [];
  const push = (table: string, ref: string, value: string | number) =>
    patches.push({ table, ref, value });
  const budget = tables.budget ?? {};
  const hiring = tables.hiring ?? {};
  const id = agentId.toLowerCase();

  if (id.includes("revenue")) {
    ROWS.forEach((row, i) => {
      push("budget", `B${row}`, Math.round(num(budget[`B${row}`]) * (1 - REVENUE_CHURN[i])));
    });
    return patches;
  }

  if (id.includes("hiring")) {
    // Freeze headcount at March (col E) level from April (cols F-H), then recompute totals.
    const frozen: number[][] = HEADCOUNT.map((hc, r) =>
      hc.map((v, i) => (i >= 3 ? num(hiring[`E${r + 2}`]) || v : num(hiring[`${MCOLS[i]}${r + 2}`]) || v)),
    );
    frozen.forEach((hc, r) => {
      for (const i of [3, 4, 5]) push("hiring", `${MCOLS[i]}${r + 2}`, hc[i]);
    });
    MCOLS.forEach((_col, i) => {
      push("hiring", `${MCOLS[i]}5`, frozen[0][i] + frozen[1][i] + frozen[2][i]);
      push(
        "hiring",
        `${MCOLS[i]}6`,
        frozen[0][i] * SALARIES[0] + frozen[1][i] * SALARIES[1] + frozen[2][i] * SALARIES[2],
      );
    });
    return patches;
  }

  if (id.includes("costs")) {
    for (const row of ROWS) {
      push("budget", `C${row}`, Math.round(0.4 * num(budget[`B${row}`])));
    }
    // Budget payroll = hiring total payroll (hiring row 6, cols C-H map to budget rows 2-7).
    ROWS.forEach((row, i) => {
      push("budget", `E${row}`, num(hiring[`${MCOLS[i]}6`]));
    });
    for (const row of [5, 6, 7]) {
      push("budget", `F${row}`, Math.round(0.9 * num(budget[`F${row}`])));
    }
    return patches;
  }

  if (id.includes("marketing")) {
    for (const row of ROWS) {
      push("budget", `D${row}`, Math.round(0.12 * num(budget[`B${row}`])));
    }
    return patches;
  }

  if (id.includes("analyst")) {
    // Budget profit (after tax) + totals + best month + margin notes.
    const taxRate = typeof budget.B9 === "number" ? budget.B9 : TAX_RATE;
    const profits: number[] = [];
    for (const row of ROWS) {
      const profit = computeProfit(num(budget[`B${row}`]), [
        num(budget[`C${row}`]),
        num(budget[`D${row}`]),
        num(budget[`E${row}`]),
        num(budget[`F${row}`]),
      ], taxRate);
      profits.push(profit);
      push("budget", `G${row}`, profit);
    }
    push("budget", "G8", profits.reduce((a, b) => a + b, 0));
    for (const col of ["B", "C", "D", "E", "F"]) {
      push("budget", `${col}8`, ROWS.reduce((sum, row) => sum + num(budget[`${col}${row}`]), 0));
    }
    let bestIdx = 0;
    let worstIdx = 0;
    profits.forEach((p, i) => {
      if (p > profits[bestIdx]) bestIdx = i;
      if (p < profits[worstIdx]) worstIdx = i;
    });
    push("budget", "B10", MONTHS[bestIdx]);
    ROWS.forEach((row, i) => {
      const revenue = num(budget[`B${row}`]);
      const margin = revenue !== 0 ? Math.round((profits[i] / revenue) * 100) : 0;
      push(
        "budget",
        `H${row}`,
        i === worstIdx ? `Margin ${margin}% - worst month` : `Margin ${margin}%`,
      );
    });

    // Cashflow derived from the (already patched in earlier phases) budget.
    const cashflow = tables.cashflow ?? {};
    const reserve = typeof cashflow.B9 === "number" ? cashflow.B9 : RESERVE;
    let opening = num(cashflow.C2) || OPENING_CASH;
    let minClosing = Infinity;
    let lowMonths = 0;
    MCOLS.forEach((col, i) => {
      const brow = i + 2;
      const inflow = num(budget[`B${brow}`]);
      const outflow =
        num(budget[`C${brow}`]) +
        num(budget[`D${brow}`]) +
        num(budget[`E${brow}`]) +
        num(budget[`F${brow}`]);
      const loan = num(cashflow[`${col}5`]) || LOAN_PAYMENT;
      const closing = opening + inflow - outflow - loan;
      push("cashflow", `${col}2`, opening);
      push("cashflow", `${col}3`, inflow);
      push("cashflow", `${col}4`, outflow);
      push("cashflow", `${col}5`, loan);
      push("cashflow", `${col}6`, closing);
      const ok = closing >= reserve;
      push("cashflow", `${col}7`, ok ? "OK" : "LOW");
      if (!ok) lowMonths += 1;
      if (closing < minClosing) minClosing = closing;
      opening = closing;
    });
    push("cashflow", "B8", minClosing);
    push("cashflow", "B10", lowMonths);
    return patches;
  }

  return patches;
}
