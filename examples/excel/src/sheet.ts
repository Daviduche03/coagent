export type SheetState = Record<string, string | number>;
export type TablesState = Record<string, SheetState>;

export const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun"];

const TAX_RATE = 0.21;
const RESERVE = 15000;
const LOAN_PAYMENT = 3000;
const OPENING_CASH = 50000;
const MCOLS = ["C", "D", "E", "F", "G", "H"];

const REVENUE = [42000, 45500, 43800, 49200, 52100, 56800];
const COGS = [16800, 18200, 17520, 19680, 20840, 22720];
const MARKETING = [6000, 6500, 5800, 7200, 7500, 8100];
const OTHER = [1800, 1750, 1900, 2050, 1990, 2100];

const SALARIES = [1000, 800, 500];
const HEADCOUNT: number[][] = [
  [6, 6, 7, 7, 8, 8],
  [3, 3, 4, 4, 5, 5],
  [2, 2, 2, 3, 3, 4],
];
const ROLE_NAMES = ["Engineer", "Sales", "Ops"];

// Budget payroll is defined by the hiring table (keeps the seed coherent).
const SEED_PAYROLL: number[] = MCOLS.map(
  (_c, i) => HEADCOUNT[0][i] * SALARIES[0] + HEADCOUNT[1][i] * SALARIES[1] + HEADCOUNT[2][i] * SALARIES[2],
);

function buildBudget(): SheetState {
  const sheet: SheetState = {
    A1: "Item",
    B1: "Revenue",
    C1: "COGS",
    D1: "Marketing",
    E1: "Payroll",
    F1: "Other",
    G1: "Profit",
    H1: "Notes",
  };
  const profit: number[] = [];
  MONTHS.forEach((month, i) => {
    const row = i + 2;
    sheet[`A${row}`] = month;
    sheet[`B${row}`] = REVENUE[i];
    sheet[`C${row}`] = COGS[i];
    sheet[`D${row}`] = MARKETING[i];
    sheet[`E${row}`] = SEED_PAYROLL[i];
    sheet[`F${row}`] = OTHER[i];
    const g = Math.round(
      (REVENUE[i] - COGS[i] - MARKETING[i] - SEED_PAYROLL[i] - OTHER[i]) * (1 - TAX_RATE),
    );
    profit[i] = g;
    sheet[`G${row}`] = g;
    sheet[`H${row}`] = "";
  });
  const sum = (arr: number[]) => arr.reduce((a, b) => a + b, 0);
  sheet.A8 = "Total";
  sheet.B8 = sum(REVENUE);
  sheet.C8 = sum(COGS);
  sheet.D8 = sum(MARKETING);
  sheet.E8 = sum(SEED_PAYROLL);
  sheet.F8 = sum(OTHER);
  sheet.G8 = sum(profit);
  sheet.A9 = "Tax rate";
  sheet.B9 = TAX_RATE;
  sheet.A10 = "Best month";
  let bestIndex = 0;
  profit.forEach((g, i) => {
    if (g > profit[bestIndex]) bestIndex = i;
  });
  sheet.B10 = MONTHS[bestIndex];
  return sheet;
}

function buildHiring(): SheetState {
  const sheet: SheetState = {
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

function buildCashflow(budget: SheetState): SheetState {
  const sheet: SheetState = {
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

function buildSeedTables(): TablesState {
  const budget = buildBudget();
  return { budget, hiring: buildHiring(), cashflow: buildCashflow(budget) };
}

export const SEED_TABLES: TablesState = buildSeedTables();

/** Back-compat alias (v1 single-sheet seed was the budget table). */
export const SEED_SHEET: SheetState = SEED_TABLES.budget;

export const TABLE_ORDER = ["budget", "hiring", "cashflow"] as const;

export function scopeForCell(table: string, ref: string): string {
  const col = ref.charAt(0).toUpperCase();
  if (table === "hiring") return "tables/hiring/payroll";
  if (table === "cashflow") return "tables/cashflow/plan";
  // budget
  switch (col) {
    case "B":
      return "tables/budget/revenue";
    case "C":
    case "E":
    case "F":
      return "tables/budget/costs";
    case "D":
      return "tables/budget/marketing";
    case "G":
      return "tables/budget/profit";
    default:
      return "tables/budget/summary";
  }
}

/** Display string for a cell: numbers with toLocaleString; budget B9 tax rate as a percent. */
export function formatCell(
  table: string,
  ref: string,
  value: string | number | undefined,
): string {
  if (value === undefined || value === null) return "";
  if (typeof value === "number") {
    if (table === "budget" && ref.toUpperCase() === "B9") {
      return `${Math.round(value * 100)}%`;
    }
    return value.toLocaleString("en-US");
  }
  return String(value);
}
