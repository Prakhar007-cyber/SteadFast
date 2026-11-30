/**
 * cli/format.ts
 * Tiny terminal formatting helpers shared by the CLI and the tools: aligned tables, ANSI colour
 * (switched off when output is not a TTY or NO_COLOR is set), and duration formatting.
 */

const useColor = process.stdout.isTTY && !process.env.NO_COLOR;
const wrap = (code: number) => (s: string) => (useColor ? `\x1b[${code}m${s}\x1b[0m` : s);
export const c = { red: wrap(31), green: wrap(32), yellow: wrap(33), cyan: wrap(36), dim: wrap(2), bold: wrap(1) };

const ANSI = new RegExp(`${String.fromCharCode(27)}\\[[0-9;]*m`, "g"); // ESC [ ... m colour codes
const stripAnsi = (s: string) => s.replace(ANSI, "");

/** Prints rows as an aligned table. Columns are taken from the first row's keys. */
export function table(rows: Array<Record<string, unknown>>): string {
  if (rows.length === 0) return "(none)";
  const cols = Object.keys(rows[0]!);
  const cells = rows.map((r) => cols.map((k) => String(r[k] ?? "")));
  const widths = cols.map((k, i) => Math.max(k.length, ...cells.map((row) => stripAnsi(row[i]!).length)));
  const line = (vals: string[]) => vals.map((v, i) => v + " ".repeat(widths[i]! - stripAnsi(v).length)).join("  ");
  return [c.bold(line(cols)), line(widths.map((w) => "-".repeat(w))), ...cells.map(line)].join("\n");
}

export function ms(n: number): string {
  if (n < 1000) return `${Math.round(n)}ms`;
  if (n < 60_000) return `${(n / 1000).toFixed(1)}s`;
  return `${(n / 60_000).toFixed(1)}min`;
}
