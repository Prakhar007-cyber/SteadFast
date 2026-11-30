/**
 * tools/lint.ts
 * `steadfast lint [paths...]`: finds workflow files (any file with a function taking a
 * `WorkflowContext` parameter), runs the determinism rules from lintRules.ts on them, and prints
 * `file:line:col  severity  rule  message -> fix`. Exits non-zero when there are errors, so it can
 * run in CI before deploys.
 *
 * Config (optional) in ./steadfast.lint.json: { "allowedModules": ["date-fns"] }
 * Suppressions: `// steadfast-lint-ignore-file` in the first lines of a file, or
 * `// steadfast-lint-ignore-next-line` above a line.
 */
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import path from "node:path";
import ts from "typescript";
import { c } from "../cli/format.ts";
import { checkSourceFile, isWorkflowFile, type Finding } from "./lintRules.ts";

export const DEFAULT_ALLOWED_MODULES = ["steadfast", "zod"];

export interface FileReport {
  file: string;
  status: "checked" | "not-a-workflow" | "ignored";
  findings: Finding[];
}

export interface LintResult {
  files: FileReport[];
  errors: number;
  warnings: number;
}

function collectFiles(target: string): string[] {
  if (!existsSync(target)) throw new Error(`path not found: ${target}`);
  if (statSync(target).isFile()) return [target];
  return readdirSync(target, { withFileTypes: true }).flatMap((entry) => {
    if (entry.name === "node_modules" || entry.name.startsWith(".")) return [];
    const full = path.join(target, entry.name);
    if (entry.isDirectory()) return collectFiles(full);
    return /\.(ts|tsx|mts)$/.test(entry.name) && !entry.name.endsWith(".d.ts") ? [full] : [];
  });
}

function loadAllowedModules(cwd: string, extra: string[] = []): Set<string> {
  const configPath = path.join(cwd, "steadfast.lint.json");
  const fromFile: string[] = existsSync(configPath)
    ? (JSON.parse(readFileSync(configPath, "utf8")).allowedModules ?? [])
    : [];
  return new Set([...DEFAULT_ALLOWED_MODULES, ...fromFile, ...extra]);
}

export function lintSource(fileName: string, text: string, allowed: Set<string>): FileReport {
  if (/steadfast-lint-ignore-file/.test(text.split("\n").slice(0, 5).join("\n")))
    return { file: fileName, status: "ignored", findings: [] };
  const sf = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
  if (!isWorkflowFile(sf)) return { file: fileName, status: "not-a-workflow", findings: [] };
  return { file: fileName, status: "checked", findings: checkSourceFile(sf, allowed) };
}

export function lintPaths(paths: string[], o: { cwd?: string; allowedModules?: string[] } = {}): LintResult {
  const cwd = o.cwd ?? process.cwd();
  const allowed = loadAllowedModules(cwd, o.allowedModules);
  const files = paths
    .flatMap(collectFiles)
    .map((f) => lintSource(path.relative(cwd, f) || f, readFileSync(f, "utf8"), allowed));
  const all = files.flatMap((f) => f.findings);
  return {
    files,
    errors: all.filter((f) => f.severity === "error").length,
    warnings: all.filter((f) => f.severity === "warning").length,
  };
}

export function formatLint(r: LintResult): string {
  const out: string[] = [];
  for (const f of r.files) {
    for (const x of f.findings) {
      const sev = x.severity === "error" ? c.red("error  ") : c.yellow("warning");
      out.push(
        `${c.cyan(`${f.file}:${x.line}:${x.column}`)}  ${sev}  ${c.dim(x.rule)}  ${x.message}\n    ${c.green("fix:")} ${x.fix}`,
      );
    }
  }
  const checked = r.files.filter((f) => f.status === "checked").length;
  const ignored = r.files.filter((f) => f.status === "ignored").length;
  out.push(
    `${checked} workflow file(s) checked, ${r.files.length - checked - ignored} non-workflow file(s) skipped${ignored ? `, ${ignored} ignored by comment` : ""}.`,
    r.errors === 0
      ? c.green(`No determinism errors${r.warnings ? ` (${r.warnings} warning(s))` : ""}.`)
      : c.red(`${r.errors} error(s), ${r.warnings} warning(s).`),
  );
  return out.join("\n");
}
