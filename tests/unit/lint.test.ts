// Feature B: `steadfast lint`. The bad sample marks every expected finding with "// <- rule-id";
// the test derives its expectations from those markers, so sample and test cannot drift apart.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { DEFAULT_ALLOWED_MODULES, formatLint, lintPaths, lintSource } from "../../src/tools/lint.ts";

const allowed = new Set(DEFAULT_ALLOWED_MODULES);

describe("lint", () => {
  it("reports exactly the marked violations in badLintSamples.ts, each with a fix", () => {
    const text = readFileSync("lint-samples/badLintSamples.ts", "utf8");
    const expected = text
      .split("\n")
      .flatMap((line, i) => [...line.matchAll(/<- ([a-z-]+)/g)].map((m) => `${i + 1}:${m[1]}`))
      .sort();
    const report = lintSource("badLintSamples.ts", text, allowed);
    expect(report.status).toBe("checked");
    expect(report.findings.map((f) => `${f.line}:${f.rule}`).sort()).toEqual(expected);
    expect(report.findings.every((f) => f.fix.length > 0)).toBe(true);
    const random = report.findings.find((f) => f.rule === "no-math-random")!;
    expect(random.fix).toBe("use ctx.random()");
  });

  it("finds nothing in a deterministic workflow", () => {
    expect(lintSource("good.ts", readFileSync("lint-samples/goodWorkflow.ts", "utf8"), allowed).findings).toEqual([]);
  });

  it("passes the project's own workflows (the deliberately broken one is ignored by comment)", () => {
    const result = lintPaths(["src/workflows"]);
    expect(result.errors).toBe(0);
    expect(result.files.find((f) => f.file.includes("nondeterministic"))!.status).toBe("ignored");
    expect(result.files.filter((f) => f.status === "checked").length).toBeGreaterThanOrEqual(3);
  });

  it("skips files that contain no workflow", () => {
    expect(lintSource("util.ts", "export const now = () => Date.now();", allowed).status).toBe("not-a-workflow");
  });

  it("allows extra modules from config", () => {
    const src = 'import { format } from "date-fns";\nexport async function wf(ctx: WorkflowContext) { return format; }';
    expect(lintSource("a.ts", src, allowed).findings.map((f) => f.rule)).toEqual(["import-not-allowed"]);
    expect(lintSource("a.ts", src, new Set([...allowed, "date-fns"])).findings).toEqual([]);
  });

  it("counts errors for the CI exit code and prints file:line locations", () => {
    const result = lintPaths(["lint-samples"]);
    expect(result.errors).toBeGreaterThan(10);
    expect(result.warnings).toBe(2);
    expect(formatLint(result)).toMatch(/badLintSamples\.ts:\d+:\d+/);
  });
});
