/**
 * tools/lintRules.ts
 * The determinism rules behind `steadfast lint`. Walks a TypeScript AST (from the official
 * compiler API) and reports code that would behave differently on replay than it did the first
 * time: clocks, randomness, timers, network and file I/O, environment reads, non-allowlisted
 * imports, and iteration over Sets/Maps whose contents come from a non-deterministic source.
 * Each finding carries a concrete fix (ctx.now(), ctx.random(), ctx.sleep(), or "use an activity").
 *
 * This is a syntactic check (no type checker), which keeps it fast and simple. It can be fooled
 * by aliasing (const r = Math.random; r()), which is documented as a limitation.
 */
import ts from "typescript";

export type Severity = "error" | "warning";

export interface Finding {
  rule: string;
  severity: Severity;
  line: number;
  column: number;
  message: string;
  fix: string;
}

/** Node built-ins that perform I/O or are non-deterministic. */
const UNSAFE_BUILTINS = new Set([
  "fs",
  "fs/promises",
  "http",
  "https",
  "http2",
  "net",
  "tls",
  "dgram",
  "dns",
  "child_process",
  "os",
  "worker_threads",
  "cluster",
  "readline",
  "perf_hooks",
  "timers",
  "timers/promises",
  "crypto",
  "zlib",
  "process",
]);

const ACTIVITY_FIX = "move this into an activity and call it with ctx.activity(...)";

/** Simple member-call patterns: "Object.member" -> rule. */
const MEMBER_RULES: Record<string, { rule: string; message: string; fix: string }> = {
  "Date.now": { rule: "no-date-now", message: "Date.now() returns a different time on replay", fix: "use ctx.now()" },
  "performance.now": { rule: "no-date-now", message: "performance.now() is a wall clock", fix: "use ctx.now()" },
  "Math.random": {
    rule: "no-math-random",
    message: "Math.random() returns different values on replay",
    fix: "use ctx.random()",
  },
  "crypto.randomUUID": {
    rule: "no-random-id",
    message: "crypto.randomUUID() is random on every replay",
    fix: "derive ids from ctx.random(), or generate them in an activity",
  },
  "crypto.getRandomValues": {
    rule: "no-random-id",
    message: "crypto.getRandomValues() is random on every replay",
    fix: "use ctx.random()",
  },
  "crypto.randomBytes": {
    rule: "no-random-id",
    message: "crypto.randomBytes() is random on every replay",
    fix: "use ctx.random()",
  },
};

const CALL_RULES: Record<string, { rule: string; message: string; fix: string }> = {
  setTimeout: {
    rule: "no-timers",
    message: "setTimeout is an in-memory timer and is lost on a crash",
    fix: "use await ctx.sleep(ms)",
  },
  setInterval: {
    rule: "no-timers",
    message: "setInterval is an in-memory timer and is lost on a crash",
    fix: "use a loop with await ctx.sleep(ms), or a cron schedule",
  },
  setImmediate: {
    rule: "no-timers",
    message: "setImmediate escapes the replay engine",
    fix: "remove it; workflow code should only await ctx calls",
  },
  fetch: { rule: "no-network", message: "fetch() performs network I/O inside the workflow", fix: ACTIVITY_FIX },
  randomUUID: {
    rule: "no-random-id",
    message: "randomUUID() is random on every replay",
    fix: "derive ids from ctx.random(), or generate them in an activity",
  },
};

export function isWorkflowFile(sf: ts.SourceFile): boolean {
  let found = false;
  const visit = (node: ts.Node) => {
    if (found) return;
    if (ts.isParameter(node) && node.type && node.type.getText(sf) === "WorkflowContext") found = true;
    ts.forEachChild(node, visit);
  };
  visit(sf);
  return found;
}

export function checkSourceFile(sf: ts.SourceFile, allowedModules: Set<string>): Finding[] {
  const findings: Finding[] = [];
  const lines = sf.text.split("\n");
  const nondeterministicCollections = new Set<string>();

  const report = (node: ts.Node, rule: string, severity: Severity, message: string, fix: string) => {
    const { line, character } = sf.getLineAndCharacterOfPosition(node.getStart(sf));
    if ((lines[line - 1] ?? "").includes("steadfast-lint-ignore-next-line")) return;
    findings.push({ rule, severity, line: line + 1, column: character + 1, message, fix });
  };

  const checkImport = (spec: string, node: ts.Node) => {
    const bare = spec.replace(/^node:/, "");
    if (UNSAFE_BUILTINS.has(bare) || bare.startsWith("fs/")) {
      const fix =
        bare === "crypto" ? "use ctx.random() for randomness; hashing/ids belong in an activity" : ACTIVITY_FIX;
      report(node, "no-io-import", "error", `Node built-in "${spec}" does I/O or is non-deterministic`, fix);
    } else if (
      !spec.startsWith(".") &&
      !allowedModules.has(spec) &&
      ![...allowedModules].some((m) => spec.startsWith(`${m}/`))
    ) {
      report(
        node,
        "import-not-allowed",
        "error",
        `"${spec}" is not on the workflow import allowlist`,
        `${ACTIVITY_FIX}, or add it to allowedModules in steadfast.lint.json if it is pure`,
      );
    }
  };

  /** Does this expression (anywhere inside it) read a non-deterministic source? */
  const readsNondeterminism = (expr: ts.Node): boolean => {
    let hit = false;
    const visit = (n: ts.Node) => {
      if (hit) return;
      if (ts.isPropertyAccessExpression(n)) {
        const text = n.getText(sf);
        if (MEMBER_RULES[text] || text === "process.env") hit = true;
      }
      if (ts.isCallExpression(n) && ts.isIdentifier(n.expression) && CALL_RULES[n.expression.text]) hit = true;
      if (ts.isNewExpression(n) && n.expression.getText(sf) === "Date" && !n.arguments?.length) hit = true;
      ts.forEachChild(n, visit);
    };
    visit(expr);
    return hit;
  };

  const iterationHazard = (node: ts.Node, name: string) =>
    report(
      node,
      "no-nondeterministic-iteration",
      "warning",
      `iterating "${name}", a Set/Map built from a non-deterministic source; its order can differ on replay`,
      "build it from deterministic data (workflow input or activity results), or sort before iterating",
    );

  const visit = (node: ts.Node) => {
    if (ts.isImportDeclaration(node) && ts.isStringLiteral(node.moduleSpecifier) && !node.importClause?.isTypeOnly) {
      checkImport(node.moduleSpecifier.text, node);
    }
    if (ts.isCallExpression(node)) {
      const arg = node.arguments[0];
      const isRequire = ts.isIdentifier(node.expression) && node.expression.text === "require";
      if ((isRequire || node.expression.kind === ts.SyntaxKind.ImportKeyword) && arg && ts.isStringLiteral(arg))
        checkImport(arg.text, node);
      if (ts.isIdentifier(node.expression) && CALL_RULES[node.expression.text]) {
        const r = CALL_RULES[node.expression.text]!;
        report(node, r.rule, "error", r.message, r.fix);
      }
      // collection.forEach(...) / Array.from(collection)
      const callee = node.expression;
      if (
        ts.isPropertyAccessExpression(callee) &&
        ts.isIdentifier(callee.expression) &&
        nondeterministicCollections.has(callee.expression.text) &&
        ["forEach", "keys", "values", "entries"].includes(callee.name.text)
      ) {
        iterationHazard(node, callee.expression.text);
      }
      if (
        callee.getText(sf) === "Array.from" &&
        arg &&
        ts.isIdentifier(arg) &&
        nondeterministicCollections.has(arg.text)
      )
        iterationHazard(node, arg.text);
    }
    if (ts.isPropertyAccessExpression(node)) {
      const text = node.getText(sf);
      const r = MEMBER_RULES[text];
      if (r) report(node, r.rule, "error", r.message, r.fix);
      if (text === "process.env")
        report(
          node,
          "no-process-env",
          "error",
          "process.env can differ between the worker that started a run and the one replaying it",
          "pass configuration in the workflow input, or read it inside an activity",
        );
    }
    if (ts.isNewExpression(node)) {
      const ctor = node.expression.getText(sf);
      if (ctor === "Date" && !node.arguments?.length)
        report(node, "no-new-date", "error", "new Date() reads the wall clock", "use new Date(ctx.now())");
      if (ctor === "XMLHttpRequest" || ctor === "WebSocket")
        report(node, "no-network", "error", `${ctor} performs network I/O inside the workflow`, ACTIVITY_FIX);
    }
    if (
      ts.isVariableDeclaration(node) &&
      ts.isIdentifier(node.name) &&
      node.initializer &&
      ts.isNewExpression(node.initializer)
    ) {
      const ctor = node.initializer.expression.getText(sf);
      if ((ctor === "Set" || ctor === "Map") && node.initializer.arguments?.some(readsNondeterminism))
        nondeterministicCollections.add(node.name.text);
    }
    if (
      ts.isForOfStatement(node) &&
      ts.isIdentifier(node.expression) &&
      nondeterministicCollections.has(node.expression.text)
    )
      iterationHazard(node.expression, node.expression.text);
    if (
      ts.isSpreadElement(node) &&
      ts.isIdentifier(node.expression) &&
      nondeterministicCollections.has(node.expression.text)
    )
      iterationHazard(node, node.expression.text);
    ts.forEachChild(node, visit);
  };
  visit(sf);
  return findings.sort((a, b) => a.line - b.line || a.column - b.column);
}
