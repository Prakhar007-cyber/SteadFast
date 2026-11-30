/**
 * cli/tools.ts
 * Dispatches the four developer tools (verify, lint, check-compat, explain). Each tool lives in
 * src/tools and returns a process exit code, so the tools are CI-friendly.
 */
import type { CliOptions } from "./index.ts";

export async function runTool(name: string, args: string[], opts: CliOptions): Promise<number> {
  switch (name) {
    default:
      console.error(`tool "${name}" is not built yet (args: ${args.join(" ")}, json: ${String(opts.json)})`);
      return 2;
  }
}
