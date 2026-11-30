/**
 * cli/registry.ts
 * Loads the workflows/activities the CLI should use: the built-in samples, or any module passed
 * with --workflows that exports { workflows, activities? }. This is how `check-compat` replays
 * history against *new* code before it is deployed.
 */
import path from "node:path";
import { pathToFileURL } from "node:url";
import type { Registry } from "../core/types.ts";

export async function loadRegistry(modulePath?: string): Promise<Registry> {
  const builtIn = await import("../workflows/index.ts");
  if (!modulePath) return { workflows: builtIn.workflows, activities: builtIn.activities };
  const mod = await import(pathToFileURL(path.resolve(modulePath)).href);
  if (!mod.workflows) throw new Error(`${modulePath} must export "workflows"`);
  return { workflows: mod.workflows, activities: mod.activities ?? builtIn.activities };
}
