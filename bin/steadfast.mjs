#!/usr/bin/env node
// Entry point for `npx steadfast`. Registers the tsx loader so the TypeScript sources run directly
// (no build step), then hands over to the CLI.
import { register } from "tsx/esm/api";

register();
await import("../src/cli/index.ts");
