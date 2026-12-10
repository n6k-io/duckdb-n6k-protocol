import { describe, it, expect } from "bun:test";
import path from "node:path";

// SSR bundles (esm, platform node) evaluate every top-level import; duckdb-wasm's
// node build `require`s node builtins, which crashes in an ESM bundle under node.
describe("@n6k.io/db entry", () => {
  it("does not import @duckdb/duckdb-wasm at module load", async () => {
    const out = await Bun.build({
      entrypoints: [path.join(import.meta.dir, "../index.ts")],
      target: "node",
      format: "esm",
      external: ["@duckdb/duckdb-wasm"],
    });
    expect(out.success).toBe(true);
    const text = await out.outputs[0].text();

    expect(text).not.toMatch(/from\s*["']@duckdb\/duckdb-wasm["']/);
    expect(text).toMatch(/import\(\s*["']@duckdb\/duckdb-wasm["']\s*\)/);
  });
});
