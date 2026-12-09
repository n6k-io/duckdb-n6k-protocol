import { defineConfig } from "tsdown";

export default defineConfig({
  entry: [
    "src/**/*.ts",
    "!src/**/*.test.ts",
    "!src/**/__tests__/**",
    "!src/glue/*-entry.ts",
  ],
  outDir: "dist",
  format: "esm",
  platform: "neutral",
  dts: true,
  unbundle: true,
  deps: { neverBundle: true },
});
