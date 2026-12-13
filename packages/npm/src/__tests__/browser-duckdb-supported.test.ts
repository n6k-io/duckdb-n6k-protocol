import { afterEach, describe, expect, it } from "bun:test";
import type { DuckDBBundle } from "@duckdb/duckdb-wasm";
import {
  browserDuckDBSupported,
  canRunThreadedDuckDB,
  type PageFeatures,
} from "../create-duckdb";

const threaded: DuckDBBundle = {
  mainModule: "/duckdb/duckdb-threads.wasm",
  mainWorker: "/duckdb/duckdb-browser-threads.worker.js",
  pthreadWorker: "/duckdb/duckdb-browser-threads.pthread.worker.js",
};
const base: DuckDBBundle = {
  mainModule: "/duckdb/duckdb-eh.wasm",
  mainWorker: "/duckdb/duckdb-browser-eh.worker.js",
  pthreadWorker: null,
};

const capable: PageFeatures = {
  worker: true,
  crossOriginIsolated: true,
  sharedArrayBuffer: true,
  wasmThreads: true,
  wasmSIMD: true,
  wasmExceptions: true,
};

describe("canRunThreadedDuckDB", () => {
  it("runs a threaded bundle on a capable page", () => {
    expect(canRunThreadedDuckDB(capable, threaded)).toBe(true);
  });

  it.each(Object.keys(capable) as Array<keyof PageFeatures>)(
    "refuses a page without %s",
    (missing) => {
      expect(
        canRunThreadedDuckDB({ ...capable, [missing]: false }, threaded),
      ).toBe(false);
    },
  );

  it("refuses a bundle without a pthread worker", () => {
    expect(canRunThreadedDuckDB(capable, base)).toBe(false);
  });
});

// The page's globals, as browserDuckDBSupported reads them; Bun's wasm supports threads, SIMD and exceptions.
const saved = {
  Worker: Object.getOwnPropertyDescriptor(globalThis, "Worker"),
  SharedArrayBuffer: Object.getOwnPropertyDescriptor(
    globalThis,
    "SharedArrayBuffer",
  ),
  crossOriginIsolated: Object.getOwnPropertyDescriptor(
    globalThis,
    "crossOriginIsolated",
  ),
};

function page(p: {
  worker: boolean;
  crossOriginIsolated: boolean;
  sharedArrayBuffer: boolean;
}): void {
  for (const [name, keep] of [
    ["Worker", p.worker],
    ["SharedArrayBuffer", p.sharedArrayBuffer],
  ] as const) {
    const original = saved[name];
    if (keep && original) Object.defineProperty(globalThis, name, original);
    else Reflect.deleteProperty(globalThis, name);
  }
  Object.defineProperty(globalThis, "crossOriginIsolated", {
    value: p.crossOriginIsolated,
    configurable: true,
    writable: true,
  });
}

afterEach(() => {
  for (const [name, original] of Object.entries(saved)) {
    if (original) Object.defineProperty(globalThis, name, original);
    else Reflect.deleteProperty(globalThis, name);
  }
});

const full = {
  worker: true,
  crossOriginIsolated: true,
  sharedArrayBuffer: true,
};

describe("browserDuckDBSupported", () => {
  it("refuses a passed threaded bundle on a page that is not cross-origin isolated", async () => {
    page({ ...full, crossOriginIsolated: false });
    expect(await browserDuckDBSupported(threaded)).toBe(false);
  });

  it("refuses a passed threaded bundle without SharedArrayBuffer", async () => {
    page({ ...full, sharedArrayBuffer: false });
    expect(await browserDuckDBSupported(threaded)).toBe(false);
  });

  it("refuses a page without Worker", async () => {
    page({ ...full, worker: false });
    expect(await browserDuckDBSupported(threaded)).toBe(false);
  });

  it("refuses a passed non-threaded bundle on a capable page", async () => {
    page(full);
    expect(await browserDuckDBSupported(base)).toBe(false);
  });

  it("accepts a passed threaded bundle on a capable page", async () => {
    page(full);
    expect(await browserDuckDBSupported(threaded)).toBe(true);
  });

  it("selects the threaded bundle itself on a capable page", async () => {
    page(full);
    expect(await browserDuckDBSupported()).toBe(true);
  });

  it("refuses with no bundle on a page that is not cross-origin isolated", async () => {
    page({ ...full, crossOriginIsolated: false });
    expect(await browserDuckDBSupported()).toBe(false);
  });
});
