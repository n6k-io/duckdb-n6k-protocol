import { afterEach, describe, expect, it } from "bun:test";
import { describeServer, N6K_URL, SERVER } from "../../__tests__/_server-gate";
import { pushInvalidate } from "../../__tests__/conftest/server";
import type { ConnectionLike } from "../../connection-shape";
import {
  openBrowserOrComputeDuckDB,
  openWith,
  type OpenedDuckDB,
} from "../open-browser-or-compute-duckdb";
import type { Compute, Source } from "../types";
import { FakeN6kServer, until } from "./fake-n6k-server";

let fake: FakeN6kServer | undefined;
let opened: OpenedDuckDB | undefined;

afterEach(async () => {
  await opened?.dispose();
  opened = undefined;
  fake?.stop();
  fake = undefined;
});

const up: Source = { alias: "up", url: "n6k://u:1", catalog: "db" };
const compute: Compute = { url: "ws://localhost:1", catalog: "cmp" };

describe("openBrowserOrComputeDuckDB input checks", () => {
  it.each([
    [
      "a repeated alias",
      [up, { ...up, url: "n6k://v:1" }],
      "n6k: sources[1].alias 'up' is used twice",
    ],
    [
      "a bad url",
      [{ ...up, url: "ftp://u" }],
      "n6k: invalid URL 'ftp://u': unknown scheme",
    ],
    [
      "two tokens for one server",
      [
        { ...up, token: "a" },
        { alias: "b", url: "ws://u:1", catalog: "x", token: "b" },
      ],
      "n6k: sources[1] (b) and sources[0] (up) name the same server n6k://u:1 with different tokens",
    ],
  ])("rejects %s before starting anything", async (_name, sources, message) => {
    await expect(
      openWith({ sources, compute }, async () => {
        throw new Error("must not detect features");
      }),
    ).rejects.toThrow(message);
  });

  it("rejects a bad compute url", async () => {
    await expect(
      openWith(
        { sources: [up], compute: { url: "ftp://c", catalog: "c" } },
        async () => false,
      ),
    ).rejects.toThrow("n6k: invalid URL 'ftp://c': unknown scheme");
  });
});

describe("openBrowserOrComputeDuckDB backend choice", () => {
  it("uses compute when the browser lacks the features", async () => {
    fake = new FakeN6kServer();
    opened = await openWith(
      { sources: [up], compute: { url: fake.url, catalog: "cmp" } },
      async () => false,
    );
    expect(opened.path).toBe("compute");
    expect(fake.connections).toBe(1);
  });

  it("detects no browser support under bun", async () => {
    fake = new FakeN6kServer();
    opened = await openBrowserOrComputeDuckDB({
      sources: [up],
      compute: { url: fake.url, catalog: "cmp" },
    });
    expect(opened.path).toBe("compute");
  });

  it("surfaces a browser boot error and never falls back", async () => {
    fake = new FakeN6kServer();
    await expect(
      openWith(
        { sources: [up], compute: { url: fake.url, catalog: "cmp" } },
        async () => true,
      ),
    ).rejects.toThrow("n6k requires the threaded (coi) duckdb-wasm bundle");
    expect(fake.connections).toBe(0);
  });

  it("throws when the compute server is down", async () => {
    await expect(
      openWith({ sources: [up], compute }, async () => false),
    ).rejects.toThrow("n6k compute:");
  });
});

async function rows(conn: ConnectionLike, sql: string): Promise<unknown[]> {
  const result = await conn.query(sql);
  return result.toArray().map((r) => r.toJSON());
}

describeServer(
  "openBrowserOrComputeDuckDB on compute, against the test server",
  () => {
    const suffix = `${Date.now()}`;
    const source: Source = {
      alias: "up",
      url: N6K_URL,
      catalog: `src${suffix}`,
    };
    const realCompute = (): Compute => ({
      url: SERVER,
      catalog: `cmp${suffix}`,
    });

    async function open(sources: Source[] = [source]): Promise<OpenedDuckDB> {
      opened = await openWith(
        { sources, compute: realCompute() },
        async () => false,
      );
      return opened;
    }

    it("queries an attached source", async () => {
      const db = await open();
      const conn = await db.connect();
      expect(
        await rows(conn, "SELECT count(*)::INTEGER AS n FROM up.main.users"),
      ).toEqual([{ n: expect.any(Number) }]);
    });

    it("streams batches with send", async () => {
      const db = await open();
      const conn = await db.connect();
      let total = 0;
      let batches = 0;
      for await (const batch of await conn.send!(
        "SELECT * FROM range(300000)",
      )) {
        total += batch.numRows;
        batches++;
      }
      expect(total).toBe(300_000);
      expect(batches).toBeGreaterThan(1);
    });

    it("cancels a running query when the lease closes, and stays usable", async () => {
      const db = await open();
      const conn = await db.connect();
      const reader = await conn.send!("SELECT * FROM range(1000000000)");
      for await (const batch of reader) {
        expect(batch.numRows).toBeGreaterThan(0);
        break;
      }
      await conn.close();
      const next = await db.connect();
      expect(await rows(next, "SELECT 42 AS x")).toEqual([{ x: 42 }]);
    });

    it("reports a source that fails to attach against its alias", async () => {
      const db = await open([
        source,
        { alias: "gone", url: "n6k://localhost:1", catalog: "x" },
      ]);
      const snapshot = db.metadataFns.catalogs.getSnapshot();
      expect(snapshot.up).toEqual({ version: "0" });
      expect(snapshot.gone?.error).toBeString();
    });

    it("bumps the alias when its upstream invalidates the catalog", async () => {
      const db = await open();
      const conn = await db.connect();
      await rows(conn, "SELECT count(*) FROM up.main.users");
      expect(await pushInvalidate(source.catalog, "main")).toBeGreaterThan(0);
      await until(
        () => db.metadataFns.catalogs.getSnapshot().up?.version === "1",
        "the alias to bump",
        5000,
      );
    });
  },
);
