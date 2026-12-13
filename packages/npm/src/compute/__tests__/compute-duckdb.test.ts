import { afterEach, describe, expect, it } from "bun:test";
import { Table, tableFromArrays } from "apache-arrow";
import { FT, OP } from "../../protocol-generated";
import type { FrameHeader } from "../../ws-framing";
import { createComputeDuckDB } from "../compute-duckdb";
import { ComputeSession } from "../compute-session";
import {
  FakeN6kServer,
  ipcMessages,
  streamTable,
  until,
  type FakeOptions,
  type ReqHandler,
} from "./fake-n6k-server";

let fake: FakeN6kServer;
let session: ComputeSession | undefined;

async function start(opts: FakeOptions = {}) {
  fake = new FakeN6kServer(opts);
  session = new ComputeSession({ url: fake.url, catalog: "cmp" }, [
    { alias: "up", url: "n6k://u:1", catalog: "db" },
  ]);
  await session.open();
  return createComputeDuckDB(session, ["up"]);
}

afterEach(async () => {
  await session?.dispose();
  session = undefined;
  fake?.stop();
});

const oneRow = (x: number) => tableFromArrays({ x: Int32Array.from([x]) });

// Five batches of one row each.
function fiveBatches(): Table {
  return new Table([1, 2, 3, 4, 5].flatMap((x) => oneRow(x).batches));
}

const ids = (frames: FrameHeader[]) => frames.map((f) => f.id);

// Sends a chunk only while the client has credit left: the stream stalls unless CREDIT arrives.
function creditPaced(table: Table, credits: number): ReqHandler {
  return (req, reply) => {
    const [schema, ...rest] = ipcMessages(table);
    const eos = rest.pop()!;
    const id = req.id;
    const ns = req.ns;
    reply.send({ t: FT.RESP_SCHEMA, id, ns }, schema);
    let sent = 0;
    const granted = () =>
      fake
        .sentOf(FT.CREDIT)
        .filter((c) => c.id === id)
        .reduce((n, c) => n + Number(c.n), 0);
    const pump = () => {
      while (sent < rest.length && sent < credits + granted()) {
        reply.send({ t: FT.RESP_CHUNK, id, ns, arrow: true }, rest[sent++]);
      }
      if (sent < rest.length) return void setTimeout(pump, 2);
      reply.send({ t: FT.RESP_CHUNK, id, ns, arrow: true }, eos);
      reply.end();
    };
    pump();
  };
}

const rowsOf = (result: { toArray(): Array<{ toJSON(): unknown }> }) =>
  result.toArray().map((r) => r.toJSON());

describe("compute send", () => {
  it("streams one batch per chunk and keeps granting credit", async () => {
    const db = await start({ defaultBatchCredits: 2 });
    fake.handlers[OP.QUERY] = creditPaced(fiveBatches(), 2);
    const conn = await db.connect();
    const reader = await conn.send!("SELECT x");
    const seen: unknown[] = [];
    for await (const batch of reader) seen.push(...rowsOf(batch));
    expect(seen).toEqual([1, 2, 3, 4, 5].map((x) => ({ x })));
  });

  it("grants no credit for the end-of-stream chunk", async () => {
    const db = await start();
    fake.handlers[OP.QUERY] = streamTable(fiveBatches());
    const conn = await db.connect();
    for await (const _ of await conn.send!("SELECT x")) void _;
    const total = () =>
      fake.sentOf(FT.CREDIT).reduce((n, c) => n + Number(c.n), 0);
    await until(() => total() === 5, "five credits");
    await Bun.sleep(30);
    expect(total()).toBe(5);
  });

  it("decodes a schema folded into the first chunk", async () => {
    const db = await start();
    fake.handlers[OP.QUERY] = streamTable(fiveBatches(), true);
    const conn = await db.connect();
    expect(rowsOf(await conn.query("SELECT x"))).toHaveLength(5);
  });

  it("throws a mid-stream ERR from the iterator", async () => {
    const db = await start();
    fake.handlers[OP.QUERY] = (req, reply) => {
      const [schema, first] = ipcMessages(fiveBatches());
      reply.send({ t: FT.RESP_SCHEMA, id: req.id, ns: req.ns }, schema);
      reply.send(
        { t: FT.RESP_CHUNK, id: req.id, ns: req.ns, arrow: true },
        first,
      );
      reply.err("boom");
    };
    const conn = await db.connect();
    await expect(conn.query("SELECT x")).rejects.toThrow(
      "n6k compute: InvalidInputException: boom",
    );
  });

  it("sends CANCEL on cancel() and on the lease's close()", async () => {
    const db = await start();
    fake.handlers[OP.QUERY] = (req, reply) => {
      const [schema] = ipcMessages(fiveBatches());
      reply.send({ t: FT.RESP_SCHEMA, id: req.id, ns: req.ns }, schema);
    };
    const conn = await db.connect();
    const first = await conn.send!("SELECT 1");
    await first.cancel!();
    const second = await conn.send!("SELECT 2");
    await conn.close();
    await until(() => fake.sentOf(FT.CANCEL).length === 2, "two CANCELs");
    expect(ids(fake.sentOf(FT.CANCEL))).toEqual(
      ids(fake.sentOf(FT.REQ)).slice(-2),
    );
    void second;
  });

  it("refuses a closed lease", async () => {
    const db = await start();
    const conn = await db.connect();
    await conn.close();
    await expect(conn.query("SELECT 1")).rejects.toThrow(
      "n6k compute: the connection is closed",
    );
  });
});

describe("compute leases", () => {
  it("fails useUnsafe fast", async () => {
    const db = await start();
    const conn = await db.connect();
    expect(() => conn.useUnsafe!(() => 1)).toThrow(
      "n6k: useUnsafe needs the in-browser backend; this instance runs on compute",
    );
  });

  it("reports catalog errors and versions", async () => {
    fake = new FakeN6kServer();
    fake.execError = (sql) => (sql.includes(" AS bad ") ? "nope" : undefined);
    session = new ComputeSession({ url: fake.url, catalog: "cmp" }, [
      { alias: "up", url: "n6k://u:1", catalog: "db" },
      { alias: "bad", url: "n6k://b:1", catalog: "db" },
    ]);
    await session.open();
    const { catalogs } = createComputeDuckDB(session, [
      "up",
      "bad",
    ]).metadataFns;
    expect(catalogs.getSnapshot()).toEqual({
      up: { version: "0" },
      bad: { version: "0", error: "n6k compute: InvalidInputException: nope" },
    });
    fake.push({
      t: FT.PUSH,
      op: OP.CATALOG_INVALIDATED,
      ns: 1,
      catalog: "up",
      schemas: ["main"],
    });
    await until(() => catalogs.getSnapshot().up?.version === "1", "a bump");
  });
});
