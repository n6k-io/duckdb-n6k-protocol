import { afterEach, describe, expect, it } from "bun:test";
import {
  type Data,
  Field,
  FixedSizeBinary,
  Int8,
  List,
  makeData,
  RecordBatch,
  Schema,
  Struct,
  Table,
  tableFromArrays,
  Type,
} from "apache-arrow";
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
      cmp: { version: "0" },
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

const opaque = (typeName: string) =>
  new Map([
    ["ARROW:extension:name", "arrow.opaque"],
    [
      "ARROW:extension:metadata",
      `{"type_name":"${typeName}","vendor_name":"DuckDB"}`,
    ],
  ]);

const canonical = (name: string) =>
  new Map([
    ["ARROW:extension:name", name],
    ["ARROW:extension:metadata", ""],
  ]);

// 16-byte little-endian two's complement, DuckDB's hugeint layout.
function hugeints(values: bigint[]): Uint8Array {
  const bytes = new Uint8Array(16 * values.length);
  const view = new DataView(bytes.buffer);
  for (const [i, v] of values.entries()) {
    view.setBigUint64(i * 16, BigInt.asUintN(64, v), true);
    view.setBigInt64(i * 16 + 8, v >> 64n, true);
  }
  return bytes;
}

function validity(valid: boolean[]): Uint8Array {
  const bits = new Uint8Array(Math.ceil(valid.length / 8));
  for (const [i, v] of valid.entries()) {
    if (v) bits[i >> 3]! |= 1 << (i & 7);
  }
  return bits;
}

function oneColumn(field: Field, data: Data): Table {
  const schema = new Schema([field]);
  return new Table(
    schema,
    new RecordBatch(
      schema,
      makeData({
        type: new Struct([field]),
        length: data.length,
        nullCount: 0,
        children: [data],
      }),
    ),
  );
}

async function queryColumn(table: Table) {
  const db = await start();
  fake.handlers[OP.QUERY] = streamTable(table);
  const conn = await db.connect();
  const result = await conn.query("SELECT x");
  return {
    type: result.schema.fields[0]!.type,
    values: result.toArray().map((r) => r.toJSON().x),
  };
}

describe("compute DuckDB lossless types", () => {
  it("decodes hugeint as Decimal(38,0)", async () => {
    const type = new FixedSizeBinary(16);
    const field = new Field("x", type, true, opaque("hugeint"));
    const data = makeData({
      type,
      length: 3,
      nullCount: 1,
      nullBitmap: validity([true, true, false]),
      data: hugeints([1006n, -(2n ** 100n), 0n]),
    });
    const { type: out, values } = await queryColumn(oneColumn(field, data));
    expect(out.typeId).toBe(Type.Decimal);
    expect(out.scale).toBe(0);
    expect(values.map((v) => (v === null ? null : String(v)))).toEqual([
      "1006",
      String(-(2n ** 100n)),
      null,
    ]);
  });

  it("decodes uhugeint as Decimal(38,0)", async () => {
    const type = new FixedSizeBinary(16);
    const field = new Field("x", type, true, opaque("uhugeint"));
    const data = makeData({ type, length: 1, data: hugeints([7n]) });
    const { type: out, values } = await queryColumn(oneColumn(field, data));
    expect(out.typeId).toBe(Type.Decimal);
    expect(values.map(String)).toEqual(["7"]);
  });

  it("decodes arrow.uuid as a string", async () => {
    const type = new FixedSizeBinary(16);
    const field = new Field("x", type, true, canonical("arrow.uuid"));
    const bytes = Uint8Array.from(
      "550e8400e29b41d4a716446655440000"
        .match(/../g)!
        .map((h) => Number.parseInt(h, 16)),
    );
    const data = makeData({
      type,
      length: 2,
      nullCount: 1,
      nullBitmap: validity([true, false]),
      data: Uint8Array.from([...bytes, ...new Uint8Array(16)]),
    });
    const { type: out, values } = await queryColumn(oneColumn(field, data));
    expect(out.typeId).toBe(Type.Utf8);
    expect(values).toEqual(["550e8400-e29b-41d4-a716-446655440000", null]);
  });

  it("decodes arrow.bool8 as booleans", async () => {
    const type = new Int8();
    const field = new Field("x", type, true, canonical("arrow.bool8"));
    const data = makeData({
      type,
      length: 3,
      nullCount: 1,
      nullBitmap: validity([true, true, false]),
      data: Int8Array.from([1, 0, 0]),
    });
    const { type: out, values } = await queryColumn(oneColumn(field, data));
    expect(out.typeId).toBe(Type.Bool);
    expect(values).toEqual([true, false, null]);
  });

  it("decodes time_tz as time of day in microseconds", async () => {
    const type = new FixedSizeBinary(8);
    const field = new Field("x", type, true, opaque("time_tz"));
    const micros = 45_296_000_000n;
    const bits = (micros << 24n) | BigInt(16 * 60 * 60 - 1 - 3600);
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setBigUint64(0, bits, true);
    const data = makeData({ type, length: 1, data: bytes });
    const { type: out, values } = await queryColumn(oneColumn(field, data));
    expect(out.typeId).toBe(Type.Time);
    expect(values.map(Number)).toEqual([Number(micros)]);
  });

  it("decodes hugeint inside a list and a struct", async () => {
    const leafType = new FixedSizeBinary(16);
    const leaf = new Field("item", leafType, true, opaque("hugeint"));
    const leafData = makeData({
      type: leafType,
      length: 2,
      data: hugeints([5n, 6n]),
    });
    const listType = new List(leaf);
    const listField = new Field("l", listType, true);
    const listData = makeData({
      type: listType,
      length: 1,
      valueOffsets: Int32Array.from([0, 2]),
      child: leafData,
    });
    const structType = new Struct([listField]);
    const field = new Field("x", structType, true);
    const data = makeData({
      type: structType,
      length: 1,
      children: [listData],
    });
    const { values } = await queryColumn(oneColumn(field, data));
    const row = values[0] as { l: unknown[] };
    expect(Array.from(row.l, String)).toEqual(["5", "6"]);
  });

  it("passes plain columns through unchanged", async () => {
    const { type, values } = await queryColumn(oneRow(42));
    expect(type.typeId).toBe(Type.Int);
    expect(values).toEqual([42]);
  });
});
