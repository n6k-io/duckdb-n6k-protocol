import { afterAll, beforeAll, expect, it } from "bun:test";
import { Type } from "apache-arrow";
import { describeServer, HOST, N6K_URL } from "../../__tests__/_server-gate";
import { createComputeDuckDB } from "../compute-duckdb";
import { ComputeSession } from "../compute-session";

async function one(session: ComputeSession, sql: string) {
  const conn = await createComputeDuckDB(session, []).connect();
  try {
    const result = await conn.query(sql);
    return {
      field: result.schema.fields[0]!,
      values: result.toArray().map((r) => Object.values(r.toJSON())[0]),
    };
  } finally {
    await conn.close();
  }
}

describeServer("compute path against a server with no catalogs", () => {
  it("runs SELECT 1 and range()", async () => {
    const session = new ComputeSession({ url: N6K_URL }, [], {
      connect: () => new WebSocket(`ws://${HOST}/tuned/ws?catalogs=`),
    });
    try {
      const literal = await one(session, "SELECT 1");
      expect(literal.values).toEqual([1]);
      const range = await one(session, "SELECT * FROM range(3)");
      expect(range.values.map(Number)).toEqual([0, 1, 2]);
    } finally {
      await session.dispose();
    }
  });
});

describeServer("compute path against the test server", () => {
  let session: ComputeSession;

  beforeAll(async () => {
    session = new ComputeSession({ url: N6K_URL, catalog: "db" }, []);
    await session.open();
  });

  afterAll(async () => {
    await session.dispose();
  });

  it("returns a HUGEINT sum as 1006", async () => {
    const { field, values } = await one(
      session,
      "SELECT sum(id) + 1000 AS total FROM db.main.users",
    );
    expect(field.type.typeId).toBe(Type.Decimal);
    expect(field.type.scale).toBe(0);
    expect(values.map(String)).toEqual(["1006"]);
  });

  it("returns UUID, BOOLEAN and TIME_TZ like the browser path", async () => {
    const uuid = await one(
      session,
      "SELECT '550e8400-e29b-41d4-a716-446655440000'::UUID AS x",
    );
    expect(uuid.field.type.typeId).toBe(Type.Utf8);
    expect(uuid.values).toEqual(["550e8400-e29b-41d4-a716-446655440000"]);

    const bool = await one(
      session,
      "SELECT true AS x UNION ALL SELECT NULL::BOOLEAN",
    );
    expect(bool.field.type.typeId).toBe(Type.Bool);
    expect(bool.values).toEqual([true, null]);

    const timetz = await one(session, "SELECT '12:34:56+01'::TIMETZ AS x");
    expect(timetz.field.type.typeId).toBe(Type.Time);
    expect(timetz.values.map(Number)).toEqual([45_296_000_000]);
  });

  it("returns HUGEINT nested in a list", async () => {
    const { values } = await one(
      session,
      "SELECT [5::HUGEINT, 6::HUGEINT] AS x",
    );
    expect(Array.from(values[0] as unknown[], String)).toEqual(["5", "6"]);
  });
});
