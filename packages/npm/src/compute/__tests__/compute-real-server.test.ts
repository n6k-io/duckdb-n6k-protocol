import { afterAll, beforeAll, expect, it } from "bun:test";
import { Type } from "apache-arrow";
import { describeServer, N6K_URL } from "../../__tests__/_server-gate";
import { createComputeDuckDB } from "../compute-duckdb";
import { ComputeSession } from "../compute-session";

describeServer("compute path against the test server", () => {
  let session: ComputeSession;

  beforeAll(async () => {
    session = new ComputeSession({ url: N6K_URL, catalog: "db" }, []);
    await session.open();
  });

  afterAll(async () => {
    await session.dispose();
  });

  async function one(sql: string) {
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

  it("returns a HUGEINT sum as 1006", async () => {
    const { field, values } = await one(
      "SELECT sum(id) + 1000 AS total FROM db.main.users",
    );
    expect(field.type.typeId).toBe(Type.Decimal);
    expect(field.type.scale).toBe(0);
    expect(values.map(String)).toEqual(["1006"]);
  });

  it("returns UUID, BOOLEAN and TIME_TZ like the browser path", async () => {
    const uuid = await one(
      "SELECT '550e8400-e29b-41d4-a716-446655440000'::UUID AS x",
    );
    expect(uuid.field.type.typeId).toBe(Type.Utf8);
    expect(uuid.values).toEqual(["550e8400-e29b-41d4-a716-446655440000"]);

    const bool = await one("SELECT true AS x UNION ALL SELECT NULL::BOOLEAN");
    expect(bool.field.type.typeId).toBe(Type.Bool);
    expect(bool.values).toEqual([true, null]);

    const timetz = await one("SELECT '12:34:56+01'::TIMETZ AS x");
    expect(timetz.field.type.typeId).toBe(Type.Time);
    expect(timetz.values.map(Number)).toEqual([45_296_000_000]);
  });

  it("returns HUGEINT nested in a list", async () => {
    const { values } = await one("SELECT [5::HUGEINT, 6::HUGEINT] AS x");
    expect(Array.from(values[0] as unknown[], String)).toEqual(["5", "6"]);
  });
});
