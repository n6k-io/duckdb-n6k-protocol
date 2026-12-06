import { describe, expect, it } from "bun:test";
import type { ConnectionLike } from "../connection-shape";
import { N6kDuckDB } from "../n6k-duckdb";
import { serverN6k } from "../server-n6k";

const conn = {} as ConnectionLike;

describe("serverN6k catalog store", () => {
  it("matches a fresh N6kDuckDB's catalog states", () => {
    const client = new N6kDuckDB({ databases: { a: "x.db", b: "y.db" } });
    const server = serverN6k(conn, ["a", "b"]);
    expect(server.metadataFns.catalogs.getSnapshot()).toEqual(
      client.metadataFns.catalogs.getSnapshot(),
    );
  });

  it("returns a stable snapshot", () => {
    const { catalogs } = serverN6k(conn, ["a"]).metadataFns;
    expect(catalogs.getSnapshot()).toBe(catalogs.getSnapshot());
  });

  it("is empty without aliases", () => {
    expect(serverN6k(conn).metadataFns.catalogs.getSnapshot()).toEqual({});
  });
});
