import { createCatalogStore } from "../attach/catalog-states";
import type { ConnectionLike } from "../connection-shape";
import { parseSqlTables } from "../metadata/parse-sql-tables";
import { splitStatements } from "../metadata/split-statements";
import { describeN6kTable } from "../metadata/table-describe";
import type { N6kMetadataFns } from "../n6k-duckdb";
import { queryViaSend } from "../wasm-lease";
import type { ComputeSession } from "./compute-session";
import { openStream, type ComputeStream } from "./compute-send";

// A lease, as createWasmConnect gives one: close() cancels what it still has running.
function lease(session: ComputeSession): ConnectionLike {
  let closed = false;
  const running = new Set<ComputeStream>();
  const send = async (sql: string) => {
    if (closed) throw new Error("n6k compute: the connection is closed");
    const stream = await openStream(session, sql);
    running.add(stream);
    void stream.finished.then(() => running.delete(stream));
    return stream;
  };
  return {
    query: (sql) => queryViaSend({ send }, sql),
    send,
    close: async () => {
      closed = true;
      await Promise.all([...running].map((stream) => stream.cancel()));
    },
    useUnsafe: () => {
      throw new Error(
        "n6k: useUnsafe needs the in-browser backend; this instance runs on compute",
      );
    },
  };
}

export function createComputeDuckDB(
  session: ComputeSession,
  aliases: readonly string[],
): {
  connect: () => Promise<ConnectionLike>;
  metadataFns: N6kMetadataFns;
  dispose: () => Promise<void>;
} {
  return {
    connect: async () => lease(session),
    metadataFns: {
      tablesOf: parseSqlTables,
      tableMeta: describeN6kTable,
      splitStatements,
      catalogs: createCatalogStore(session.subscribe, aliases, session.inputs),
    },
    dispose: () => session.dispose(),
  };
}
