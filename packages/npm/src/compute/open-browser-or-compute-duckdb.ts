import type { ConnectionLike } from "../connection-shape";
import { browserDuckDBSupported } from "../create-duckdb";
import {
  N6kDuckDB,
  type N6kDuckDBOptions,
  type N6kMetadataFns,
} from "../n6k-duckdb";
import type { DatabaseSpec } from "../attach/database-spec";
import type { JsonRpcClient } from "../jsonrpc";
import type { SocketSpec } from "../sockets/sockets";
import { createComputeDuckDB } from "./compute-duckdb";
import { ComputeSession } from "./compute-session";
import { endpointKey, parseN6kUrl, toWsUrl } from "./n6k-url";
import type { Compute, Source } from "./types";

export type OpenBrowserOrComputeOptions = {
  sources: readonly Source[];
  compute: Compute;
  duckdb?: Omit<N6kDuckDBOptions, "sockets" | "databases">;
};

export type OpenedDuckDB = {
  connect: () => Promise<ConnectionLike>;
  metadataFns: N6kMetadataFns;
  path: "browser" | "compute";
  // JSON-RPC on the compute socket; undefined on the browser path or when the server did not grant `jsonrpc`.
  rpc?: JsonRpcClient;
  dispose: () => Promise<void>;
};

function validate({ sources, compute }: OpenBrowserOrComputeOptions): void {
  parseN6kUrl(compute.url);
  const aliases = new Set<string>();
  const byEndpoint = new Map<string, { index: number; source: Source }>();
  for (const [index, source] of sources.entries()) {
    if (aliases.has(source.alias)) {
      throw new TypeError(
        `n6k: sources[${index}].alias '${source.alias}' is used twice`,
      );
    }
    aliases.add(source.alias);
    const key = endpointKey(source.url);
    const seen = byEndpoint.get(key);
    if (seen && seen.source.token !== source.token) {
      throw new TypeError(
        `n6k: sources[${index}] (${source.alias}) and sources[${seen.index}] (${seen.source.alias}) name the same server ${key} with different tokens`,
      );
    }
    if (!seen) byEndpoint.set(key, { index, source });
  }
}

async function openBrowser(
  opts: OpenBrowserOrComputeOptions,
): Promise<OpenedDuckDB> {
  const sockets: Record<string, SocketSpec> = {};
  const databases: Record<string, DatabaseSpec> = {};
  for (const source of opts.sources) {
    const key = endpointKey(source.url);
    const wsUrl = toWsUrl(source.url);
    sockets[key] ??= {
      connect: () => new WebSocket(wsUrl),
      token: source.token ?? "",
    };
    databases[source.alias] = { socket: key, catalog: source.catalog };
  }
  const db = new N6kDuckDB({ ...opts.duckdb, sockets, databases });
  try {
    await db.ready();
  } catch (error) {
    await db.dispose();
    throw error;
  }
  return {
    connect: db.connect,
    metadataFns: db.metadataFns,
    path: "browser",
    dispose: () => db.dispose(),
  };
}

async function openCompute(
  opts: OpenBrowserOrComputeOptions,
): Promise<OpenedDuckDB> {
  const session = new ComputeSession(opts.compute, opts.sources);
  try {
    await session.open();
  } catch (error) {
    await session.dispose();
    throw error;
  }
  const db = createComputeDuckDB(
    session,
    opts.sources.map((s) => s.alias),
  );
  return { ...db, path: "compute", rpc: session.rpc };
}

export async function openWith(
  opts: OpenBrowserOrComputeOptions,
  supported: () => Promise<boolean>,
): Promise<OpenedDuckDB> {
  validate(opts);
  return (await supported()) ? openBrowser(opts) : openCompute(opts);
}

// In-browser DuckDB when browserDuckDBSupported, else the n6k compute server. Rejects with TypeError when an alias is
// repeated, a url does not parse, or two sources name the same server with different tokens. Rejects, without trying
// the other path, when the chosen one fails to open or browserDuckDBSupported rejects.
export function openBrowserOrComputeDuckDB(
  opts: OpenBrowserOrComputeOptions,
): Promise<OpenedDuckDB> {
  return openWith(opts, () => browserDuckDBSupported(opts.duckdb?.bundle));
}
