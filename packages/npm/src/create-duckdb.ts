import type * as duckdb from "@duckdb/duckdb-wasm";
import {
  openN6kControl,
  type N6kControl,
  type RegisteredWebsocket,
} from "./n6k-control";
import { logger as log, stopwatch } from "./logger";

import type { WsStatus } from "./types";
import { N6K_VERSION } from "./version";

export type CreateDuckDBOptions = {
  // Defaults to the jsDelivr CDN bundle; pass a local bundle for offline/hermetic use.
  bundle?: duckdb.DuckDBBundle;
  // Task-scheduler thread cap at open() time; defaults to 1. Above 1, the threaded (coi) bundle
  // can deadlock on LOAD/dlopen when scheduler pthreads are parked, so `SET threads` above 1
  // only after extensions are loaded.
  maximumThreads?: number;
  extensionRepository?: string;
  onStatus?: (catalog: string, status: WsStatus) => void;
  // The server added or removed catalogs on a registered wsId; `catalogs` is the full new list.
  onCatalogsChanged?: (wsId: string, catalogs: string[]) => void;
  // The server invalidated `schemas` of an attached catalog (e.g. it swapped the catalog); cached reads are stale.
  onInvalidated?: (catalog: string, schemas: string[]) => void;
};

// duckdb-wasm's getJsDelivrBundles() ships only base, so its selectBundle() can
// never return the threaded bundle, the only one that can load the extension
// (npm_db_wasm in the Makefile). The dist base is derived from the base URL to
// stay version-agnostic.
function jsDelivrBundlesWithThreads(
  duckdbWasm: typeof duckdb,
): duckdb.DuckDBBundles {
  const bundles = duckdbWasm.getJsDelivrBundles();
  const distBase = bundles.base.mainModule.replace(/duckdb-base\.wasm$/, "");
  return {
    ...bundles,
    threads: {
      mainModule: `${distBase}duckdb-threads.wasm`,
      mainWorker: `${distBase}duckdb-browser-threads.worker.js`,
      pthreadWorker: `${distBase}duckdb-browser-threads.pthread.worker.js`,
    },
  };
}

function isThreaded(bundle: duckdb.DuckDBBundle): boolean {
  return bundle.pthreadWorker != null;
}

export type PageFeatures = {
  worker: boolean;
  crossOriginIsolated: boolean;
  sharedArrayBuffer: boolean;
  wasmThreads: boolean;
  wasmSIMD: boolean;
  wasmExceptions: boolean;
};

// The extension loads only into the threaded (coi) bundle, which needs shared wasm memory: a cross-origin isolated
// page with SharedArrayBuffer, plus the wasm features duckdb-wasm's selectBundle requires for it.
export function canRunThreadedDuckDB(
  page: PageFeatures,
  bundle: duckdb.DuckDBBundle,
): boolean {
  return Object.values(page).every(Boolean) && isThreaded(bundle);
}

// Whether this page can run in-browser DuckDB with `bundle`, or with the bundle createDuckDB would select.
export async function browserDuckDBSupported(
  bundle?: duckdb.DuckDBBundle,
): Promise<boolean> {
  const duckdbWasm = await import("@duckdb/duckdb-wasm");
  const features = await duckdbWasm.getPlatformFeatures();
  const page: PageFeatures = {
    worker: typeof Worker !== "undefined",
    crossOriginIsolated: globalThis.crossOriginIsolated === true,
    sharedArrayBuffer: typeof SharedArrayBuffer !== "undefined",
    wasmThreads: features.wasmThreads,
    wasmSIMD: features.wasmSIMD,
    wasmExceptions: features.wasmExceptions,
  };
  return canRunThreadedDuckDB(
    page,
    bundle ??
      (await duckdbWasm.selectBundle(jsDelivrBundlesWithThreads(duckdbWasm))),
  );
}

let nextInstanceId = 1;
let liveWorkers = 0;

export type DuckDBInstance = {
  id: number;
  db: duckdb.AsyncDuckDB;
  conn: duckdb.AsyncDuckDBConnection;
  reconnect: (catalog: string) => void;
  registerWebsocket: (
    socket: WebSocket,
    token: string,
  ) => Promise<RegisteredWebsocket>;
  // Swap the socket behind a wsId; rebinds an attached catalog without DETACH/ATTACH.
  replaceWebsocket: (
    wsId: string,
    socket: WebSocket,
    token: string,
  ) => Promise<void>;
  // Catalog names the server serves on a registered wsId.
  listCatalogs: (wsId: string) => Promise<string[]>;
  // Terminates the duckdb worker and its pthreads. Idempotent.
  dispose: () => Promise<void>;
};

export async function createDuckDB(
  opts: CreateDuckDBOptions = {},
): Promise<DuckDBInstance> {
  const duckdbWasm = await import("@duckdb/duckdb-wasm");
  const id = nextInstanceId++;
  const sinceBoot = stopwatch();
  log.debug(
    `#${id} (v${N6K_VERSION}) createDuckDB starting, crossOriginIsolated =`,
    globalThis.crossOriginIsolated,
  );

  const bundle =
    opts.bundle ??
    (await duckdbWasm.selectBundle(jsDelivrBundlesWithThreads(duckdbWasm)));
  log.debug(`#${id} bundle selected (${sinceBoot()}):`, {
    mainModule: bundle.mainModule,
    mainWorker: bundle.mainWorker,
    pthreadWorker: bundle.pthreadWorker,
  });

  if (!opts.bundle && !isThreaded(bundle)) {
    throw new TypeError(
      "n6k requires the threaded (coi) duckdb-wasm bundle, but selectBundle " +
        `resolved to a non-threaded bundle (${bundle.mainModule}). The browser ` +
        "lacks wasm threads or the page is not cross-origin isolated. " +
        "crossOriginIsolated = " +
        globalThis.crossOriginIsolated,
    );
  }

  const worker = new Worker(bundle.mainWorker!, { type: "classic" });
  liveWorkers++;
  log.debug(`worker+ #${id} duckdb-worker (live workers: ${liveWorkers})`);
  worker.addEventListener("error", function (e) {
    log.error("duckdb-worker error:", e.message || e);
    log.error(
      "duckdb-worker error detail — filename:",
      e.filename,
      "lineno:",
      e.lineno,
    );
  });
  let control: N6kControl | undefined;

  const duckdbLogger: duckdb.Logger = {
    log: (entry) => log.debug("duckdb", entry),
  };
  const db = new duckdbWasm.AsyncDuckDB(duckdbLogger, worker);

  let disposed: Promise<void> | undefined;
  const dispose = () => {
    disposed ??= (async () => {
      log.debug(`#${id} disposing`);
      control?.dispose();
      await db.terminate();
      liveWorkers--;
      log.debug(`worker- #${id} duckdb-worker (live workers: ${liveWorkers})`);
    })();
    return disposed;
  };

  try {
    return await boot();
  } catch (error) {
    await dispose();
    throw error;
  }

  async function boot(): Promise<DuckDBInstance> {
    const sinceInstantiate = stopwatch();
    log.debug(`#${id} instantiating WASM...`, {
      mainModule: bundle.mainModule,
      pthreadWorker: bundle.pthreadWorker,
    });
    try {
      await db.instantiate(bundle.mainModule, bundle.pthreadWorker);
    } catch (error) {
      log.error("WASM instantiation failed:", error);
      throw error;
    }
    log.debug(`#${id} WASM instantiated (${sinceInstantiate()})`);

    const maximumThreads = opts.maximumThreads ?? 1;
    const sinceOpen = stopwatch();
    log.debug(`#${id} opening database with accessMode READ_WRITE...`, {
      maximumThreads,
    });
    await db.open({
      accessMode: duckdbWasm.DuckDBAccessMode.READ_WRITE,
      allowUnsignedExtensions: true,
      maximumThreads,
    });
    log.debug(`#${id} database opened (${sinceOpen()})`);

    const conn = await db.connect();
    log.debug(`#${id} connection created (boot so far ${sinceBoot()})`);

    const extensionRepo =
      opts.extensionRepository ?? globalThis.location.origin;
    log.debug("setting extension repository:", extensionRepo);
    await conn.query(`SET custom_extension_repository = '${extensionRepo}';`);
    await conn.query("LOAD n6k_client;");
    control = await openN6kControl(worker, {
      instanceId: id,
      onStatus: opts.onStatus,
      onCatalogsChanged: opts.onCatalogsChanged,
      onInvalidated: opts.onInvalidated,
    });

    return {
      id,
      db,
      conn,
      reconnect: control.reconnect,
      registerWebsocket: control.registerWebsocket,
      replaceWebsocket: control.replaceWebsocket,
      listCatalogs: control.listCatalogs,
      dispose,
    };
  }
}

export { type WsStatus } from "./types";
