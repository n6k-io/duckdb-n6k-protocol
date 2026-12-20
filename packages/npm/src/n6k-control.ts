/* eslint-disable unicorn/prefer-global-this */
import { N6K_PROTOCOL_VERSION } from "./ws-framing";
import { doorbellPumpEndpoint } from "./virtual-socket/doorbell-endpoint";
import {
  acceptInbound,
  createInboundBuffer,
  runPump,
} from "./virtual-socket/pump";
import { logger as log, isDebugEnabled } from "./logger";
import { socketCore, type N6kSocket, type SocketCore } from "./n6k-socket";
import type { WsStatus } from "./types";
import { N6K_VERSION } from "./version";

export type N6kControlOptions = {
  onStatus?: (catalog: string, status: WsStatus) => void;
  // The server invalidated `schemas` of an attached catalog (e.g. it swapped the catalog); cached reads are stale.
  onInvalidated?: (catalog: string, schemas: string[]) => void;
  instanceId?: number;
};

export type N6kControl = {
  // Close the socket under an attached catalog, and so under every catalog on it, failing their in-flight
  // requests. It redials on the next request from any of them. Throws for an adopted socket, which only
  // N6kSocket.replace can swap. Logs and does nothing for an unknown catalog; status via onStatus.
  reconnect: (catalog: string) => void;
  // Bridge a connectN6kSocket socket into this DuckDB: ATTACH ... (CONNECTION '<wsId>') then rides it. Throws if
  // the socket is closed or already adopted (here or by another instance).
  adoptWebsocket: (conn: N6kSocket) => void;
  // Stop the pumps and close the control channel; adopted sockets are released, not closed, and may be adopted
  // again. Does NOT touch the duckdb worker (owned by AsyncDuckDB.terminate()).
  dispose: () => void;
};

// Byte pump for one adopted transport: moves frames between an app-registered socket and its ring in duckdb's heap.
type Pump = {
  open: () => void;
  wsIn: (frame: ArrayBuffer) => void;
  wsClosed: (reason: string) => void;
  // Resolves once nothing touches the ring again; the ring may then be freed.
  retire: () => Promise<void>;
  // Torn down on purpose: its close is not reported as "disconnected".
  intentional: boolean;
};

// `worker` is the one passed to `new AsyncDuckDB(logger, worker)`; LOAD n6k_client must have run in it.
// Rejects if the extension's glue does not answer n6k-init (not loaded, or an extension predating it) or
// speaks another protocol version.
export async function openN6kControl(
  worker: Worker,
  { onStatus, onInvalidated, instanceId = 0 }: N6kControlOptions = {},
): Promise<N6kControl> {
  if (typeof SharedArrayBuffer === "undefined") {
    throw new TypeError(
      "n6k requires cross-origin isolation (SharedArrayBuffer is not available). " +
        "crossOriginIsolated = " +
        (typeof self === "undefined" ? "unknown" : self.crossOriginIsolated),
    );
  }

  const notifyStatus = onStatus || function () {};

  // Snapshot page debug state and forward it to the main glue (the duckdb worker can't read localStorage).
  const debug = isDebugEnabled();

  // Ring region of an adopted transport: duckdb's shared WebAssembly.Memory + the C++ malloc offsets.
  type ChannelCarrier = {
    wasmMemory: WebAssembly.Memory;
    ringOffset: number;
    doorbellOffset: number;
  };
  const readCarrier = (m: ChannelCarrier): ChannelCarrier => ({
    wasmMemory: m.wasmMemory,
    ringOffset: m.ringOffset,
    doorbellOffset: m.doorbellOffset,
  });

  type Adopted = {
    core: SocketCore;
    // The pump of the connection C++ holds over this socket, while it holds one.
    pump?: Pump;
    // Set by N6kSocket.close() while C++ still holds a connection over the socket; called once it lets go.
    release?: () => void;
  };
  const adopted = new Map<string, Adopted>();

  // One per connection transport (one C++ dial), by the transport's key. `pump`: the page's pump for an
  // adopted socket; a dialed socket's pump runs inside the extension.
  type Channel = {
    connectionId: string;
    pump?: Pump;
    ringOffset?: number;
    open: boolean;
  };
  const channels = new Map<string, Channel>();
  let disposed = false;
  // The catalogs riding each connection, as C++ reports them, so status is reported per catalog.
  const catalogsOf = new Map<string, Set<string>>();
  const connectionOf = new Map<string, string>();
  const connectionStatus = new Map<string, WsStatus>();

  // Private channel for n6k control frames; keeps them off duckdb-wasm's RPC postMessage binding.
  const n6kChannel = new MessageChannel();

  const ATTACH_TIMEOUT_MS = 10_000;
  function attach(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        initWaiter = null;
        reject(
          new Error(
            "n6k: no answer to n6k-init: LOAD n6k_client has not run, or the extension predates the embedded glue",
          ),
        );
      }, ATTACH_TIMEOUT_MS);
      initWaiter = (error) => {
        clearTimeout(timer);
        initWaiter = null;
        if (error) reject(error);
        else resolve();
      };
      worker.postMessage(
        {
          type: "n6k-init",
          n6kPort: n6kChannel.port2,
          protocolVersion: N6K_PROTOCOL_VERSION,
          npmVersion: N6K_VERSION,
          debug,
          instanceId,
        },
        [n6kChannel.port2],
      );
    });
  }
  let initWaiter: ((error?: Error) => void) | null = null;

  function setConnectionStatus(connectionId: string, status: WsStatus): void {
    connectionStatus.set(connectionId, status);
    for (const catalog of catalogsOf.get(connectionId) ?? []) {
      notifyStatus(catalog, status);
    }
  }

  // The protocol is in the C++ ConnectionHub; this only moves bytes. Frames queued before open() wait in the TX ring.
  function createPump(
    key: string,
    connectionId: string,
    carrier: ChannelCarrier,
    send: (frame: Uint8Array<ArrayBuffer>) => void,
  ): Pump {
    const label = `#${instanceId} pump ${key} connection=${connectionId}`;
    const endpoint = doorbellPumpEndpoint(
      carrier.wasmMemory.buffer,
      carrier.ringOffset,
      carrier.doorbellOffset,
    );
    const inbound = createInboundBuffer();
    let stopped = false;
    let opened = false;
    let connected = false;
    let disconnectNotified = false;
    let done: Promise<void> = Promise.resolve();

    function disconnected(reason: string): void {
      if (!connected || disconnectNotified || pump.intentional) return;
      disconnectNotified = true;
      log.error(`pump disconnected: ${label} reason=${reason}`);
      setConnectionStatus(connectionId, "disconnected");
    }

    function sendFrame(frame: Uint8Array<ArrayBuffer>): void {
      if (!opened) {
        disconnected("cannot send frame: socket not open");
        return;
      }
      try {
        send(frame);
      } catch (error) {
        log.error("external vsock send failed:", error);
      }
    }

    function stop(reason: string): void {
      opened = false;
      stopped = true;
      endpoint.close();
      disconnected(reason);
    }

    const pump: Pump = {
      intentional: false,
      open() {
        opened = true;
        done = runPump(
          endpoint,
          { send: sendFrame },
          inbound,
          () => stopped,
        ).catch((error: unknown) => {
          log.error("pump failed:", error);
        });
        connected = true;
        setConnectionStatus(connectionId, "connected");
      },
      wsIn(frame) {
        if (stopped) return;
        if (acceptInbound(endpoint, inbound, new Uint8Array(frame))) return;
        stop("inbound overflow");
      },
      wsClosed: stop,
      retire() {
        pump.intentional = true;
        stopped = true;
        // Wakes a pump parked on rings C++ already closed, whose own wake was spent before this.
        inbound.kick?.();
        // After the final drain, so queued frames still reach the socket. When dispose() retires a live pump, this
        // close is how C++ sees the drop.
        return done.then(() => {
          endpoint.close();
          opened = false;
        });
      },
    };
    return pump;
  }

  function adoptWebsocket(conn: N6kSocket): void {
    if (disposed) throw new Error("n6k: control is disposed");
    const core = socketCore(conn);
    if (core.closed) throw new Error(`n6k: socket ${conn.wsId} is closed`);
    if (core.bound) {
      throw new Error(`n6k: socket ${conn.wsId} is already adopted`);
    }
    const id = conn.wsId;
    const entry: Adopted = { core };
    adopted.set(id, entry);
    core.bind({
      frame(d) {
        entry.pump?.wsIn(d);
      },
      down() {
        worker.postMessage({ type: "n6k-socket-down", id });
        entry.pump?.wsClosed("app socket closed");
      },
      replaced() {
        setConnectionStatus(id, "reconnecting");
        if (entry.pump) {
          // Reported below as a recovery, not a drop. The connection redials onto this socket on its next request.
          entry.pump.intentional = true;
          entry.pump.wsClosed("websocket replaced");
          entry.pump = undefined;
        }
        postRegistered(id, core);
        setConnectionStatus(id, "connected");
      },
      released(done) {
        worker.postMessage({ type: "n6k-unregistered", id });
        entry.release = () => {
          adopted.delete(id);
          core.unbind();
          done();
        };
        if (!entry.pump) entry.release();
      },
    });
    postRegistered(id, core);
    if (core.socket.readyState !== WebSocket.OPEN) {
      worker.postMessage({ type: "n6k-socket-down", id });
    }
  }

  function postRegistered(id: string, core: SocketCore): void {
    // Same port as duckdb-wasm's RPC, so it lands before any ATTACH the app sends after this.
    worker.postMessage({
      type: "n6k-registered",
      id,
      capabilities: core.capabilities,
      url: core.socket.url,
      token: core.token,
    });
  }

  function reconnect(catalog: string): void {
    const connectionId = connectionOf.get(catalog);
    if (connectionId === undefined) {
      log.error("reconnect: unknown catalog (not attached):", catalog);
      return;
    }
    if (adopted.has(connectionId)) {
      throw new Error(
        `n6k: catalog ${catalog} rides an adopted socket; call N6kSocket.replace`,
      );
    }
    setConnectionStatus(connectionId, "reconnecting");
    for (const [key, ch] of channels) {
      if (ch.connectionId !== connectionId) continue;
      ch.open = false;
      worker.postMessage({ type: "n6k-reconnect", key });
    }
  }

  // Use onmessage (not addEventListener): it auto-starts the port; an unstarted port drops frames.
  // eslint-disable-next-line unicorn/prefer-add-event-listener
  n6kChannel.port1.onmessage = function (e) {
    if (!e.data) return;

    switch (e.data.type) {
      case "n6k-init-ack": {
        initWaiter?.();
        break;
      }
      case "n6k-init-error": {
        initWaiter?.(new Error(e.data.message as string));
        break;
      }
      case "n6k-vsock-dial": {
        channels.set(e.data.key as string, {
          connectionId: e.data.connectionId as string,
          open: false,
        });
        break;
      }
      case "n6k-conn-status": {
        const ch = channels.get(e.data.key as string);
        if (!ch) break;
        if (e.data.open) {
          ch.open = true;
          setConnectionStatus(ch.connectionId, "connected");
        } else if (ch.open) {
          ch.open = false;
          log.error(`dialed socket disconnected: ${e.data.key}`);
          setConnectionStatus(ch.connectionId, "disconnected");
        }
        break;
      }
      case "n6k-vsock-adopt": {
        const key: string = e.data.key;
        const connectionId: string = e.data.connectionId;
        const carrier = readCarrier(e.data);
        const state = adopted.get(connectionId);
        const pump = createPump(key, connectionId, carrier, (frame) =>
          state?.core.socket.send(frame),
        );
        channels.set(key, {
          connectionId,
          pump,
          ringOffset: carrier.ringOffset,
          open: false,
        });
        if (!state) {
          pump.wsClosed("registration closed");
          break;
        }
        state.pump = pump;
        // Closed since vsockAdopt checked: no wsClosed here, a drop during the reopen would stop the catalog for
        // good. The OPEN times out instead, and N6kSocket.replace still recovers.
        if (state.core.socket.readyState === WebSocket.OPEN) pump.open();
        break;
      }
      case "n6k-vsock-detach": {
        const key: string = e.data.key;
        const ch = channels.get(key);
        if (!ch) break;
        channels.delete(key);
        // A dialed ring was already freed by the extension's pump.
        if (!ch.pump || ch.ringOffset === undefined) break;
        const ringOffset = ch.ringOffset;
        void ch.pump.retire().then(() => {
          if (disposed) return;
          worker.postMessage({ type: "n6k-vsock-free-ring", key, ringOffset });
        });
        const state = adopted.get(ch.connectionId);
        if (state?.pump === ch.pump) state.pump = undefined;
        if (state?.release && !state.pump) state.release();
        break;
      }
      case "n6k-catalog-joined": {
        const connectionId: string = e.data.connectionId;
        const catalog: string = e.data.catalog;
        let cats = catalogsOf.get(connectionId);
        if (!cats) {
          cats = new Set();
          catalogsOf.set(connectionId, cats);
        }
        cats.add(catalog);
        connectionOf.set(catalog, connectionId);
        const status = connectionStatus.get(connectionId);
        if (status !== undefined) notifyStatus(catalog, status);
        break;
      }
      case "n6k-catalog-left": {
        const connectionId: string = e.data.connectionId;
        const catalog: string = e.data.catalog;
        const cats = catalogsOf.get(connectionId);
        cats?.delete(catalog);
        if (cats?.size === 0) {
          catalogsOf.delete(connectionId);
          connectionStatus.delete(connectionId);
        }
        if (connectionOf.get(catalog) === connectionId) {
          connectionOf.delete(catalog);
        }
        break;
      }
      case "n6k-invalidated": {
        onInvalidated?.(e.data.catalog as string, e.data.schemas as string[]);
        break;
      }
      // No default
    }
  };

  function dispose(): void {
    disposed = true;
    for (const ch of channels.values()) void ch.pump?.retire();
    channels.clear();
    for (const state of adopted.values()) {
      if (state.release) state.release();
      else state.core.unbind();
    }
    adopted.clear();
    catalogsOf.clear();
    connectionOf.clear();
    connectionStatus.clear();
    try {
      n6kChannel.port1.close();
    } catch {
      /* ignore */
    }
  }

  try {
    await attach();
  } catch (error) {
    dispose();
    throw error;
  }
  return {
    reconnect,
    adoptWebsocket,
    dispose,
  };
}
