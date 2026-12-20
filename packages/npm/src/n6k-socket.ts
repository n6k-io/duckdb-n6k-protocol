import {
  packFrame,
  FT,
  OP,
  HELLO_CAPS,
  N6K_PROTOCOL_VERSION,
  tryHeader,
  type FrameHeader,
} from "./ws-framing";
import { connectionReplyId } from "./virtual-socket/ws-demux";
import { logger as log } from "./logger";
import { CAP_JSONRPC } from "./protocol-generated";
import {
  createJsonRpcClient,
  type JsonRpcClient,
  type JsonRpcEndpoint,
} from "./jsonrpc";

export class HelloRefusedError extends Error {
  constructor(
    message: string,
    readonly exceptionType: string,
  ) {
    super(message);
    this.name = "HelloRefusedError";
  }
}

export type N6kSocket = {
  // The connection id: ATTACH '' AS x (TYPE n6k, CONNECTION '<wsId>').
  readonly wsId: string;
  // From the latest HELLO_ACK; replace() updates it.
  readonly capabilities: string[];
  // Throws if the server did not grant `jsonrpc`.
  readonly rpc: JsonRpcClient;
  // Catalog names the server serves on this socket (OP_CATALOG_LIST; no ATTACH needed).
  listCatalogs: () => Promise<string[]>;
  // The server added or removed catalogs; `catalogs` is the full new list. Returns `off`.
  onCatalogsChanged: (fn: (catalogs: string[]) => void) => () => void;
  // Swap the socket and FT_HELLO it; an adopting DuckDB's catalogs reopen on it on their next request. On
  // success, in-flight reqs and rpc calls fail and rpc moves to the new socket. On handshake failure it rethrows
  // and keeps the previous socket if still OPEN; otherwise the previous socket's close handling runs.
  replace: (socket: WebSocket, token: string) => Promise<void>;
  // Fails pending rpc calls. While adopted, the socket stays bridged until its last catalog is detached.
  // Idempotent. Trap: a held `rpc` still sends after close() but its replies are dropped, so calls end only by
  // timeout or abort.
  close: () => void;
};

// Set by the adopting DuckDB control.
export type SocketBinding = {
  frame: (d: ArrayBuffer) => void;
  down: () => void;
  replaced: () => void;
  // Call `done` once nothing rides the socket; its listeners are removed then.
  released: (done: () => void) => void;
};

export type SocketCore = {
  readonly socket: WebSocket;
  readonly token: string;
  readonly capabilities: string[];
  readonly closed: boolean;
  readonly bound: boolean;
  bind: (binding: SocketBinding) => void;
  unbind: () => void;
};

const cores = new WeakMap<N6kSocket, SocketCore>();

export function socketCore(conn: N6kSocket): SocketCore {
  const core = cores.get(conn);
  if (!core) throw new TypeError("n6k: not an N6kSocket from connectN6kSocket");
  return core;
}

const LIST_TIMEOUT_MS = 10_000;
const DETACHED = "n6k: websocket was replaced or detached";

type ConnectionRequest = {
  catalogs: string[];
  finish: (error?: Error) => void;
};

// One app socket under this N6kSocket; listeners attached before FT_HELLO so the HELLO_ACK isn't missed.
type Live = {
  socket: WebSocket;
  token: string;
  pendingHello?: (header: FrameHeader) => void;
  // Connection-scoped requests (no ns) issued from here, keyed by id; never reach a pump.
  requests: Map<number, ConnectionRequest>;
  nextReqId: number;
  onMessage: (ev: MessageEvent) => void;
  onClose: () => void;
};

function sendOpen(socket: WebSocket): (text: string) => void {
  // A browser WebSocket drops a send on a closed socket without throwing.
  return (text) => {
    if (socket.readyState !== WebSocket.OPEN) {
      throw new Error("n6k: websocket is not open");
    }
    socket.send(text);
  };
}

function failConnectionRequests(live: Live, message: string): void {
  for (const request of live.requests.values()) {
    request.finish(new Error(message));
  }
}

// Remove our listeners from an app socket without closing it — the app owns it.
function teardown(live: Live, message: string): void {
  failConnectionRequests(live, message);
  live.socket.removeEventListener("message", live.onMessage as EventListener);
  live.socket.removeEventListener("close", live.onClose);
  live.socket.removeEventListener("error", live.onClose);
}

function hello(live: Live, token: string): Promise<string[]> {
  const socket = live.socket;
  return new Promise<string[]>((resolve, reject) => {
    const finish = (error?: Error, capabilities: string[] = []) => {
      live.pendingHello = undefined;
      socket.removeEventListener("open", sendHello);
      socket.removeEventListener("close", onClose);
      socket.removeEventListener("error", onClose);
      if (error) reject(error);
      else resolve(capabilities);
    };
    const onClose = () =>
      finish(new Error("n6k: socket closed before FT_HELLO_ACK"));
    const sendHello = () => {
      try {
        socket.send(
          packFrame({
            t: FT.HELLO,
            token,
            protocol_version: N6K_PROTOCOL_VERSION,
            capabilities: [...HELLO_CAPS],
          }),
        );
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    };
    live.pendingHello = (header) => {
      if (header.t === FT.HELLO_ERR) {
        finish(
          new HelloRefusedError(
            `n6k: ${String(header.exception_message ?? "FT_HELLO refused")}`,
            String(header.exception_type ?? ""),
          ),
        );
      } else if (header.protocol_version === N6K_PROTOCOL_VERSION) {
        const caps = header.capabilities;
        finish(
          undefined,
          Array.isArray(caps)
            ? caps.filter((c): c is string => typeof c === "string")
            : [],
        );
      } else {
        finish(
          new Error(
            `n6k: server protocol_version=${String(header.protocol_version)}, expected ${N6K_PROTOCOL_VERSION}`,
          ),
        );
      }
    };
    socket.addEventListener("close", onClose);
    socket.addEventListener("error", onClose);
    if (socket.readyState === WebSocket.OPEN) sendHello();
    else if (socket.readyState === WebSocket.CONNECTING)
      socket.addEventListener("open", sendHello, { once: true });
    else onClose();
  });
}

// Resolves on HELLO_ACK; rejects on HELLO_ERR (HelloRefusedError), a protocol_version mismatch, the HELLO send
// throwing, or the socket closing or erroring first. No deadline. Binary frames are n6k, text frames are JSON-RPC.
// Needs no DuckDB: hand the result to DuckDBInstance.adoptWebsocket once one exists.
export async function connectN6kSocket(
  socket: WebSocket,
  token: string,
): Promise<N6kSocket> {
  const wsId = crypto.randomUUID();
  const rpc: JsonRpcEndpoint = createJsonRpcClient(sendOpen(socket));
  const catalogListeners = new Set<(catalogs: string[]) => void>();
  let binding: SocketBinding | undefined;
  let closed = false;

  function attach(ws: WebSocket, tok: string): Live {
    try {
      ws.binaryType = "arraybuffer";
    } catch {
      // Some environments lock binaryType; fine if already "arraybuffer".
    }
    const live: Live = {
      socket: ws,
      token: tok,
      requests: new Map(),
      nextReqId: 1,
      onMessage: () => {},
      onClose: () => {},
    };
    live.onMessage = function (ev: MessageEvent) {
      const d = ev.data;
      if (typeof d === "string") {
        if (!closed) rpc.receive(d);
        return;
      }
      if (!(d instanceof ArrayBuffer)) return;
      const header = tryHeader(d);
      if (header?.t === FT.PING) {
        try {
          ws.send(
            packFrame(
              header.id === undefined
                ? { t: FT.PONG }
                : { t: FT.PONG, id: header.id },
            ),
          );
        } catch (error) {
          log.error("external ws pong failed:", error);
        }
        return;
      }
      if (live.pendingHello && header && header.t === FT.HELLO_PENDING) {
        return;
      }
      if (
        live.pendingHello &&
        header &&
        (header.t === FT.HELLO_ACK || header.t === FT.HELLO_ERR)
      ) {
        live.pendingHello(header);
        return;
      }
      if (
        header?.t === FT.PUSH &&
        header.op === OP.CATALOGS_CHANGED &&
        typeof header.ns !== "number"
      ) {
        const cats = Array.isArray(header.catalogs) ? header.catalogs : [];
        const names = cats.filter((c): c is string => typeof c === "string");
        for (const fn of catalogListeners) fn(names);
        return;
      }
      const replyId = header && connectionReplyId(header);
      const request =
        replyId === undefined ? undefined : live.requests.get(replyId);
      if (header && request) {
        if (header.t === FT.RESP_CHUNK) {
          const cats = header.catalogs;
          if (Array.isArray(cats)) {
            for (const c of cats)
              if (typeof c === "string") request.catalogs.push(c);
          }
        } else if (header.t === FT.RESP_END) {
          request.finish();
        } else {
          request.finish(
            new Error(
              `n6k: ${String(header.exception_message ?? "connection request failed")}`,
            ),
          );
        }
        return;
      }
      // Unadopted, nothing awaits these: every session opens after its pump binds.
      binding?.frame(d);
    };
    // The driver never closes the app's socket.
    live.onClose = function () {
      failConnectionRequests(live, "n6k: socket closed");
      rpc.fail("n6k: socket closed");
      binding?.down();
    };
    ws.addEventListener("message", live.onMessage as EventListener);
    ws.addEventListener("close", live.onClose);
    ws.addEventListener("error", live.onClose);
    return live;
  }

  async function handshake(
    ws: WebSocket,
    tok: string,
  ): Promise<{ live: Live; capabilities: string[] }> {
    const next = attach(ws, tok);
    try {
      return { live: next, capabilities: await hello(next, tok) };
    } catch (error) {
      teardown(next, "n6k: handshake failed");
      throw error;
    }
  }

  let { live, capabilities } = await handshake(socket, token);

  function listCatalogs(): Promise<string[]> {
    const current = live;
    if (current.socket.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error(`n6k: socket for ${wsId} is not open`));
    }
    return new Promise<string[]>((resolve, reject) => {
      const reqId = current.nextReqId++;
      const request: ConnectionRequest = {
        catalogs: [],
        finish(error) {
          clearTimeout(timer);
          current.requests.delete(reqId);
          if (error) reject(error);
          else resolve(request.catalogs);
        },
      };
      const timer = setTimeout(
        () =>
          request.finish(
            new Error(
              `n6k: listCatalogs got no reply within ${LIST_TIMEOUT_MS}ms`,
            ),
          ),
        LIST_TIMEOUT_MS,
      );
      current.requests.set(reqId, request);
      try {
        current.socket.send(
          packFrame({ t: FT.REQ, op: OP.CATALOG_LIST, id: reqId }),
        );
      } catch (error) {
        request.finish(
          error instanceof Error ? error : new Error(String(error)),
        );
      }
    });
  }

  async function replace(ws: WebSocket, tok: string): Promise<void> {
    if (closed) throw new Error(`n6k: socket ${wsId} is closed`);
    const prev = live;
    prev.socket.removeEventListener("close", prev.onClose);
    prev.socket.removeEventListener("error", prev.onClose);
    let next: { live: Live; capabilities: string[] };
    try {
      next = await handshake(ws, tok);
    } catch (error) {
      if (prev.socket.readyState === WebSocket.OPEN) {
        prev.socket.addEventListener("close", prev.onClose);
        prev.socket.addEventListener("error", prev.onClose);
      } else {
        prev.onClose();
      }
      throw error;
    }
    teardown(prev, DETACHED);
    live = next.live;
    capabilities = next.capabilities;
    binding?.replaced();
    rpc.fail("n6k: websocket was replaced");
    rpc.rebind(sendOpen(ws));
  }

  function close(): void {
    if (closed) return;
    closed = true;
    rpc.fail("n6k: registration closed");
    if (binding) binding.released(() => teardown(live, DETACHED));
    else teardown(live, DETACHED);
  }

  const publicRpc: JsonRpcClient = {
    call: rpc.call,
    notify: rpc.notify,
    on: rpc.on,
  };
  const conn: N6kSocket = {
    wsId,
    get capabilities() {
      return capabilities;
    },
    get rpc() {
      if (!capabilities.includes(CAP_JSONRPC)) {
        throw new Error(
          `n6k: server did not grant "${CAP_JSONRPC}" on ${wsId}`,
        );
      }
      return publicRpc;
    },
    listCatalogs,
    onCatalogsChanged(fn) {
      catalogListeners.add(fn);
      return () => catalogListeners.delete(fn);
    },
    replace,
    close,
  };
  cores.set(conn, {
    get socket() {
      return live.socket;
    },
    get token() {
      return live.token;
    },
    get capabilities() {
      return capabilities;
    },
    get closed() {
      return closed;
    },
    get bound() {
      return binding !== undefined;
    },
    bind(b) {
      binding = b;
    },
    unbind() {
      binding = undefined;
    },
  });
  return conn;
}
