import { makeConfig, renderAttachSql } from "../attach/attachment";
import type { CatalogInputs } from "../attach/catalog-states";
import {
  createJsonRpcClient,
  type JsonRpcClient,
  type JsonRpcEndpoint,
} from "../jsonrpc";
import { logger as log } from "../logger";
import { HelloRefusedError } from "../n6k-socket";
import {
  CAP_ATTACHED_INVALIDATIONS,
  CAP_JSONRPC,
  FT,
  MAX_CONCURRENT_REQS,
  N6K_PROTOCOL_VERSION,
  OP,
} from "../protocol-generated";
import {
  MAX_BACKOFF_MS,
  MIN_BACKOFF_MS,
  type SocketToken,
} from "../sockets/sockets";
import {
  packFrame,
  unpackFrame,
  type Frame,
  type FrameHeader,
} from "../ws-framing";
import { endpointKey, toWsUrl } from "./n6k-url";
import { tokenSecretSql } from "./token-secret-sql";
import type { Compute, Source } from "./types";

const NS = 1;
const REFRESH_MS = 30_000;

export type ComputeSessionOptions = {
  refreshMs?: number;
  connect?: (url: string) => WebSocket;
};

function resolveToken(token: SocketToken | undefined): Promise<string> {
  return Promise.resolve(typeof token === "function" ? token() : (token ?? ""));
}

function dialWebSocket(url: string): WebSocket {
  return new WebSocket(url);
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

export function frameError(header: FrameHeader): Error {
  return new Error(
    `n6k compute: ${String(header.exception_type)}: ${String(header.exception_message)}`,
  );
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  promise.catch(() => {});
  return { promise, resolve, reject };
}

const TERMINAL = new Set<number>([FT.RESP_END, FT.ERR]);

// One request's frames, in order, until RESP_END or ERR.
export class RequestChannel {
  private readonly queue: Frame[] = [];
  private waiter: ReturnType<typeof deferred<Frame>> | null = null;
  private failure: Error | null = null;
  private terminal = false;
  private cancelled = false;
  private freed = false;

  constructor(
    readonly id: number,
    private readonly link: Link,
    private readonly free: () => void,
  ) {}

  next(): Promise<Frame> {
    if (this.failure) return Promise.reject(this.failure);
    const frame = this.queue.shift();
    if (frame) return Promise.resolve(frame);
    this.waiter = deferred<Frame>();
    return this.waiter.promise;
  }

  credit(n: number): void {
    if (!this.terminal && !this.cancelled) {
      this.link.send({ t: FT.CREDIT, id: this.id, n, ...this.link.scope });
    }
  }

  // The server's slot stays taken until it answers the CANCEL, so the routing is freed only then.
  cancel(): void {
    if (this.cancelled || this.terminal || this.freed) return;
    this.cancelled = true;
    this.link.send({ t: FT.CANCEL, id: this.id, ...this.link.scope });
    this.fail(new Error("n6k compute: cancelled"));
  }

  // The consumer is done: free now if the server has ended the request, else cancel it.
  finish(): void {
    if (this.terminal) this.release();
    else this.cancel();
  }

  deliver(frame: Frame): void {
    if (TERMINAL.has(frame.header.t)) {
      this.terminal = true;
      if (this.cancelled) return this.release();
    }
    if (this.cancelled) return;
    if (this.waiter) {
      this.waiter.resolve(frame);
      this.waiter = null;
    } else {
      this.queue.push(frame);
    }
  }

  fail(error: Error): void {
    this.failure ??= error;
    this.waiter?.reject(this.failure);
    this.waiter = null;
  }

  lost(error: Error): void {
    this.fail(error);
    this.release();
  }

  private release(): void {
    if (this.freed) return;
    this.freed = true;
    this.free();
  }
}

class Link {
  readonly channels = new Map<number, RequestChannel>();
  closed = false;
  maxReqs = 1;
  // Empty when the server serves no catalogs: QUERY and EXEC then run without a session.
  scope: { ns?: number } = { ns: NS };
  onPush: (header: FrameHeader) => void = () => {};
  onText: (text: string) => void = () => {};
  onDrop: (error: Error) => void = () => {};
  private readonly waiters = new Map<
    "hello" | "open",
    ReturnType<typeof deferred<FrameHeader>>
  >();

  constructor(readonly ws: WebSocket) {}

  send(header: FrameHeader): void {
    if (!this.closed) this.ws.send(packFrame(header));
  }

  sendText(text: string): void {
    if (this.closed) throw new Error("n6k compute: connection lost");
    this.ws.send(text);
  }

  await(stage: "hello" | "open"): Promise<FrameHeader> {
    const waiter = deferred<FrameHeader>();
    if (this.closed) waiter.reject(new Error("n6k compute: connection lost"));
    else this.waiters.set(stage, waiter);
    return waiter.promise;
  }

  receive(data: unknown): void {
    if (typeof data === "string") return this.onText(data);
    if (!(data instanceof ArrayBuffer)) return;
    const frame = unpackFrame(data);
    const h = frame.header;
    switch (h.t) {
      case FT.PING: {
        return this.send(
          h.id === undefined ? { t: FT.PONG } : { t: FT.PONG, id: h.id },
        );
      }
      case FT.HELLO_PENDING:
      case FT.OPEN_PENDING: {
        return;
      }
      case FT.HELLO_ACK: {
        return this.settle("hello", h);
      }
      case FT.HELLO_ERR: {
        return this.settle(
          "hello",
          new HelloRefusedError(
            `n6k compute: ${String(h.exception_message)}`,
            String(h.exception_type),
          ),
        );
      }
      case FT.OPEN_ACK: {
        return this.settle("open", h);
      }
      case FT.OPEN_ERR: {
        return this.settle("open", frameError(h));
      }
      case FT.PUSH: {
        return this.onPush(h);
      }
    }
    if (typeof h.id === "number") this.channels.get(h.id)?.deliver(frame);
  }

  drop(error: Error): void {
    if (this.closed) return;
    this.closed = true;
    for (const waiter of this.waiters.values()) waiter.reject(error);
    this.waiters.clear();
    for (const channel of this.channels.values()) channel.lost(error);
    this.channels.clear();
    this.onDrop(error);
    try {
      this.ws.close();
    } catch {
      // A standard WebSocket's no-argument close() never throws; an `opts.connect` socket need not be standard.
    }
  }

  private settle(stage: "hello" | "open", result: FrameHeader | Error): void {
    const waiter = this.waiters.get(stage);
    if (!waiter) return;
    this.waiters.delete(stage);
    if (result instanceof Error) waiter.reject(result);
    else waiter.resolve(result);
  }
}

// One WebSocket to an n6k compute server, shared by every lease; it ATTACHes the sources there.
export class ComputeSession {
  private current: Link | null = null;
  private dialing: Link | null = null;
  private connecting: Promise<Link> | null = null;
  private connectedOnce = false;
  private delay = 0;
  private retryAt = 0;
  private disposed = false;
  private nextId = 1;
  private active = 0;
  private readonly slotWaiters: Array<ReturnType<typeof deferred<void>>> = [];
  private readonly sentTokens = new Map<string, string>();
  private refreshTimer: ReturnType<typeof setInterval> | undefined;
  private state: CatalogInputs;
  private catalog = "";
  private jsonrpcGranted = false;
  private readonly sendText = (text: string): void => {
    if (!this.current) throw new Error("n6k compute: connection lost");
    this.current.sendText(text);
  };
  private readonly endpoint: JsonRpcEndpoint = createJsonRpcClient(
    this.sendText,
  );
  private readonly client: JsonRpcClient = {
    call: async (method, params, opts) => {
      await this.link();
      return this.endpoint.call(method, params, opts);
    },
    notify: this.endpoint.notify,
    on: this.endpoint.on,
  };
  private readonly listeners = new Set<() => void>();

  constructor(
    private readonly compute: Compute,
    private readonly sources: readonly Source[],
    private readonly opts: ComputeSessionOptions = {},
  ) {
    this.state = {
      invalidations: Object.fromEntries(sources.map((s) => [s.alias, 0])),
      errors: {},
    };
  }

  open(): Promise<void> {
    return this.link().then(() => {});
  }

  // Undefined when the server did not grant `jsonrpc`.
  get rpc(): JsonRpcClient | undefined {
    return this.jsonrpcGranted ? this.client : undefined;
  }

  inputs = (): CatalogInputs => this.state;

  subscribe = (fn: () => void): (() => void) => {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  };

  async exec(sql: string): Promise<void> {
    await this.execOn(await this.link(), sql);
  }

  async request(fields: Record<string, unknown>): Promise<RequestChannel> {
    const link = await this.link();
    return this.requestOn(link, { ...link.scope, ...fields });
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    clearInterval(this.refreshTimer);
    const error = new Error("n6k compute: disposed");
    for (const waiter of this.slotWaiters.splice(0)) waiter.reject(error);
    this.dialing?.drop(error);
    this.current?.drop(error);
    this.current = null;
    await this.connecting?.catch(() => {});
  }

  private link(): Promise<Link> {
    if (this.disposed) {
      return Promise.reject(new Error("n6k compute: disposed"));
    }
    if (this.current && !this.current.closed) {
      return Promise.resolve(this.current);
    }
    this.connecting ??= this.handshake().finally(() => {
      this.connecting = null;
    });
    return this.connecting;
  }

  private backOff(): void {
    this.delay = Math.min(
      Math.max(this.delay * 2, MIN_BACKOFF_MS),
      MAX_BACKOFF_MS,
    );
    this.retryAt = Date.now() + this.delay;
  }

  private async handshake(): Promise<Link> {
    const wait = this.retryAt - Date.now();
    if (wait > 0) await new Promise((r) => setTimeout(r, wait));
    if (this.disposed) throw new Error("n6k compute: disposed");
    let link: Link | undefined;
    try {
      const url = toWsUrl(this.compute.url);
      link = new Link((this.opts.connect ?? dialWebSocket)(url));
      this.dialing = link;
      await this.dial(link, url);
      await this.prepare(link);
      if (link.closed) throw new Error("n6k compute: connection lost");
    } catch (error) {
      link?.drop(new Error("n6k compute: connection lost"));
      this.backOff();
      throw this.disposed ? new Error("n6k compute: disposed") : error;
    } finally {
      this.dialing = null;
    }
    if (this.connectedOnce) this.bump(Object.keys(this.state.invalidations));
    this.connectedOnce = true;
    this.delay = 0;
    this.retryAt = 0;
    this.refreshTimer ??= setInterval(
      () => void this.refreshTokens(),
      this.opts.refreshMs ?? REFRESH_MS,
    );
    return link;
  }

  private async dial(link: Link, url: string): Promise<void> {
    const { ws } = link;
    ws.binaryType = "arraybuffer";
    link.onPush = (h) => this.onPush(h);
    link.onText = (text) => this.endpoint.receive(text);
    link.onDrop = (error) => this.endpoint.fail(error.message);
    await new Promise<void>((resolve, reject) => {
      ws.addEventListener("open", () => resolve(), { once: true });
      ws.addEventListener(
        "error",
        () => reject(new Error(`n6k compute: cannot reach ${url}`)),
        { once: true },
      );
      ws.addEventListener(
        "close",
        () => reject(new Error(`n6k compute: cannot reach ${url}`)),
        { once: true },
      );
    });
    ws.addEventListener("message", (ev) => {
      try {
        link.receive(ev.data);
      } catch (error) {
        link.drop(new Error(`n6k compute: bad frame: ${messageOf(error)}`));
      }
    });
    ws.addEventListener("close", () => {
      if (this.current === link) {
        this.current = null;
        this.backOff();
      }
      link.drop(new Error("n6k compute: connection lost"));
    });

    const hello = link.await("hello");
    link.send({
      t: FT.HELLO,
      token: await resolveToken(this.compute.token),
      protocol_version: N6K_PROTOCOL_VERSION,
      capabilities: [CAP_ATTACHED_INVALIDATIONS, CAP_JSONRPC],
    });
    const ack = await hello;
    const caps = Array.isArray(ack.capabilities) ? ack.capabilities : [];
    if (!caps.includes(CAP_ATTACHED_INVALIDATIONS)) {
      throw new Error(
        `n6k compute: the server did not grant ${CAP_ATTACHED_INVALIDATIONS}; it is too old to serve as compute`,
      );
    }
    this.jsonrpcGranted = caps.includes(CAP_JSONRPC);
    link.maxReqs = await this.openCatalog(link);
    this.current = link;
  }

  // Returns how many requests the server lets run at once.
  private async openCatalog(link: Link): Promise<number> {
    const candidates =
      this.compute.catalog === undefined
        ? await this.listCatalogs(link)
        : [this.compute.catalog];
    if (candidates.length === 0) {
      link.scope = {};
      return MAX_CONCURRENT_REQS;
    }
    let failure: unknown;
    for (const catalog of candidates) {
      const opened = link.await("open");
      link.send({ t: FT.OPEN, ns: NS, catalog });
      try {
        const ack = await opened;
        this.catalog = catalog;
        this.update({
          ...this.state,
          invalidations: { [catalog]: 0, ...this.state.invalidations },
        });
        return Math.max(1, Number(ack.max_concurrent_reqs) || 1);
      } catch (error) {
        if (link.closed) throw error;
        failure = error;
      }
    }
    throw failure;
  }

  private async listCatalogs(link: Link): Promise<string[]> {
    const channel = await this.requestOn(link, { op: OP.CATALOG_LIST });
    const names: string[] = [];
    try {
      for (;;) {
        const { header } = await channel.next();
        if (header.t === FT.RESP_END) return names;
        if (header.t === FT.ERR) throw frameError(header);
        if (Array.isArray(header.catalogs)) {
          names.push(...header.catalogs.map(String));
        }
      }
    } finally {
      channel.finish();
    }
  }

  private async prepare(link: Link): Promise<void> {
    const errors: Record<string, string> = {};
    const byEndpoint = new Map<string, Source[]>();
    for (const source of this.sources) {
      const key = endpointKey(source.url);
      byEndpoint.set(key, [...(byEndpoint.get(key) ?? []), source]);
    }
    for (const [key, group] of byEndpoint) {
      const first = group[0]!;
      const token = await resolveToken(first.token);
      if (token !== "") {
        try {
          await this.execOn(link, tokenSecretSql(first.url, token));
          this.sentTokens.set(key, token);
        } catch (error) {
          for (const source of group) errors[source.alias] = messageOf(error);
          continue;
        }
      }
      for (const source of group) {
        const sql = renderAttachSql(
          source.alias,
          makeConfig(source.url, { catalog: source.catalog }),
          { ifNotExists: true },
        );
        try {
          await this.execOn(link, sql);
        } catch (error) {
          errors[source.alias] = messageOf(error);
        }
      }
    }
    this.update({ ...this.state, errors });
  }

  private async refreshTokens(): Promise<void> {
    const link = this.current;
    if (!link || link.closed) return;
    const seen = new Set<string>();
    for (const source of this.sources) {
      const key = endpointKey(source.url);
      if (seen.has(key) || typeof source.token !== "function") continue;
      seen.add(key);
      try {
        const token = await resolveToken(source.token);
        if (token === "" || this.sentTokens.get(key) === token) continue;
        await this.execOn(link, tokenSecretSql(source.url, token));
        this.sentTokens.set(key, token);
      } catch (error) {
        log.warn(`n6k compute: refreshing the token for ${key} failed:`, error);
      }
    }
  }

  private onPush(h: FrameHeader): void {
    if (h.op !== OP.CATALOG_INVALIDATED) return;
    this.bump([typeof h.catalog === "string" ? h.catalog : this.catalog]);
  }

  private bump(catalogs: string[]): void {
    const invalidations = { ...this.state.invalidations };
    for (const catalog of catalogs)
      invalidations[catalog] = (invalidations[catalog] ?? 0) + 1;
    this.update({ ...this.state, invalidations });
  }

  private update(next: CatalogInputs): void {
    this.state = next;
    for (const fn of this.listeners) fn();
  }

  private async execOn(link: Link, sql: string): Promise<void> {
    const channel = await this.requestOn(link, {
      ...link.scope,
      op: OP.EXEC,
      sql,
    });
    try {
      for (;;) {
        const { header } = await channel.next();
        if (header.t === FT.RESP_END) return;
        if (header.t === FT.ERR) throw frameError(header);
      }
    } finally {
      channel.finish();
    }
  }

  private async requestOn(
    link: Link,
    fields: Record<string, unknown>,
  ): Promise<RequestChannel> {
    await this.acquire(link);
    if (link.closed) {
      this.releaseSlot();
      throw new Error("n6k compute: connection lost");
    }
    const id = this.nextId++;
    const channel = new RequestChannel(id, link, () => {
      link.channels.delete(id);
      this.releaseSlot();
    });
    link.channels.set(id, channel);
    link.send({ t: FT.REQ, id, ...fields });
    return channel;
  }

  private async acquire(link: Link): Promise<void> {
    if (this.active < link.maxReqs) {
      this.active++;
      return;
    }
    const waiter = deferred<void>();
    this.slotWaiters.push(waiter);
    await waiter.promise;
  }

  private releaseSlot(): void {
    const next = this.slotWaiters.shift();
    if (next) next.resolve();
    else this.active--;
  }
}
