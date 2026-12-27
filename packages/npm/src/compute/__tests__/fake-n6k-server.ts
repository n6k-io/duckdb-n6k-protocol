import type { Server, ServerWebSocket } from "bun";
import { RecordBatchStreamWriter, type Table } from "apache-arrow";
import {
  CAP_ATTACHED_INVALIDATIONS,
  CAP_JSONRPC,
  FT,
  N6K_PROTOCOL_VERSION,
  OP,
} from "../../protocol-generated";
import { packFrame, unpackFrame, type FrameHeader } from "../../ws-framing";

export type Sent = { header: FrameHeader; body: Uint8Array };

type Peer = ServerWebSocket<{ id: number }>;

// What the fake does with a REQ; `reply` sends frames on the request's socket.
export type ReqHandler = (req: FrameHeader, reply: Reply) => void;

export type Reply = {
  send(header: FrameHeader, body?: Uint8Array): void;
  end(extra?: Record<string, unknown>): void;
  err(message: string): void;
  close(): void;
};

export type FakeOptions = {
  hello?: (reply: Reply) => void;
  open?: (header: FrameHeader, reply: Reply) => void;
  maxConcurrentReqs?: number;
  defaultBatchCredits?: number;
  grantAttachedInvalidations?: boolean;
  // Grants `jsonrpc` and answers each text frame with what this returns, if anything.
  onText?: (text: string) => string | undefined;
};

// Arrow stream bytes per IPC message: [schema, ...batches, eos].
export function ipcMessages(table: Table): Uint8Array[] {
  const writer = new RecordBatchStreamWriter();
  writer.reset(undefined, table.schema);
  const cumulative: Uint8Array[] = [];
  (writer as unknown as { _writeSchema(s: unknown): void })._writeSchema(
    table.schema,
  );
  cumulative.push(writer.toUint8Array(true));
  for (const batch of table.batches) {
    writer.write(batch);
    cumulative.push(writer.toUint8Array(true));
  }
  writer.finish();
  cumulative.push(writer.toUint8Array(true));
  let previous = 0;
  return cumulative.map((all) => {
    const part = all.slice(previous);
    previous = all.byteLength;
    return part;
  });
}

export class FakeN6kServer {
  readonly received: Sent[] = [];
  readonly url: string;
  handlers: Partial<Record<number, ReqHandler>> = {};
  execs: string[] = [];
  execError: (sql: string) => string | undefined = () => {};
  private readonly peers = new Set<Peer>();
  private readonly server: Server<{ id: number }>;
  private nextPeer = 1;
  connections = 0;

  constructor(private readonly opts: FakeOptions = {}) {
    this.server = Bun.serve<{ id: number }, never>({
      port: 0,
      fetch: (req, server) =>
        server.upgrade(req, { data: { id: this.nextPeer++ } })
          ? undefined
          : new Response("expected a websocket", { status: 400 }),
      websocket: {
        open: (ws) => {
          this.connections++;
          this.peers.add(ws);
        },
        close: (ws) => {
          this.peers.delete(ws);
        },
        message: (ws, message) => {
          if (typeof message === "string") {
            const answer = this.opts.onText?.(message);
            if (answer !== undefined) ws.send(answer);
            return;
          }
          const frame = unpackFrame(new Uint8Array(message));
          this.received.push(frame);
          this.dispatch(ws, frame.header);
        },
      },
    });
    this.url = `ws://localhost:${this.server.port}`;
  }

  // Frames of type `t` the client sent, oldest first.
  sentOf(t: number): FrameHeader[] {
    return this.received.filter((f) => f.header.t === t).map((f) => f.header);
  }

  push(header: FrameHeader): void {
    for (const peer of this.peers) peer.send(packFrame(header));
  }

  pushText(text: string): void {
    for (const peer of this.peers) peer.send(text);
  }

  get openSockets(): number {
    return this.peers.size;
  }

  dropAll(): void {
    for (const peer of this.peers) peer.close();
  }

  stop(): void {
    this.server.stop(true);
  }

  private reply(ws: Peer, id?: number, ns?: unknown): Reply {
    return {
      send: (header, body) => ws.send(packFrame(header, body)),
      end: (extra = {}) =>
        ws.send(packFrame({ t: FT.RESP_END, id, ns, ...extra })),
      err: (message) =>
        ws.send(
          packFrame({
            t: FT.ERR,
            id,
            ns,
            exception_type: "InvalidInputException",
            exception_message: message,
          }),
        ),
      close: () => ws.close(),
    };
  }

  private dispatch(ws: Peer, header: FrameHeader): void {
    switch (header.t) {
      case FT.HELLO: {
        const reply = this.reply(ws);
        if (this.opts.hello) return this.opts.hello(reply);
        return ackHello(
          reply,
          this.opts.grantAttachedInvalidations ?? true,
          this.opts.onText !== undefined,
        );
      }
      case FT.OPEN: {
        const reply = this.reply(ws, undefined, header.ns);
        if (this.opts.open) return this.opts.open(header, reply);
        return ackOpen(header, reply, this.opts);
      }
      case FT.REQ: {
        const reply = this.reply(ws, header.id, header.ns);
        const handler = this.handlers[header.op ?? -1];
        if (handler) return handler(header, reply);
        if (header.op === OP.EXEC) {
          const sql = String(header.sql);
          this.execs.push(sql);
          const error = this.execError(sql);
          return error === undefined
            ? reply.end({ rowcount: 0 })
            : reply.err(error);
        }
        return reply.err(`fake: no handler for op ${header.op}`);
      }
    }
  }
}

export function ackHello(reply: Reply, grant = true, jsonrpc = false): void {
  reply.send({
    t: FT.HELLO_ACK,
    protocol_version: N6K_PROTOCOL_VERSION,
    capabilities: [
      ...(grant ? [CAP_ATTACHED_INVALIDATIONS] : []),
      ...(jsonrpc ? [CAP_JSONRPC] : []),
    ],
  });
}

export function ackOpen(
  header: FrameHeader,
  reply: Reply,
  opts: FakeOptions = {},
): void {
  reply.send({
    t: FT.OPEN_ACK,
    ns: header.ns,
    max_concurrent_reqs: opts.maxConcurrentReqs ?? 64,
    default_batch_credits: opts.defaultBatchCredits ?? 8,
    capabilities: [],
  });
}

// Answers a QUERY with `table`: empty RESP_SCHEMA, schema folded into the first chunk, one chunk per batch.
export function streamTable(table: Table, foldSchema = false): ReqHandler {
  return (req, reply) => {
    const [schema, ...rest] = ipcMessages(table);
    const eos = rest.pop()!;
    const id = req.id;
    const ns = req.ns;
    if (foldSchema) {
      reply.send({ t: FT.RESP_SCHEMA, id, ns }, new Uint8Array());
      const [first, ...others] = rest;
      const merged = new Uint8Array(schema!.byteLength + first!.byteLength);
      merged.set(schema!, 0);
      merged.set(first!, schema!.byteLength);
      for (const body of [merged, ...others]) {
        reply.send({ t: FT.RESP_CHUNK, id, ns, arrow: true }, body);
      }
    } else {
      reply.send({ t: FT.RESP_SCHEMA, id, ns }, schema);
      for (const body of rest) {
        reply.send({ t: FT.RESP_CHUNK, id, ns, arrow: true }, body);
      }
    }
    reply.send({ t: FT.RESP_CHUNK, id, ns, arrow: true }, eos);
    reply.end();
  };
}

export async function until(
  check: () => boolean,
  what: string,
  ms = 2000,
): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await Bun.sleep(5);
  }
}
