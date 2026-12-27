import { afterEach, describe, expect, it } from "bun:test";
import { HelloRefusedError } from "../../n6k-socket";
import {
  CAP_ATTACHED_INVALIDATIONS,
  CAP_JSONRPC,
  FT,
  OP,
} from "../../protocol-generated";
import { ComputeSession } from "../compute-session";
import type { Source } from "../types";
import {
  ackHello,
  ackOpen,
  FakeN6kServer,
  until,
  type FakeOptions,
  type Reply,
} from "./fake-n6k-server";

let fake: FakeN6kServer;
let session: ComputeSession | undefined;

function start(
  sources: Source[],
  opts: FakeOptions = {},
  sessionOpts: ConstructorParameters<typeof ComputeSession>[2] = {},
): ComputeSession {
  fake = new FakeN6kServer(opts);
  session = new ComputeSession(
    { url: fake.url, catalog: "cmp", token: "compute-token" },
    sources,
    sessionOpts,
  );
  return session;
}

afterEach(async () => {
  await session?.dispose();
  session = undefined;
  fake?.stop();
});

function pushInvalidation(extra: Record<string, unknown>): void {
  fake.push({
    t: FT.PUSH,
    op: OP.CATALOG_INVALIDATED,
    ns: 1,
    schemas: ["main"],
    ...extra,
  });
}

const up: Source = {
  alias: "up",
  url: "n6k://up.example:9",
  catalog: "db",
  token: "up-token",
};

describe("ComputeSession handshake", () => {
  it("says hello, opens, stores each token, then attaches each source", async () => {
    const anon: Source = { alias: "anon", url: "n6k://a:1", catalog: "x" };
    await start([up, anon]).open();

    const hello = fake.sentOf(FT.HELLO)[0]!;
    expect(hello.token).toBe("compute-token");
    expect(hello.capabilities).toEqual([
      CAP_ATTACHED_INVALIDATIONS,
      CAP_JSONRPC,
    ]);
    expect(fake.sentOf(FT.OPEN)[0]).toMatchObject({ ns: 1, catalog: "cmp" });
    expect(fake.execs).toEqual([
      "CREATE OR REPLACE SECRET n6k_6e366b3a2f2f75702e6578616d706c653a39 (TYPE n6k, TOKEN 'up-token', SCOPE 'n6k://up.example:9')",
      "ATTACH IF NOT EXISTS 'n6k://up.example:9' AS up (TYPE n6k, catalog 'db');",
      "ATTACH IF NOT EXISTS 'n6k://a:1' AS anon (TYPE n6k, catalog 'x');",
    ]);
  });

  it("resolves a token function", async () => {
    await start([{ ...up, token: async () => "fresh" }]).open();
    expect(fake.execs[0]).toContain("TOKEN 'fresh'");
  });

  it("waits out HELLO_PENDING and OPEN_PENDING", async () => {
    await start([up], {
      hello: (reply) => {
        reply.send({ t: FT.HELLO_PENDING, message: "warming" });
        setTimeout(() => ackHello(reply), 30);
      },
      open: (header, reply) => {
        reply.send({ t: FT.OPEN_PENDING, ns: header.ns });
        setTimeout(() => ackOpen(header, reply), 30);
      },
    }).open();
    expect(fake.execs).toHaveLength(2);
  });

  it("throws HelloRefusedError on HELLO_ERR", async () => {
    const opening = start([up], {
      hello: (reply) =>
        reply.send({
          t: FT.HELLO_ERR,
          exception_type: "PermissionException",
          exception_message: "bad token",
        }),
    }).open();
    await expect(opening).rejects.toBeInstanceOf(HelloRefusedError);
    await expect(opening).rejects.toThrow("bad token");
  });

  it("throws on OPEN_ERR", async () => {
    const opening = start([up], {
      open: (header, reply) =>
        reply.send({
          t: FT.OPEN_ERR,
          ns: header.ns,
          exception_type: "CatalogException",
          exception_message: "no catalog cmp",
        }),
    }).open();
    await expect(opening).rejects.toThrow("no catalog cmp");
  });

  it("refuses a server that does not grant attached_invalidations", async () => {
    const opening = start([up], { grantAttachedInvalidations: false }).open();
    await expect(opening).rejects.toThrow(
      `n6k compute: the server did not grant ${CAP_ATTACHED_INVALIDATIONS}`,
    );
  });

  it("records a failed ATTACH against its alias only", async () => {
    const other: Source = { alias: "other", url: "n6k://o:1", catalog: "y" };
    const s = start([up, other]);
    fake.execError = (sql) =>
      sql.includes(" AS up ") ? "Catalog Error: up is gone" : undefined;
    await s.open();
    expect(s.inputs().errors).toEqual({
      up: "n6k compute: InvalidInputException: Catalog Error: up is gone",
    });
  });

  it("skips the ATTACH of a source whose secret failed, and says why", async () => {
    const s = start([up]);
    fake.execError = (sql) =>
      sql.startsWith("CREATE") ? "Secret refused" : undefined;
    await s.open();
    expect(fake.execs.filter((sql) => sql.startsWith("ATTACH"))).toEqual([]);
    expect(s.inputs().errors.up).toContain("Secret refused");
  });
});

function startUnnamed(
  catalogs: () => string[],
  opts: FakeOptions = {},
  sources: Source[] = [],
): ComputeSession {
  fake = new FakeN6kServer(opts);
  fake.handlers[OP.CATALOG_LIST] = (req, reply) => {
    reply.send({ t: FT.RESP_CHUNK, id: req.id, catalogs: catalogs() });
    reply.end();
  };
  session = new ComputeSession({ url: fake.url }, sources);
  return session;
}
const opens = () => fake.sentOf(FT.OPEN).map((h) => h.catalog);

describe("ComputeSession without a compute catalog", () => {
  it("lists the catalogs and opens the first, on one socket", async () => {
    const s = startUnnamed(() => ["a", "b"]);
    await s.open();
    await s.exec("x");
    expect(fake.connections).toBe(1);
    expect(fake.sentOf(FT.REQ)[0]).not.toHaveProperty("ns");
    expect(opens()).toEqual(["a"]);
    pushInvalidation({});
    await until(() => s.inputs().invalidations.a === 1, "a bump");
  });

  it("opens the next when one does not open", async () => {
    const s = startUnnamed(() => ["bad", "good"], {
      open: (header, reply) =>
        header.catalog === "bad"
          ? reply.send({
              t: FT.OPEN_ERR,
              ns: header.ns,
              exception_type: "IOException",
              exception_message: "bad is down",
            })
          : ackOpen(header, reply),
    });
    await s.open();
    expect(opens()).toEqual(["bad", "good"]);
    expect(s.inputs().invalidations).toEqual({ good: 0 });
  });

  it("lists again on a reconnect", async () => {
    let catalogs = ["a"];
    const s = startUnnamed(() => catalogs);
    await s.open();
    catalogs = ["b"];
    fake.dropAll();
    await Bun.sleep(30);
    await s.exec("after");
    expect(opens()).toEqual(["a", "b"]);
  });

  it("rejects when none of those listed opens", async () => {
    const s = startUnnamed(() => ["bad"], {
      open: (header, reply) =>
        reply.send({
          t: FT.OPEN_ERR,
          ns: header.ns,
          exception_type: "IOException",
          exception_message: "bad is down",
        }),
    });
    await expect(s.open()).rejects.toThrow("bad is down");
  });
});

describe("ComputeSession when the server serves no catalogs", () => {
  it("opens no session and sends no ns", async () => {
    const s = startUnnamed(() => []);
    fake.handlers[OP.QUERY] = () => {};
    await s.open();
    await s.exec("x");
    const channel = await s.request({ op: OP.QUERY, sql: "SELECT 1" });
    channel.credit(1);
    channel.cancel();
    await until(() => fake.sentOf(FT.CANCEL).length === 1, "CANCEL");
    expect(opens()).toEqual([]);
    expect(fake.sentOf(FT.REQ).map((h) => h.op)).toEqual([
      OP.CATALOG_LIST,
      OP.EXEC,
      OP.QUERY,
    ]);
    expect(fake.sentOf(FT.CREDIT)).toHaveLength(1);
    for (const t of [FT.REQ, FT.CREDIT, FT.CANCEL]) {
      for (const header of fake.sentOf(t)) {
        expect(header).not.toHaveProperty("ns");
      }
    }
  });

  it("attaches its sources and bumps the alias a push names", async () => {
    const s = startUnnamed(() => [], {}, [up]);
    await s.open();
    expect(fake.execs.at(-1)).toContain("ATTACH IF NOT EXISTS");
    expect(s.inputs()).toEqual({ invalidations: { up: 0 }, errors: {} });
    fake.push({
      t: FT.PUSH,
      op: OP.CATALOG_INVALIDATED,
      catalog: "up",
      schemas: ["main"],
    });
    await until(() => s.inputs().invalidations.up === 1, "a bump");
  });

  it("runs requests concurrently", async () => {
    const held: Reply[] = [];
    const s = startUnnamed(() => []);
    await s.open();
    fake.handlers[OP.EXEC] = (_req, reply) => held.push(reply);
    const runs = [s.exec("a"), s.exec("b"), s.exec("c")];
    await until(() => held.length === 3, "three requests");
    for (const reply of held) reply.end();
    await Promise.all(runs);
  });

  it("opens a catalog the server lists on a reconnect", async () => {
    let catalogs: string[] = [];
    const s = startUnnamed(() => catalogs);
    await s.open();
    catalogs = ["a"];
    fake.dropAll();
    await Bun.sleep(30);
    await s.exec("after");
    expect(opens()).toEqual(["a"]);
    expect(fake.sentOf(FT.REQ).at(-1)).toMatchObject({ ns: 1, sql: "after" });
  });
});

describe("ComputeSession closes its socket", () => {
  const refusal = { exception_type: "E", exception_message: "no" };

  it.each<[string, FakeOptions]>([
    [
      "HELLO is refused",
      { hello: (reply) => reply.send({ t: FT.HELLO_ERR, ...refusal }) },
    ],
    [
      "the catalog does not open",
      {
        open: (header, reply) =>
          reply.send({ t: FT.OPEN_ERR, ns: header.ns, ...refusal }),
      },
    ],
    ["a capability is missing", { grantAttachedInvalidations: false }],
  ])("when %s", async (_name, opts) => {
    await expect(start([], opts).open()).rejects.toThrow("n6k compute:");
    await until(() => fake.openSockets === 0, "the close");
  });

  it("when disposed before HELLO is answered", async () => {
    const s = start([], { hello: () => {} });
    const opening = s.open();
    opening.catch(() => {});
    await until(() => fake.sentOf(FT.HELLO).length === 1, "HELLO");
    await s.dispose();
    await expect(opening).rejects.toThrow("n6k compute: disposed");
    await until(() => fake.openSockets === 0, "the close");
  });

  it("when disposed while attaching, leaving no session behind", async () => {
    const s = start([up]);
    fake.handlers[OP.EXEC] = () => {};
    const opening = s.open();
    opening.catch(() => {});
    await until(() => fake.sentOf(FT.REQ).length === 1, "the secret");
    await s.dispose();
    await expect(opening).rejects.toThrow("n6k compute: disposed");
    await until(() => fake.openSockets === 0, "the close");
  });

  it("and does not dial again when disposed while backing off", async () => {
    const s = start([]);
    await s.open();
    fake.dropAll();
    await until(() => fake.openSockets === 0, "the drop");
    await Bun.sleep(30);
    const retried = s.exec("x");
    retried.catch(() => {});
    await s.dispose();
    await expect(retried).rejects.toThrow("n6k compute: disposed");
    expect(fake.connections).toBe(1);
  });
});

function answer(text: string): string | undefined {
  const { id, method } = JSON.parse(text) as { id: string; method: string };
  return method === "hang"
    ? undefined
    : JSON.stringify({ jsonrpc: "2.0", id, result: { method } });
}

describe("ComputeSession rpc", () => {
  it("calls, and hears notifications, on the session's socket", async () => {
    const s = start([], { onText: answer });
    await s.open();
    expect(await s.rpc!.call("status", {})).toEqual({ method: "status" });
    const heard: unknown[] = [];
    s.rpc!.on("status", (params) => heard.push(params));
    fake.pushText(
      JSON.stringify({ jsonrpc: "2.0", method: "status", params: { a: 1 } }),
    );
    await until(() => heard.length === 1, "the notification");
    expect(heard).toEqual([{ a: 1 }]);
    expect(fake.connections).toBe(1);
  });

  it("is undefined when the server does not grant jsonrpc", async () => {
    const s = start([]);
    await s.open();
    expect(s.rpc).toBeUndefined();
  });

  it("fails calls in flight on a drop, then reconnects for the next", async () => {
    const s = start([], { onText: answer });
    await s.open();
    const rpc = s.rpc!;
    const stuck = rpc.call("hang");
    stuck.catch(() => {});
    await Bun.sleep(30);
    fake.dropAll();
    await expect(stuck).rejects.toThrow("n6k compute: connection lost");
    expect(await rpc.call("status")).toEqual({ method: "status" });
    expect(fake.connections).toBe(2);
  });
});

describe("ComputeSession while connected", () => {
  it("answers PING with PONG", async () => {
    const s = start([up]);
    await s.open();
    fake.push({ t: FT.PING, id: 77 });
    await until(() => fake.sentOf(FT.PONG).length > 0, "PONG");
    expect(fake.sentOf(FT.PONG)[0]!.id).toBe(77);
  });

  it("caps requests in flight at max_concurrent_reqs", async () => {
    const held: Reply[] = [];
    const s = start([], { maxConcurrentReqs: 2 });
    await s.open();
    fake.handlers[OP.EXEC] = (_req, reply) => held.push(reply);
    const runs = [s.exec("a"), s.exec("b"), s.exec("c")];
    await until(() => held.length === 2, "two requests");
    await Bun.sleep(30);
    expect(held).toHaveLength(2);
    held.shift()!.end();
    await until(() => held.length === 2, "the third request");
    for (const reply of held) reply.end();
    await Promise.all(runs);
  });

  it("replaces a secret when its token changes", async () => {
    let token = "one";
    const s = start([{ ...up, token: () => token }], {}, { refreshMs: 20 });
    await s.open();
    token = "two";
    await until(
      () => fake.execs.some((sql) => sql.includes("TOKEN 'two'")),
      "the new secret",
    );
    const secrets = fake.execs.filter((sql) => sql.startsWith("CREATE"));
    expect(secrets.map((sql) => sql.includes("TOKEN 'two'"))).toEqual([
      false,
      true,
    ]);
  });

  it("bumps the catalog an invalidation names, or the compute catalog when it names none", async () => {
    const other: Source = { alias: "other", url: "n6k://o:1", catalog: "y" };
    const s = start([up, other]);
    await s.open();
    let changes = 0;
    s.subscribe(() => changes++);
    pushInvalidation({});
    pushInvalidation({ catalog: "unlisted" });
    pushInvalidation({ catalog: "up" });
    await until(() => changes === 3, "three changes");
    expect(s.inputs().invalidations).toEqual({
      cmp: 1,
      unlisted: 1,
      up: 1,
      other: 0,
    });
  });

  it("bumps the compute catalog on a reconnect with no sources", async () => {
    const s = start([]);
    await s.open();
    fake.dropAll();
    await Bun.sleep(30);
    await s.exec("after");
    expect(s.inputs().invalidations).toEqual({ cmp: 1 });
  });

  it("fails in-flight requests on a drop, then reconnects and bumps every alias", async () => {
    const s = start([up]);
    await s.open();
    fake.handlers[OP.EXEC] = () => {};
    const stuck = s.exec("hangs");
    await until(() => fake.sentOf(FT.REQ).length === 3, "the request");
    fake.dropAll();
    await expect(stuck).rejects.toThrow("n6k compute: connection lost");

    delete fake.handlers[OP.EXEC];
    await s.exec("after");
    expect(fake.connections).toBe(2);
    expect(fake.sentOf(FT.HELLO)).toHaveLength(2);
    expect(fake.execs.at(-1)).toBe("after");
    expect(s.inputs().invalidations).toEqual({ cmp: 1, up: 1 });
  });

  it("fails pending requests on dispose", async () => {
    const s = start([]);
    await s.open();
    fake.handlers[OP.EXEC] = () => {};
    const stuck = s.exec("hangs");
    await until(() => fake.sentOf(FT.REQ).length === 1, "the request");
    await s.dispose();
    await expect(stuck).rejects.toThrow("n6k compute: disposed");
  });
});
