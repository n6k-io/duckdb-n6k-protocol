import { afterEach, describe, expect, it } from "bun:test";
import { HelloRefusedError } from "../../n6k-socket";
import { CAP_ATTACHED_INVALIDATIONS, FT, OP } from "../../protocol-generated";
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
    expect(hello.capabilities).toEqual([CAP_ATTACHED_INVALIDATIONS]);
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
