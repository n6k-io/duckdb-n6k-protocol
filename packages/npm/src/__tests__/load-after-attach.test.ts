import { expect, test } from "bun:test";
import { describeCoi, setupCoiPage } from "./conftest/coi-page";
import { backendName } from "./conftest/backend";

// A dlopen after the I/O thread is up must not hang: dlsync waits on every live pthread.
describeCoi("LOAD extension after ATTACH", () => {
  test.if(backendName === "browser-threads")(
    "LOAD icu completes once the I/O thread is running",
    async () => {
      const h = await setupCoiPage();
      try {
        const out = await h.page.evaluate(async () => {
          const t = globalThis.__n6kTest!;
          const c = await t.connect();
          const results: Record<string, string> = {};
          for (const [name, sql] of [
            [
              "attached",
              "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'db'",
            ],
            ["load", "LOAD icu"],
          ] as const) {
            try {
              results[name] = await Promise.race([
                c.query(sql).then(() => "ok"),
                new Promise<string>((r) =>
                  setTimeout(() => r("timeout"), 10_000),
                ),
              ]);
            } catch (error) {
              results[name] = String(error);
            }
          }
          return results;
        });
        expect(out).toEqual({ attached: "ok", load: "ok" });
      } finally {
        await h.cleanup();
      }
    },
    60_000,
  );
});
