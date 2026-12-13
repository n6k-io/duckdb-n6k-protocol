import { describe, expect, it } from "bun:test";
import { tokenSecretSql } from "../token-secret-sql";

describe("tokenSecretSql", () => {
  it("scopes the secret to the endpoint", () => {
    expect(tokenSecretSql("ws://h:1", "t")).toBe(
      "CREATE OR REPLACE SECRET n6k_6e366b3a2f2f683a31 (TYPE n6k, TOKEN 't', SCOPE 'n6k://h:1')",
    );
  });

  it("escapes quotes in the token", () => {
    expect(tokenSecretSql("n6k://h:1", "a'b")).toContain("TOKEN 'a''b'");
  });

  it("names equal endpoints alike and different ones apart", () => {
    const name = (url: string) => tokenSecretSql(url, "t").split(" ")[4];
    expect(name("ws://h")).toBe(name("n6k://h:80"));
    expect(name("n6k://h:1")).not.toBe(name("n6k://h:2"));
  });
});
