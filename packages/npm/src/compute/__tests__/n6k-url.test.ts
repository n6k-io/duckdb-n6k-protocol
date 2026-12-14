import { describe, expect, it } from "bun:test";
import { endpointKey, parseN6kUrl, toWsUrl } from "../n6k-url";

describe("parseN6kUrl", () => {
  it.each([
    ["n6k://h:1", false],
    ["n6ks://h:1", true],
    ["http://h:1", false],
    ["https://h:1", true],
    ["ws://h:1", false],
    ["wss://h:1", true],
    ["h:1", false],
  ])("reads the scheme of %s", (url, secure) => {
    expect(parseN6kUrl(url)).toEqual({
      secure,
      host: "h",
      port: "1",
      prefix: "",
    });
  });

  it("lowercases the host, canonicalises the port and trims the prefix", () => {
    expect(parseN6kUrl("n6k://Host.Example:0080/a/b//")).toEqual({
      secure: false,
      host: "host.example",
      port: "80",
      prefix: "/a/b",
    });
  });

  it("keeps an IPv6 host's brackets", () => {
    expect(parseN6kUrl("n6k://[::1]:9")).toMatchObject({
      host: "[::1]",
      port: "9",
    });
  });

  it.each([
    ["ftp://h", "unknown scheme"],
    ["n6k://", "no host"],
    ["n6k://h:x", "malformed port"],
    ["n6k://h:70000", "port out of range"],
    ["n6k://h?q=1", "contains '?'"],
    ["n6k://u@h", "host contains '@'"],
  ])("rejects %s", (url, why) => {
    expect(() => parseN6kUrl(url)).toThrow(`n6k: invalid URL '${url}': ${why}`);
  });
});

describe("toWsUrl", () => {
  it.each([
    ["n6k://h:1", "ws://h:1/ws"],
    ["n6ks://h", "wss://h/ws"],
    ["https://h/p", "wss://h/p/ws"],
    ["ws://h:1/p/", "ws://h:1/p/ws"],
  ])("maps %s to %s", (url, ws) => {
    expect(toWsUrl(url)).toBe(ws);
  });
});

describe("endpointKey", () => {
  it("fills in the default port so equal servers share a key", () => {
    expect(endpointKey("ws://h")).toBe("n6k://h:80");
    expect(endpointKey("n6k://h:80")).toBe("n6k://h:80");
    expect(endpointKey("https://h/p")).toBe("n6ks://h:443/p");
  });
});
