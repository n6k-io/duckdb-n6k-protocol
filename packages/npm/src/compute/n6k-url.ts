// Mirrors ParseN6kEndpoint (src/n6k_client/n6k_endpoint.cpp): the browser and compute paths must agree with the
// extension on which urls name the same server.

export type N6kEndpoint = {
  secure: boolean;
  host: string;
  port: string;
  prefix: string;
};

const SCHEMES: ReadonlyArray<[string, boolean]> = [
  ["n6ks://", true],
  ["n6k://", false],
  ["https://", true],
  ["http://", false],
  ["wss://", true],
  ["ws://", false],
];

function invalid(url: string, why: string): never {
  throw new TypeError(`n6k: invalid URL '${url}': ${why}`);
}

function validateHost(url: string, host: string): void {
  if (host === "") invalid(url, "no host");
  const ipv6 = host.startsWith("[");
  if (ipv6 && (host.length < 3 || !host.endsWith("]"))) {
    invalid(url, "malformed IPv6 host");
  }
  const inner = ipv6 ? host.slice(1, -1) : host;
  const allowed = ipv6 ? /^[0-9a-fA-F:.]$/ : /^[A-Za-z0-9\-._]$/;
  for (const c of inner) {
    if (!allowed.test(c)) invalid(url, `host contains '${c}'`);
  }
}

function canonicalPort(url: string, port: string): string {
  if (port === "" || port.length > 5 || !/^\d+$/.test(port)) {
    invalid(url, "malformed port");
  }
  const value = Number(port);
  if (value < 1 || value > 65_535) invalid(url, "port out of range");
  return String(value);
}

export function parseN6kUrl(url: string): N6kEndpoint {
  let secure = false;
  let rest = url;
  const scheme = SCHEMES.find(([prefix]) => url.startsWith(prefix));
  if (scheme) {
    secure = scheme[1];
    rest = url.slice(scheme[0].length);
  } else if (rest.includes("://")) {
    invalid(url, "unknown scheme");
  }
  for (const c of rest) {
    if (c === "?" || c === "#" || c === "\\" || /\s/.test(c) || c < " ") {
      invalid(url, `contains '${c}'`);
    }
  }
  const slash = rest.indexOf("/");
  const authority = slash === -1 ? rest : rest.slice(0, slash);
  const prefix = slash === -1 ? "" : rest.slice(slash).replace(/\/+$/, "");

  let host = authority;
  let port: string | undefined;
  if (authority.startsWith("[")) {
    const close = authority.indexOf("]");
    if (close === -1) invalid(url, "malformed IPv6 host");
    host = authority.slice(0, close + 1);
    const after = authority.slice(close + 1);
    if (after !== "") {
      if (!after.startsWith(":")) invalid(url, "malformed IPv6 host");
      port = after.slice(1);
    }
  } else {
    const colon = authority.indexOf(":");
    if (colon !== -1) {
      host = authority.slice(0, colon);
      port = authority.slice(colon + 1);
    }
  }
  validateHost(url, host);
  return {
    secure,
    host: host.toLowerCase(),
    port: port === undefined ? "" : canonicalPort(url, port),
    prefix,
  };
}

// The extension's WsUrlFromBaseUrl (connection_hub.cpp) applied to the parsed endpoint, so the host is lowercased and
// the port canonical where the extension keeps `url`'s spelling.
export function toWsUrl(url: string): string {
  const e = parseN6kUrl(url);
  const port = e.port === "" ? "" : `:${e.port}`;
  return `${e.secure ? "wss" : "ws"}://${e.host}${port}${e.prefix}/ws`;
}

// Equal for every url that names the same server: SecretLookupKey (n6k_endpoint.cpp) without its trailing slash.
export function endpointKey(url: string): string {
  const e = parseN6kUrl(url);
  const port = e.port === "" ? (e.secure ? "443" : "80") : e.port;
  return `${e.secure ? "n6ks" : "n6k"}://${e.host}:${port}${e.prefix}`;
}
