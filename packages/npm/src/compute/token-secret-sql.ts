import { endpointKey } from "./n6k-url";

const quote = (s: string) => `'${s.replaceAll("'", "''")}'`;

// Hex keeps the name a bare identifier and distinct per endpoint.
function secretName(key: string): string {
  const hex = Array.from(new TextEncoder().encode(key), (b) =>
    b.toString(16).padStart(2, "0"),
  ).join("");
  return `n6k_${hex}`;
}

export function tokenSecretSql(url: string, token: string): string {
  const key = endpointKey(url);
  return `CREATE OR REPLACE SECRET ${secretName(key)} (TYPE n6k, TOKEN ${quote(token)}, SCOPE ${quote(key)})`;
}
