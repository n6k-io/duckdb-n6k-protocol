import type { SocketToken } from "../sockets/sockets";

// `url` is any form the extension's ATTACH accepts: n6k(s)://, http(s)://, ws(s)://.
export type Source = {
  alias: string;
  url: string;
  catalog: string;
  token?: SocketToken;
};

export type Compute = { url: string; catalog: string; token?: SocketToken };
