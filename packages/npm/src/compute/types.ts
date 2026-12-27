import type { SocketToken } from "../sockets/sockets";

// `url` is any form parseN6kUrl accepts.
export type Source = {
  alias: string;
  url: string;
  catalog: string;
  token?: SocketToken;
};

// Without `catalog`, the first the server lists that opens.
export type Compute = { url: string; catalog?: string; token?: SocketToken };
