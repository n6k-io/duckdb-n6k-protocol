export {
  openN6kControl,
  type N6kControl,
  type N6kControlOptions,
} from "./n6k-control";
export {
  connectN6kSocket,
  HelloRefusedError,
  type N6kSocket,
} from "./n6k-socket";
export {
  JsonRpcError,
  type JsonRpcCallOptions,
  type JsonRpcClient,
} from "./jsonrpc";
export { browserDuckDBSupported, createDuckDB } from "./create-duckdb";
export type { DuckDBInstance } from "./create-duckdb";
export { N6kDuckDB } from "./n6k-duckdb";
export type {
  N6kDuckDBOptions,
  N6kDuckDBSnapshot,
  N6kDuckDBStatus,
} from "./n6k-duckdb";
export { N6K_VERSION } from "./version";
export type { N6kMetadataFns } from "./n6k-duckdb";
export type { WsStatus } from "./types";
export { serverN6k } from "./server-n6k";
export type { SocketSpec, SocketToken } from "./sockets/sockets";
export type { DatabaseSpec } from "./attach/database-spec";
export { makeConfig, renderAttachSql } from "./attach/attachment";
export type { AttachConfig, AttachOptions } from "./attach/attachment";
export type { CatalogState, CatalogStore } from "./attach/catalog-states";
export { parseSqlTables } from "./metadata/parse-sql-tables";
export type {
  PrivilegeType,
  TableRef,
  TableRefType,
} from "./metadata/parse-sql-tables";
export { splitStatements } from "./metadata/split-statements";
export type { SplitStatement } from "./metadata/split-statements";
export { describeN6kTable } from "./metadata/table-describe";
export type {
  ColumnMeta,
  TableIdent,
  TableMeta,
} from "./metadata/table-describe";
export type {
  ArrowLikeBatch,
  ArrowLikeResult,
  ConnectionLike,
  StreamReader,
} from "./connection-shape";
export { openBrowserOrComputeDuckDB } from "./compute/open-browser-or-compute-duckdb";
export type {
  OpenBrowserOrComputeOptions,
  OpenedDuckDB,
} from "./compute/open-browser-or-compute-duckdb";
export type { Compute, Source } from "./compute/types";
