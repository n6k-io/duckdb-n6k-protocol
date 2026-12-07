import {
  createCatalogStore,
  type CatalogInputs,
} from "./attach/catalog-states";
import { borrow, type ConnectionLike } from "./connection-shape";
import { parseSqlTables } from "./metadata/parse-sql-tables";
import { splitStatements } from "./metadata/split-statements";
import { describeN6kTable } from "./metadata/table-describe";

const NO_INPUTS: CatalogInputs = { invalidations: {}, errors: {} };
const unsubscribe = () => {};

// SSR/native: one connection the caller owns, its catalogs already attached.
// Catalog states are pinned to a fresh N6kDuckDB's so read keys match the client's and hydrated reads hit.
export function serverN6k(
  conn: ConnectionLike,
  aliases: readonly string[] = [],
) {
  return {
    connect: async () => borrow(conn),
    metadataFns: {
      tablesOf: parseSqlTables,
      tableMeta: describeN6kTable,
      splitStatements,
      catalogs: createCatalogStore(
        () => unsubscribe,
        aliases,
        () => NO_INPUTS,
      ),
    },
  };
}
