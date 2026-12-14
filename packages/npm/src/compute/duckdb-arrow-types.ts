// The n6k server encodes with arrow_lossless_conversion; apache-arrow JS returns DuckDB's extension columns as raw
// storage. Rewrite them into what duckdb-wasm's lossy export produces, so compute results match the browser path.
import {
  Bool,
  type Data,
  type DataType,
  Decimal,
  Field,
  FixedSizeList,
  List,
  makeData,
  Map_,
  RecordBatch,
  Schema,
  Struct,
  TimeMicrosecond,
  Type,
  Utf8,
  vectorFromArray,
} from "apache-arrow";

type Rewrite = { field: Field; apply: (data: Data) => Data };

const TIME_TZ_OFFSET_BITS = 24n;

function extensionOf(field: Field): string | undefined {
  const name = field.metadata.get("ARROW:extension:name");
  if (name !== "arrow.opaque") return name;
  const meta = JSON.parse(field.metadata.get("ARROW:extension:metadata")!) as {
    vendor_name?: string;
    type_name?: string;
  };
  return `${meta.vendor_name}.${meta.type_name}`;
}

function aligned32(bytes: Uint8Array): Uint32Array {
  const src = bytes.byteOffset % 4 === 0 ? bytes : new Uint8Array(bytes);
  return new Uint32Array(src.buffer, src.byteOffset, src.byteLength / 4);
}

function rebuild<T extends DataType>(
  data: Data,
  type: T,
  value: (bytes: Uint8Array, i: number) => unknown,
): Data<T> {
  const stride = (data.type as { byteWidth?: number }).byteWidth ?? 1;
  const values = data.values as Uint8Array;
  const out: unknown[] = [];
  for (let i = 0; i < data.length; i++) {
    out.push(
      data.getValid(i)
        ? value(values.subarray(i * stride, (i + 1) * stride), i)
        : null,
    );
  }
  return vectorFromArray(out, type as never).data[0] as Data<T>;
}

function hugeintAsDecimal(data: Data): Data {
  return makeData({
    type: new Decimal(0, 38, 128),
    offset: data.offset,
    length: data.length,
    nullCount: data.nullCount,
    nullBitmap: data.nullBitmap,
    data: aligned32(data.values as Uint8Array),
  });
}

function uuidString(bytes: Uint8Array): string {
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join(
    "",
  );
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function timeTzMicros(bytes: Uint8Array): bigint {
  return (
    new DataView(bytes.buffer, bytes.byteOffset, 8).getBigUint64(0, true) >>
    TIME_TZ_OFFSET_BITS
  );
}

const LEAVES: Record<
  string,
  { type: () => DataType; apply: Rewrite["apply"] }
> = {
  "DuckDB.hugeint": {
    type: () => new Decimal(0, 38, 128),
    apply: hugeintAsDecimal,
  },
  "DuckDB.uhugeint": {
    type: () => new Decimal(0, 38, 128),
    apply: hugeintAsDecimal,
  },
  "arrow.uuid": {
    type: () => new Utf8(),
    apply: (d) => rebuild(d, new Utf8(), uuidString),
  },
  "arrow.bool8": {
    type: () => new Bool(),
    apply: (d) =>
      rebuild(d, new Bool(), (_, i) => (d.values as Int8Array)[i] !== 0),
  },
  "DuckDB.time_tz": {
    type: () => new TimeMicrosecond(),
    apply: (d) => rebuild(d, new TimeMicrosecond(), timeTzMicros),
  },
};

function withChildren(type: DataType, children: Field[]): DataType {
  switch (type.typeId) {
    case Type.Struct: {
      return new Struct(children);
    }
    case Type.List: {
      return new List(children[0]!);
    }
    case Type.FixedSizeList: {
      return new FixedSizeList((type as FixedSizeList).listSize, children[0]!);
    }
    case Type.Map: {
      return new Map_(children[0]! as never, (type as Map_).keysSorted);
    }
    default: {
      throw new Error(
        `n6k compute: DuckDB extension types inside ${type} are not supported`,
      );
    }
  }
}

function planField(field: Field): Rewrite | undefined {
  const ext = extensionOf(field);
  const leaf = ext === undefined ? undefined : LEAVES[ext];
  if (leaf) {
    return {
      field: new Field(field.name, leaf.type(), field.nullable),
      apply: leaf.apply,
    };
  }
  const kids = (field.type.children ?? []) as Field[];
  const plans = kids.map((kid) => planField(kid));
  if (plans.every((p) => p === undefined)) return undefined;
  const type = withChildren(
    field.type,
    plans.map((p, i) => p?.field ?? kids[i]!),
  );
  return {
    field: new Field(field.name, type, field.nullable, field.metadata),
    apply: (data) =>
      data.clone(
        type,
        undefined,
        undefined,
        undefined,
        undefined,
        data.children.map((c, i) => plans[i]?.apply(c) ?? c),
      ),
  };
}

// Undefined when no column needs rewriting.
export function planBatch(
  schema: Schema,
): ((batch: RecordBatch) => RecordBatch) | undefined {
  const root = planField(new Field("", new Struct(schema.fields), false));
  if (!root) return undefined;
  const out = new Schema((root.field.type as Struct).children, schema.metadata);
  return (batch) =>
    new RecordBatch(out, root.apply(batch.data) as Data<Struct>);
}
