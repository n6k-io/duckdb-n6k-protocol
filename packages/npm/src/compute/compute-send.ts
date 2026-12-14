import { type RecordBatch, RecordBatchReader } from "apache-arrow";
import type { ArrowLikeBatch, StreamReader } from "../connection-shape";
import { planBatch } from "./duckdb-arrow-types";
import { FT, OP } from "../protocol-generated";
import { frameError, type ComputeSession } from "./compute-session";

export type ComputeStream = StreamReader & {
  cancel(): Promise<void>;
  // Settles when iteration ends (drained, thrown or returned) or cancel() is called; never for a stream nobody
  // iterates.
  readonly finished: Promise<void>;
};

const EOS = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];

function isEndOfStream(body: Uint8Array): boolean {
  return body.byteLength === EOS.length && EOS.every((b, i) => body[i] === b);
}

// QUERY as a stream: one batch per chunk, one CREDIT per chunk the reader has taken (as the native client does).
export async function openStream(
  session: ComputeSession,
  sql: string,
): Promise<ComputeStream> {
  const channel = await session.request({ op: OP.QUERY, sql });
  let done!: () => void;
  const finished = new Promise<void>((resolve) => {
    done = resolve;
  });
  const finish = () => {
    channel.finish();
    done();
  };

  async function* bytes(): AsyncGenerator<Uint8Array> {
    for (;;) {
      const { header, body } = await channel.next();
      switch (header.t) {
        case FT.RESP_SCHEMA: {
          if (body.byteLength > 0) yield body;
          break;
        }
        case FT.RESP_CHUNK: {
          if (body.byteLength > 0) yield body;
          if (!isEndOfStream(body)) channel.credit(1);
          break;
        }
        case FT.RESP_END: {
          return;
        }
        case FT.ERR: {
          throw frameError(header);
        }
      }
    }
  }

  let reader: AsyncIterable<ArrowLikeBatch>;
  try {
    reader = (await RecordBatchReader.from(
      bytes(),
    )) as unknown as AsyncIterable<ArrowLikeBatch>;
  } catch (error) {
    finish();
    throw error;
  }

  async function* batches(): AsyncGenerator<ArrowLikeBatch> {
    let schema: unknown;
    let plan: ReturnType<typeof planBatch>;
    try {
      for await (const batch of reader) {
        const raw = batch as unknown as RecordBatch;
        if (raw.schema !== schema) {
          schema = raw.schema;
          plan = planBatch(raw.schema);
        }
        yield (plan ? plan(raw) : raw) as unknown as ArrowLikeBatch;
      }
    } finally {
      finish();
    }
  }

  const iterator = batches();
  return {
    [Symbol.asyncIterator]: () => iterator,
    cancel: async () => {
      channel.cancel();
      done();
    },
    finished,
  };
}
