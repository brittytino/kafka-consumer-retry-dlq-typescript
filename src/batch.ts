import type { EventProcessor } from "./processor.js";
import type { SourceRecord } from "./record.js";

/** The subset of a Kafka consumer's `eachBatch` payload this pipeline uses. */
export interface BatchPayload {
  batch: {
    topic: string;
    partition: number;
    messages: Array<{ offset: string; key: Buffer | null; value: Buffer | null }>;
  };
  resolveOffset(offset: string): void;
  heartbeat(): Promise<void>;
  commitOffsetsIfNecessary(): Promise<void>;
  isRunning(): boolean;
  isStale(): boolean;
}

/**
 * Processes one partition's batch in order. An offset is resolved (and so committed) only after its
 * record was processed, skipped as a duplicate, or durably dead-lettered.
 *
 * If a record fails outright (for example the dead-letter topic is unreachable) everything before it is
 * committed and the error is rethrown: the client then redelivers from the failed record, so nothing is
 * skipped and nothing after it on that partition is processed early.
 */
export function createBatchHandler(processor: EventProcessor): (payload: BatchPayload) => Promise<void> {
  return async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary, isRunning, isStale }) => {
    for (const message of batch.messages) {
      if (!isRunning() || isStale()) break;
      const record: SourceRecord = {
        topic: batch.topic,
        partition: batch.partition,
        offset: message.offset,
        key: message.key?.toString("utf8") ?? null,
        value: message.value?.toString("utf8") ?? null,
      };
      try {
        await processor.process(record);
      } catch (err) {
        await commitOffsetsIfNecessary();
        throw err;
      }
      resolveOffset(message.offset);
      await heartbeat();
    }
    await commitOffsetsIfNecessary();
  };
}
