import { KafkaJS } from "@confluentinc/kafka-javascript";
import { createBatchHandler } from "./batch.js";
import type { EventProcessor } from "./processor.js";
import type { DeadLetterSink, SourceRecord } from "./record.js";

export function createKafka(bootstrap: string, clientId: string) {
  return new KafkaJS.Kafka({ kafkaJS: { clientId, brokers: bootstrap.split(",") } });
}

/** Idempotent, acks=all producer: no duplicates or reordering on producer-side retries. */
export function createProducer(kafka: KafkaJS.Kafka): KafkaJS.Producer {
  return kafka.producer({ kafkaJS: { idempotent: true, acks: -1 } });
}

/**
 * Publishes the original, untouched value to the dead-letter topic with diagnostic headers.
 * `send` resolves only after the broker acknowledged, so the source offset can be committed safely.
 */
export class KafkaDeadLetterSink implements DeadLetterSink {
  constructor(
    private readonly producer: KafkaJS.Producer,
    private readonly topic: string,
  ) {}

  async send(original: SourceRecord, reason: string, cause: unknown, attempts: number): Promise<void> {
    await this.producer.send({
      topic: this.topic,
      messages: [
        {
          key: original.key,
          value: original.value,
          headers: {
            "dlq.reason": reason,
            "dlq.exception": cause instanceof Error ? `${cause.name}: ${cause.message}` : String(cause ?? ""),
            "dlq.source.topic": original.topic,
            "dlq.source.partition": String(original.partition),
            "dlq.source.offset": original.offset,
            "dlq.attempts": String(attempts),
          },
        },
      ],
    });
  }
}

export interface RunningPipeline {
  stop(): Promise<void>;
}

/** Starts consuming `topic` with manual offset management. */
export async function startPipeline(
  kafka: KafkaJS.Kafka,
  processor: EventProcessor,
  topic: string,
  groupId: string,
): Promise<RunningPipeline> {
  const consumer = kafka.consumer({ kafkaJS: { groupId, fromBeginning: true, autoCommit: false } });
  await consumer.connect();
  await consumer.subscribe({ topic });
  await consumer.run({
    eachBatchAutoResolve: false,
    eachBatch: createBatchHandler(processor) as unknown as KafkaJS.EachBatchHandler,
  });
  return { stop: () => consumer.disconnect() };
}
