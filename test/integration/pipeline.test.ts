import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { InMemoryDedupStore } from "../../src/dedup.js";
import { encodeEvent, PermanentFailure } from "../../src/event.js";
import { createKafka, createProducer, KafkaDeadLetterSink, startPipeline } from "../../src/kafka.js";
import { Metrics } from "../../src/metrics.js";
import { EventProcessor } from "../../src/processor.js";
import type { DeadLetterSink, SourceRecord } from "../../src/record.js";
import { RetryPolicy } from "../../src/retry.js";

/**
 * Runs against a real broker:  docker compose up -d && npm run test:integration
 * Set KAFKA_BOOTSTRAP to point somewhere else.
 */
const bootstrap = process.env.KAFKA_BOOTSTRAP ?? "localhost:9092";
const quiet = { info() {}, warn() {}, error() {} };

async function waitFor(check: () => boolean, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for condition");
    await new Promise((r) => setTimeout(r, 100));
  }
}

describe("pipeline against a real Kafka broker", () => {
  it("survives an unavailable dead-letter topic without skipping or reordering records", async () => {
    const run = randomUUID().slice(0, 8);
    const topic = `it-events-${run}`;
    const dlqTopic = `it-events-dlq-${run}`;
    const kafka = createKafka(bootstrap, `it-${run}`);

    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({
      topics: [
        { topic, numPartitions: 1 },
        { topic: dlqTopic, numPartitions: 1 },
      ],
    });
    await admin.disconnect();

    const producer = createProducer(kafka);
    await producer.connect();

    // The dead-letter sink fails twice (as if the DLQ were unreachable), then recovers.
    const realSink = new KafkaDeadLetterSink(producer, dlqTopic);
    let sinkFailures = 2;
    const flakySink: DeadLetterSink = {
      async send(original: SourceRecord, reason, cause, attempts) {
        if (sinkFailures-- > 0) throw new Error("dlq unavailable");
        await realSink.send(original, reason, cause, attempts);
      },
    };

    const handled: string[] = [];
    const metrics = new Metrics();
    const processor = new EventProcessor({
      handler: (e) => {
        if (e.payload === "poison") throw new PermanentFailure("poison");
        handled.push(e.payload);
      },
      dedup: new InMemoryDedupStore(100),
      deadLetters: flakySink,
      retryPolicy: new RetryPolicy(2, 1, 1),
      sleep: async () => {},
      metrics,
      logger: quiet,
    });

    const mk = (payload: string) => ({
      key: "k", // one key, so one partition: ordering is meaningful
      value: encodeEvent({ id: randomUUID(), type: "t", key: "k", payload, occurredAtMs: Date.now() }),
    });
    await producer.send({ topic, messages: [mk("first"), mk("poison"), mk("third")] });

    const pipeline = await startPipeline(kafka, processor, topic, `it-group-${run}`);
    try {
      await waitFor(() => handled.length >= 2 && metrics.deadLettered >= 1, 60_000);
    } finally {
      await pipeline.stop();
    }

    expect(handled).toEqual(["first", "third"]); // each exactly once, in order
    expect(metrics.deadLettered).toBe(1);
    expect(sinkFailures).toBeLessThan(0); // the failing path really ran

    // The poison record reached the dead-letter topic exactly once, with diagnostics.
    const consumer = kafka.consumer({ kafkaJS: { groupId: `it-dlq-${run}`, fromBeginning: true } });
    await consumer.connect();
    await consumer.subscribe({ topic: dlqTopic });
    const seen: Array<{ reason: string | undefined }> = [];
    await consumer.run({
      eachMessage: async ({ message }) => {
        seen.push({ reason: message.headers?.["dlq.reason"]?.toString() });
      },
    });
    await waitFor(() => seen.length >= 1, 30_000);
    await new Promise((r) => setTimeout(r, 1500)); // give a duplicate a chance to show up
    await consumer.disconnect();
    await producer.disconnect();
    expect(seen).toEqual([{ reason: "permanent-failure" }]);
  }, 120_000);
});
