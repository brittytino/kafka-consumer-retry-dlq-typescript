import { randomUUID } from "node:crypto";
import { InMemoryDedupStore } from "./dedup.js";
import { encodeEvent, PermanentFailure, type PipelineEvent } from "./event.js";
import { createKafka, createProducer, KafkaDeadLetterSink, startPipeline } from "./kafka.js";
import { Metrics } from "./metrics.js";
import { EventProcessor } from "./processor.js";
import type { EventHandler } from "./record.js";
import { RetryPolicy, systemSleep } from "./retry.js";

/**
 * Demo entry point:  tsx src/main.ts consume | produce
 * Environment: KAFKA_BOOTSTRAP (localhost:9092), EVENTS_TOPIC (events), DLQ_TOPIC (events.dlq), GROUP_ID (pipeline).
 */
const env = (name: string, fallback: string) => process.env[name]?.trim() || fallback;
const bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092");
const topic = env("EVENTS_TOPIC", "events");
const dlqTopic = env("DLQ_TOPIC", "events.dlq");

/** Payload "poison" is unrecoverable, "flaky-*" fails twice then succeeds, anything else just works. */
function demoHandler(): EventHandler {
  const failures = new Map<string, number>();
  return (event) => {
    if (event.payload === "poison") throw new PermanentFailure("poison payload");
    if (event.payload.startsWith("flaky")) {
      const n = (failures.get(event.id) ?? 0) + 1;
      failures.set(event.id, n);
      if (n <= 2) throw new Error("downstream unavailable");
    }
    console.log(`INFO  handled event ${event.id} type=${event.type} key=${event.key} payload=${event.payload}`);
  };
}

async function consume(): Promise<void> {
  const kafka = createKafka(bootstrap, "pipeline-consumer");
  const dlqProducer = createProducer(kafka);
  await dlqProducer.connect();
  const metrics = new Metrics();
  const processor = new EventProcessor({
    handler: demoHandler(),
    dedup: new InMemoryDedupStore(100_000),
    deadLetters: new KafkaDeadLetterSink(dlqProducer, dlqTopic),
    retryPolicy: new RetryPolicy(4, 200, 5_000),
    sleep: systemSleep,
    metrics,
  });
  const pipeline = await startPipeline(kafka, processor, topic, env("GROUP_ID", "pipeline"));
  console.log(`INFO  consuming ${topic} (dead letters -> ${dlqTopic}), Ctrl+C to stop`);

  const shutdown = async () => {
    await pipeline.stop();
    await dlqProducer.disconnect();
    console.log(`INFO  final metrics: ${metrics}`);
    process.exit(0);
  };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
}

async function produce(): Promise<void> {
  const kafka = createKafka(bootstrap, "pipeline-producer");
  const producer = createProducer(kafka);
  await producer.connect();
  const make = (key: string, type: string, payload: string, id = randomUUID()): PipelineEvent => ({
    id, type, key, payload, occurredAtMs: Date.now(),
  });
  const duplicateId = randomUUID();
  const events = [
    make("user-1", "order.created", "hello"),
    make("user-2", "order.created", "flaky-1"),
    make("user-1", "order.paid", "pay", duplicateId),
    make("user-1", "order.paid", "pay", duplicateId), // redelivery
    make("user-3", "order.created", "poison"),
  ];
  const messages = events.map((e) => ({ key: e.key, value: encodeEvent(e) }));
  messages.push({ key: "user-4", value: "{not json" }); // undecodable
  await producer.send({ topic, messages });
  await producer.disconnect();
  console.log("INFO  produced 6 records (1 duplicate, 1 flaky, 1 poison, 1 malformed)");
}

const mode = process.argv[2] ?? "consume";
if (mode === "consume") await consume();
else if (mode === "produce") await produce();
else {
  console.error("usage: consume | produce");
  process.exit(2);
}
