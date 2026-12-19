import { describe, expect, it } from "vitest";
import { createBatchHandler, type BatchPayload } from "../src/batch.js";
import { InMemoryDedupStore } from "../src/dedup.js";
import { encodeEvent, PermanentFailure } from "../src/event.js";
import { Metrics } from "../src/metrics.js";
import { EventProcessor } from "../src/processor.js";
import type { DeadLetterSink, EventHandler } from "../src/record.js";
import { RetryPolicy } from "../src/retry.js";

function fakePayload(count: number) {
  const resolved: string[] = [];
  let commits = 0;
  const messages = Array.from({ length: count }, (_, i) => ({
    offset: String(i),
    key: Buffer.from("k"),
    value: Buffer.from(encodeEvent({ id: `id-${i}`, type: "t", key: "k", payload: `p${i}`, occurredAtMs: 1 })),
  }));
  const payload: BatchPayload = {
    batch: { topic: "events", partition: 0, messages },
    resolveOffset: (o) => { resolved.push(o); },
    heartbeat: async () => {},
    commitOffsetsIfNecessary: async () => { commits++; },
    isRunning: () => true,
    isStale: () => false,
  };
  return { payload, resolved, commits: () => commits };
}

const handlerFor = (handler: EventHandler, deadLetters: DeadLetterSink) =>
  createBatchHandler(
    new EventProcessor({
      handler, deadLetters,
      dedup: new InMemoryDedupStore(100),
      metrics: new Metrics(),
      retryPolicy: new RetryPolicy(2, 1, 1),
      sleep: async () => {},
      logger: { info() {}, warn() {}, error() {} },
    }),
  );

const okSink: DeadLetterSink = { send: async () => {} };
const downSink: DeadLetterSink = { send: async () => { throw new Error("dlq down"); } };

describe("batch handler", () => {
  it("resolves offsets in order and commits after the batch", async () => {
    const { payload, resolved, commits } = fakePayload(3);
    const handled: string[] = [];
    await handlerFor((e) => { handled.push(e.id); }, okSink)(payload);
    expect(handled).toEqual(["id-0", "id-1", "id-2"]);
    expect(resolved).toEqual(["0", "1", "2"]);
    expect(commits()).toBe(1);
  });

  it("resolves dead-lettered records too", async () => {
    const { payload, resolved } = fakePayload(2);
    await handlerFor(() => { throw new PermanentFailure("bad"); }, okSink)(payload);
    expect(resolved).toEqual(["0", "1"]);
  });

  it("commits only earlier records and rethrows when dead-lettering fails", async () => {
    const { payload, resolved, commits } = fakePayload(3);
    const handled: string[] = [];
    const run = handlerFor((e) => {
      if (e.id === "id-1") throw new PermanentFailure("bad");
      handled.push(e.id);
    }, downSink)(payload);
    await expect(run).rejects.toThrow("dlq down");
    expect(handled).toEqual(["id-0"]); // nothing after the failing record was processed
    expect(resolved).toEqual(["0"]); // only id-0 is committed
    expect(commits()).toBe(1);
  });

  it("resolves nothing when the first record fails", async () => {
    const { payload, resolved } = fakePayload(1);
    await expect(handlerFor(() => { throw new PermanentFailure("bad"); }, downSink)(payload)).rejects.toThrow();
    expect(resolved).toEqual([]);
  });

  it("stops early when the consumer is no longer running", async () => {
    const { payload, resolved } = fakePayload(3);
    let running = true;
    payload.isRunning = () => running;
    const handler = handlerFor(() => { running = false; }, okSink);
    await handler(payload);
    expect(resolved).toEqual(["0"]);
  });
});
