import { beforeEach, describe, expect, it } from "vitest";
import { InMemoryDedupStore } from "../src/dedup.js";
import { encodeEvent, PermanentFailure, type PipelineEvent } from "../src/event.js";
import { Metrics } from "../src/metrics.js";
import { EventProcessor, type Logger } from "../src/processor.js";
import type { DeadLetterSink, EventHandler, SourceRecord } from "../src/record.js";
import { RetryPolicy } from "../src/retry.js";

const silent: Logger = { info() {}, warn() {}, error() {} };
const event = (id: string): PipelineEvent => ({ id, type: "t", key: "k", payload: "p", occurredAtMs: 1 });
const record = (value: string | null, offset = "0"): SourceRecord => ({
  topic: "events", partition: 0, offset, key: "k", value,
});

describe("EventProcessor", () => {
  let metrics: Metrics;
  let dedup: InMemoryDedupStore;
  let sleeps: number[];
  let dead: Array<{ reason: string; attempts: number }>;

  const sink: DeadLetterSink = {
    async send(_r, reason, _c, attempts) {
      dead.push({ reason, attempts });
    },
  };

  const processor = (handler: EventHandler, deadLetters: DeadLetterSink = sink) =>
    new EventProcessor({
      handler, dedup, deadLetters, metrics, logger: silent,
      retryPolicy: new RetryPolicy(3, 100, 1000),
      sleep: async (ms) => { sleeps.push(ms); },
    });

  beforeEach(() => {
    metrics = new Metrics();
    dedup = new InMemoryDedupStore(100);
    sleeps = [];
    dead = [];
  });

  it("processes a valid event", async () => {
    const handled: string[] = [];
    const p = processor((e) => { handled.push(e.id); });
    expect(await p.process(record(encodeEvent(event("a"))))).toBe("processed");
    expect(handled).toEqual(["a"]);
    expect(metrics.processed).toBe(1);
  });

  it("skips a duplicate without calling the handler", async () => {
    let calls = 0;
    const p = processor(() => { calls++; });
    await p.process(record(encodeEvent(event("a"))));
    expect(await p.process(record(encodeEvent(event("a")), "1"))).toBe("duplicate");
    expect(calls).toBe(1);
    expect(metrics.duplicates).toBe(1);
  });

  it("retries a transient failure with backoff, then succeeds", async () => {
    let calls = 0;
    const p = processor(() => { if (++calls < 3) throw new Error("boom"); });
    expect(await p.process(record(encodeEvent(event("a"))))).toBe("processed");
    expect(calls).toBe(3);
    expect(sleeps).toEqual([100, 200]);
    expect(metrics.retries).toBe(2);
    expect(dead).toEqual([]);
  });

  it("dead-letters after retries are exhausted", async () => {
    const p = processor(() => { throw new Error("always"); });
    expect(await p.process(record(encodeEvent(event("a"))))).toBe("dead-lettered");
    expect(dead).toEqual([{ reason: "retries-exhausted", attempts: 3 }]);
    expect(dedup.seen("a")).toBe(true); // a redelivery will not be dead-lettered twice
  });

  it("skips retries on a permanent failure", async () => {
    let calls = 0;
    const p = processor(() => { calls++; throw new PermanentFailure("bad input"); });
    expect(await p.process(record(encodeEvent(event("a"))))).toBe("dead-lettered");
    expect(calls).toBe(1);
    expect(dead).toEqual([{ reason: "permanent-failure", attempts: 1 }]);
    expect(sleeps).toEqual([]);
  });

  it("sends undecodable records straight to the dead-letter topic", async () => {
    let calls = 0;
    const p = processor(() => { calls++; });
    expect(await p.process(record("{not json"))).toBe("dead-lettered");
    expect(await p.process(record(null, "1"))).toBe("dead-lettered");
    expect(await p.process(record('{"type":"x"}', "2"))).toBe("dead-lettered"); // no id
    expect(calls).toBe(0);
    expect(dead.map((d) => d.reason)).toEqual(["undecodable", "undecodable", "undecodable"]);
  });

  it("propagates a dead-letter failure so the offset is not committed", async () => {
    const failing: DeadLetterSink = { send: async () => { throw new Error("dlq unavailable"); } };
    const p = processor(() => { throw new PermanentFailure("bad"); }, failing);
    await expect(p.process(record(encodeEvent(event("a"))))).rejects.toThrow("dlq unavailable");
    expect(metrics.deadLettered).toBe(0);
    expect(dedup.seen("a")).toBe(false);
  });
});
