import { describe, expect, it } from "vitest";
import { InMemoryDedupStore } from "../src/dedup.js";
import { decodeEvent, encodeEvent, PermanentFailure } from "../src/event.js";
import { RetryPolicy } from "../src/retry.js";

describe("RetryPolicy", () => {
  it("backs off exponentially and caps", () => {
    const p = new RetryPolicy(10, 100, 500);
    expect([1, 2, 3, 4].map((n) => p.delayFor(n))).toEqual([100, 200, 400, 500]);
    expect(p.delayFor(60)).toBe(500); // huge attempt numbers must not overflow
  });

  it("rejects invalid attempts", () => {
    expect(() => new RetryPolicy(0, 1, 1)).toThrow(RangeError);
  });
});

describe("InMemoryDedupStore", () => {
  it("evicts the least recently used id", () => {
    const s = new InMemoryDedupStore(2);
    s.markProcessed("a");
    s.markProcessed("b");
    expect(s.seen("a")).toBe(true); // refreshes a, so b is eldest
    s.markProcessed("c");
    expect(s.seen("a")).toBe(true);
    expect(s.seen("b")).toBe(false);
    expect(s.seen("c")).toBe(true);
  });
});

describe("event codec", () => {
  it("round-trips", () => {
    const e = { id: "1", type: "type", key: "key", payload: "payload", occurredAtMs: 42 };
    expect(decodeEvent(encodeEvent(e))).toEqual(e);
  });

  it("rejects garbage, null, non-objects and missing ids as permanent failures", () => {
    for (const bad of ["nope", null, "42", "[]", '{"type":"x"}', '{"id":"  "}']) {
      expect(() => decodeEvent(bad), String(bad)).toThrow(PermanentFailure);
    }
  });
});
