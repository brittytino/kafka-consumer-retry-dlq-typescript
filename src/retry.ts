/** Exponential backoff: base, 2*base, 4*base ... capped at `maxDelayMs`. */
export class RetryPolicy {
  constructor(
    readonly maxAttempts: number,
    readonly baseDelayMs: number,
    readonly maxDelayMs: number,
  ) {
    if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
      throw new RangeError("maxAttempts must be an integer >= 1");
    }
  }

  /** Delay to wait after the given failed attempt (1-based). */
  delayFor(failedAttempt: number): number {
    const factor = 2 ** Math.min(failedAttempt - 1, 30);
    return Math.max(0, Math.min(this.maxDelayMs, this.baseDelayMs * factor));
  }
}

export type Sleeper = (ms: number) => Promise<void>;

export const systemSleep: Sleeper = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
