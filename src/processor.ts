import { decodeEvent, PermanentFailure } from "./event.js";
import type { DedupStore } from "./dedup.js";
import type { Metrics } from "./metrics.js";
import type { DeadLetterSink, EventHandler, SourceRecord } from "./record.js";
import { type RetryPolicy, type Sleeper } from "./retry.js";

export type Outcome = "processed" | "duplicate" | "dead-lettered";

export interface Logger {
  info(msg: string): void;
  warn(msg: string): void;
  error(msg: string): void;
}

export const consoleLogger: Logger = {
  info: (m) => console.log(`INFO  ${m}`),
  warn: (m) => console.warn(`WARN  ${m}`),
  error: (m) => console.error(`ERROR ${m}`),
};

export interface ProcessorDeps {
  handler: EventHandler;
  dedup: DedupStore;
  deadLetters: DeadLetterSink;
  retryPolicy: RetryPolicy;
  sleep: Sleeper;
  metrics: Metrics;
  logger?: Logger;
}

/**
 * Decides what happens to one record: skip duplicates, run the handler with retries,
 * or dead-letter. If dead-lettering itself fails the promise rejects and the caller
 * must NOT commit the record's offset, so it is redelivered.
 */
export class EventProcessor {
  private readonly log: Logger;

  constructor(private readonly deps: ProcessorDeps) {
    this.log = deps.logger ?? consoleLogger;
  }

  async process(record: SourceRecord): Promise<Outcome> {
    const { dedup, handler, retryPolicy, sleep, metrics } = this.deps;

    let event;
    try {
      event = decodeEvent(record.value);
    } catch (err) {
      await this.deadLetter(record, undefined, "undecodable", err, 0);
      return "dead-lettered";
    }

    if (await dedup.seen(event.id)) {
      metrics.duplicates++;
      this.log.info(`skipping duplicate event ${event.id}`);
      return "duplicate";
    }

    let last: unknown;
    let attempt = 0;
    while (attempt < retryPolicy.maxAttempts) {
      attempt++;
      try {
        await handler(event);
        await dedup.markProcessed(event.id);
        metrics.processed++;
        return "processed";
      } catch (err) {
        last = err;
        if (err instanceof PermanentFailure) break;
        if (attempt < retryPolicy.maxAttempts) {
          metrics.retries++;
          this.log.warn(`event ${event.id} failed attempt ${attempt}/${retryPolicy.maxAttempts}: ${String(err)}`);
          await sleep(retryPolicy.delayFor(attempt));
        }
      }
    }
    const reason = last instanceof PermanentFailure ? "permanent-failure" : "retries-exhausted";
    await this.deadLetter(record, event.id, reason, last, attempt);
    return "dead-lettered";
  }

  private async deadLetter(
    record: SourceRecord,
    eventId: string | undefined,
    reason: string,
    cause: unknown,
    attempts: number,
  ): Promise<void> {
    await this.deps.deadLetters.send(record, reason, cause, attempts);
    if (eventId !== undefined) await this.deps.dedup.markProcessed(eventId);
    this.deps.metrics.deadLettered++;
    this.log.error(`dead-lettered ${record.topic}-${record.partition}@${record.offset} reason=${reason}`);
  }
}
