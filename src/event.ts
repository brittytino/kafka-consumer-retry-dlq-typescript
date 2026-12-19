/** The unit of work flowing through the pipeline. `id` is the idempotency key. */
export interface PipelineEvent {
  id: string;
  type: string;
  key: string;
  payload: string;
  occurredAtMs: number;
}

/**
 * A failure that retrying cannot fix (malformed input, business-rule violation).
 * The processor dead-letters the record immediately instead of retrying.
 */
export class PermanentFailure extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "PermanentFailure";
  }
}

export function encodeEvent(event: PipelineEvent): string {
  return JSON.stringify(event);
}

/** Decoding problems are permanent failures: the same bytes will never decode later. */
export function decodeEvent(raw: string | null | undefined): PipelineEvent {
  if (raw == null) {
    throw new PermanentFailure("null record value");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    throw new PermanentFailure(`malformed JSON: ${(cause as Error).message}`, { cause });
  }
  if (typeof parsed !== "object" || parsed === null) {
    throw new PermanentFailure("event is not an object");
  }
  const o = parsed as Record<string, unknown>;
  if (typeof o.id !== "string" || o.id.trim() === "") {
    throw new PermanentFailure("event has no id");
  }
  return {
    id: o.id,
    type: typeof o.type === "string" ? o.type : "",
    key: typeof o.key === "string" ? o.key : "",
    payload: typeof o.payload === "string" ? o.payload : "",
    occurredAtMs: typeof o.occurredAtMs === "number" ? o.occurredAtMs : 0,
  };
}
