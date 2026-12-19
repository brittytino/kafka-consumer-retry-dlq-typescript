/**
 * Remembers which event ids were already handled, so redelivery (at-least-once) does not repeat side effects.
 * Swap the in-memory implementation for Redis or a database table to survive restarts.
 */
export interface DedupStore {
  seen(eventId: string): Promise<boolean> | boolean;
  markProcessed(eventId: string): Promise<void> | void;
}

/** Bounded LRU set of event ids. State is lost on restart. */
export class InMemoryDedupStore implements DedupStore {
  private readonly ids = new Map<string, true>();

  constructor(private readonly capacity: number) {
    if (!Number.isInteger(capacity) || capacity < 1) {
      throw new RangeError("capacity must be an integer >= 1");
    }
  }

  seen(eventId: string): boolean {
    if (!this.ids.has(eventId)) return false;
    // refresh recency
    this.ids.delete(eventId);
    this.ids.set(eventId, true);
    return true;
  }

  markProcessed(eventId: string): void {
    this.ids.delete(eventId);
    this.ids.set(eventId, true);
    if (this.ids.size > this.capacity) {
      const eldest = this.ids.keys().next().value;
      if (eldest !== undefined) this.ids.delete(eldest);
    }
  }
}
