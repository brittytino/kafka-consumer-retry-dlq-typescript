package dev.tinobritty.pipeline;

/**
 * Remembers which event ids were already handled, so redelivery (at-least-once) does not repeat side effects.
 * Swap the in-memory implementation for Redis or a database table to survive restarts.
 */
public interface DedupStore {
    boolean seen(String eventId);

    void markProcessed(String eventId);
}
