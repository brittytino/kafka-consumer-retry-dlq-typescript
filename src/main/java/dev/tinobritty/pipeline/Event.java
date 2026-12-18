package dev.tinobritty.pipeline;

/** The unit of work flowing through the pipeline. {@code id} is the idempotency key. */
public record Event(String id, String type, String key, String payload, long occurredAtMs) {}
