package dev.tinobritty.pipeline;

import java.util.concurrent.atomic.AtomicLong;

/** Minimal counters. Replace with Micrometer if you need an exporter. */
public final class Metrics {
    public final AtomicLong processed = new AtomicLong();
    public final AtomicLong duplicates = new AtomicLong();
    public final AtomicLong retries = new AtomicLong();
    public final AtomicLong deadLettered = new AtomicLong();

    @Override
    public String toString() {
        return "processed=" + processed + " duplicates=" + duplicates + " retries=" + retries
                + " deadLettered=" + deadLettered;
    }
}
