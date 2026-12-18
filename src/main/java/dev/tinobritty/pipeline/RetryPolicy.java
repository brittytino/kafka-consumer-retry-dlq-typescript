package dev.tinobritty.pipeline;

import java.time.Duration;

/** Exponential backoff: base, 2*base, 4*base ... capped at {@code maxDelay}. */
public record RetryPolicy(int maxAttempts, Duration baseDelay, Duration maxDelay) {
    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
    }

    /** Delay to wait after the given failed attempt (1-based). */
    public Duration delayFor(int failedAttempt) {
        long factor = 1L << Math.min(failedAttempt - 1, 30);
        long millis = Math.min(maxDelay.toMillis(), baseDelay.toMillis() * factor);
        return Duration.ofMillis(Math.max(0, millis));
    }
}
