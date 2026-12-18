package dev.tinobritty.pipeline;

import java.time.Duration;

/** Indirection over Thread.sleep so tests do not wait. */
@FunctionalInterface
public interface Sleeper {
    Sleeper SYSTEM = d -> Thread.sleep(d.toMillis());

    void sleep(Duration duration) throws InterruptedException;
}
