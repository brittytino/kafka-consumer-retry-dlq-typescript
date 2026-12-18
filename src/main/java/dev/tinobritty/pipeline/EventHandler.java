package dev.tinobritty.pipeline;

/** Business logic. Throw {@link PermanentFailure} for unrecoverable input; anything else is retried. */
@FunctionalInterface
public interface EventHandler {
    void handle(Event event) throws Exception;
}
