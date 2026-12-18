package dev.tinobritty.pipeline;

/**
 * A failure that retrying cannot fix (malformed input, business-rule violation).
 * The processor sends the record to the dead-letter topic immediately instead of retrying.
 */
public class PermanentFailure extends RuntimeException {
    public PermanentFailure(String message) {
        super(message);
    }

    public PermanentFailure(String message, Throwable cause) {
        super(message, cause);
    }
}
