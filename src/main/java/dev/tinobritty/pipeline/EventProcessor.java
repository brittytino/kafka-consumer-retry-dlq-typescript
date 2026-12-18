package dev.tinobritty.pipeline;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides what happens to one record: skip duplicates, run the handler with retries,
 * or dead-letter. If dead-lettering itself fails the exception propagates and the
 * caller must NOT commit the record's offset, so it is redelivered.
 */
public final class EventProcessor {
    public enum Outcome { PROCESSED, DUPLICATE, DEAD_LETTERED }

    private static final Logger LOG = LoggerFactory.getLogger(EventProcessor.class);

    private final EventHandler handler;
    private final DedupStore dedup;
    private final DeadLetterSink deadLetters;
    private final RetryPolicy retryPolicy;
    private final Sleeper sleeper;
    private final Metrics metrics;

    public EventProcessor(EventHandler handler, DedupStore dedup, DeadLetterSink deadLetters,
                          RetryPolicy retryPolicy, Sleeper sleeper, Metrics metrics) {
        this.handler = handler;
        this.dedup = dedup;
        this.deadLetters = deadLetters;
        this.retryPolicy = retryPolicy;
        this.sleeper = sleeper;
        this.metrics = metrics;
    }

    public Outcome process(ConsumerRecord<String, String> record) throws Exception {
        final Event event;
        try {
            event = EventCodec.decode(record.value());
        } catch (PermanentFailure e) {
            deadLetter(record, null, "undecodable", e, 0);
            return Outcome.DEAD_LETTERED;
        }

        if (dedup.seen(event.id())) {
            metrics.duplicates.incrementAndGet();
            LOG.info("skipping duplicate event {}", event.id());
            return Outcome.DUPLICATE;
        }

        Exception last = null;
        int attempt = 0;
        while (attempt < retryPolicy.maxAttempts()) {
            attempt++;
            try {
                handler.handle(event);
                dedup.markProcessed(event.id());
                metrics.processed.incrementAndGet();
                return Outcome.PROCESSED;
            } catch (PermanentFailure e) {
                last = e;
                break;
            } catch (Exception e) {
                last = e;
                if (attempt < retryPolicy.maxAttempts()) {
                    metrics.retries.incrementAndGet();
                    LOG.warn("event {} failed attempt {}/{}: {}", event.id(), attempt,
                            retryPolicy.maxAttempts(), e.toString());
                    sleeper.sleep(retryPolicy.delayFor(attempt));
                }
            }
        }
        String reason = last instanceof PermanentFailure ? "permanent-failure" : "retries-exhausted";
        deadLetter(record, event, reason, last, attempt);
        return Outcome.DEAD_LETTERED;
    }

    private void deadLetter(ConsumerRecord<String, String> record, Event event, String reason,
                            Throwable cause, int attempts) throws Exception {
        deadLetters.send(record, reason, cause, attempts);
        if (event != null) {
            dedup.markProcessed(event.id());
        }
        metrics.deadLettered.incrementAndGet();
        LOG.error("dead-lettered {}-{}@{} reason={}", record.topic(), record.partition(), record.offset(), reason);
    }
}
