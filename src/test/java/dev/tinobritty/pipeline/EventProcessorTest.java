package dev.tinobritty.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EventProcessorTest {
    private final List<Duration> sleeps = new ArrayList<>();
    private final List<String> deadLetterReasons = new ArrayList<>();
    private final List<Integer> deadLetterAttempts = new ArrayList<>();
    private Metrics metrics;
    private DedupStore dedup;

    @BeforeEach
    void setUp() {
        metrics = new Metrics();
        dedup = new InMemoryDedupStore(100);
    }

    private EventProcessor processor(EventHandler handler, DeadLetterSink sink) {
        return new EventProcessor(handler, dedup, sink, new RetryPolicy(3, Duration.ofMillis(100), Duration.ofSeconds(1)),
                sleeps::add, metrics);
    }

    private DeadLetterSink recordingSink() {
        return (record, reason, cause, attempts) -> {
            deadLetterReasons.add(reason);
            deadLetterAttempts.add(attempts);
        };
    }

    private static ConsumerRecord<String, String> record(Event e) {
        return new ConsumerRecord<>("events", 0, 0L, e.key(), EventCodec.encode(e));
    }

    private static Event event(String id) {
        return new Event(id, "t", "k", "p", 1L);
    }

    @Test
    void processesValidEvent() throws Exception {
        List<String> handled = new ArrayList<>();
        EventProcessor p = processor(e -> handled.add(e.id()), recordingSink());

        assertEquals(EventProcessor.Outcome.PROCESSED, p.process(record(event("a"))));
        assertEquals(List.of("a"), handled);
        assertEquals(1, metrics.processed.get());
    }

    @Test
    void skipsDuplicateEventWithoutCallingHandler() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        EventProcessor p = processor(e -> calls.incrementAndGet(), recordingSink());

        p.process(record(event("a")));
        assertEquals(EventProcessor.Outcome.DUPLICATE, p.process(record(event("a"))));
        assertEquals(1, calls.get());
        assertEquals(1, metrics.duplicates.get());
    }

    @Test
    void retriesTransientFailureWithBackoffThenSucceeds() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        EventProcessor p = processor(e -> {
            if (calls.incrementAndGet() < 3) {
                throw new IllegalStateException("boom");
            }
        }, recordingSink());

        assertEquals(EventProcessor.Outcome.PROCESSED, p.process(record(event("a"))));
        assertEquals(3, calls.get());
        assertEquals(List.of(Duration.ofMillis(100), Duration.ofMillis(200)), sleeps);
        assertEquals(2, metrics.retries.get());
        assertTrue(deadLetterReasons.isEmpty());
    }

    @Test
    void deadLettersAfterRetriesExhausted() throws Exception {
        EventProcessor p = processor(e -> {
            throw new IllegalStateException("always");
        }, recordingSink());

        assertEquals(EventProcessor.Outcome.DEAD_LETTERED, p.process(record(event("a"))));
        assertEquals(List.of("retries-exhausted"), deadLetterReasons);
        assertEquals(List.of(3), deadLetterAttempts);
        assertTrue(dedup.seen("a"), "dead-lettered ids are remembered so a redelivery is not dead-lettered twice");
    }

    @Test
    void permanentFailureSkipsRetries() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        EventProcessor p = processor(e -> {
            calls.incrementAndGet();
            throw new PermanentFailure("bad input");
        }, recordingSink());

        assertEquals(EventProcessor.Outcome.DEAD_LETTERED, p.process(record(event("a"))));
        assertEquals(1, calls.get());
        assertEquals(List.of("permanent-failure"), deadLetterReasons);
        assertTrue(sleeps.isEmpty());
    }

    @Test
    void undecodableRecordGoesStraightToDeadLetter() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        EventProcessor p = processor(e -> calls.incrementAndGet(), recordingSink());

        ConsumerRecord<String, String> bad = new ConsumerRecord<>("events", 0, 5L, "k", "{not json");
        assertEquals(EventProcessor.Outcome.DEAD_LETTERED, p.process(bad));
        assertEquals(0, calls.get());
        assertEquals(List.of("undecodable"), deadLetterReasons);
    }

    @Test
    void eventWithoutIdIsUndecodable() throws Exception {
        EventProcessor p = processor(e -> {}, recordingSink());
        ConsumerRecord<String, String> bad = new ConsumerRecord<>("events", 0, 0L, "k", "{\"type\":\"x\"}");
        assertEquals(EventProcessor.Outcome.DEAD_LETTERED, p.process(bad));
        assertEquals(List.of("undecodable"), deadLetterReasons);
    }

    @Test
    void failureToDeadLetterPropagatesSoOffsetIsNotCommitted() {
        EventProcessor p = processor(e -> {
            throw new PermanentFailure("bad");
        }, (record, reason, cause, attempts) -> {
            throw new IllegalStateException("dlq unavailable");
        });

        assertThrows(IllegalStateException.class, () -> p.process(record(event("a"))));
        assertEquals(0, metrics.deadLettered.get());
        assertTrue(!dedup.seen("a"));
    }
}
