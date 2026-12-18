package dev.tinobritty.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

class SmallUnitsTest {
    @Test
    void retryPolicyBacksOffExponentiallyAndCaps() {
        RetryPolicy p = new RetryPolicy(10, Duration.ofMillis(100), Duration.ofMillis(500));
        assertEquals(Duration.ofMillis(100), p.delayFor(1));
        assertEquals(Duration.ofMillis(200), p.delayFor(2));
        assertEquals(Duration.ofMillis(400), p.delayFor(3));
        assertEquals(Duration.ofMillis(500), p.delayFor(4));
        assertEquals(Duration.ofMillis(500), p.delayFor(60), "huge attempt numbers must not overflow");
    }

    @Test
    void dedupStoreEvictsLeastRecentlyUsed() {
        InMemoryDedupStore store = new InMemoryDedupStore(2);
        store.markProcessed("a");
        store.markProcessed("b");
        assertTrue(store.seen("a")); // refreshes a, so b is now the eldest
        store.markProcessed("c");
        assertTrue(store.seen("a"));
        assertFalse(store.seen("b"));
        assertTrue(store.seen("c"));
    }

    @Test
    void codecRoundTrips() {
        Event e = new Event("1", "type", "key", "payload", 42L);
        assertEquals(e, EventCodec.decode(EventCodec.encode(e)));
    }

    @Test
    void codecRejectsGarbageAndMissingId() {
        assertThrows(PermanentFailure.class, () -> EventCodec.decode("nope"));
        assertThrows(PermanentFailure.class, () -> EventCodec.decode(null));
        assertThrows(PermanentFailure.class, () -> EventCodec.decode("{\"type\":\"x\"}"));
    }

    @Test
    void deadLetterSinkPublishesOriginalValueWithHeaders() throws Exception {
        MockProducer<String, String> producer = new MockProducer<>(true, new StringSerializer(), new StringSerializer());
        KafkaDeadLetterSink sink = new KafkaDeadLetterSink(producer, "events.dlq");
        ConsumerRecord<String, String> original = new ConsumerRecord<>("events", 2, 17L, "key", "{raw");

        sink.send(original, "undecodable", new PermanentFailure("bad"), 0);

        assertEquals(1, producer.history().size());
        ProducerRecord<String, String> sent = producer.history().get(0);
        assertEquals("events.dlq", sent.topic());
        assertEquals("key", sent.key());
        assertEquals("{raw", sent.value(), "payload is forwarded untouched");
        assertEquals("undecodable", header(sent, "dlq.reason"));
        assertEquals("events", header(sent, "dlq.source.topic"));
        assertEquals("2", header(sent, "dlq.source.partition"));
        assertEquals("17", header(sent, "dlq.source.offset"));
    }

    private static String header(ProducerRecord<String, String> r, String name) {
        return new String(r.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
