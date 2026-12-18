package dev.tinobritty.pipeline;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Demo entry point.
 * <pre>
 *   java -jar kafka-event-pipeline.jar consume
 *   java -jar kafka-event-pipeline.jar produce
 * </pre>
 * Environment: KAFKA_BOOTSTRAP (localhost:9092), EVENTS_TOPIC (events), DLQ_TOPIC (events.dlq), GROUP_ID (pipeline).
 */
public final class Main {
    private static final Logger LOG = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "consume";
        String bootstrap = env("KAFKA_BOOTSTRAP", "localhost:9092");
        String topic = env("EVENTS_TOPIC", "events");
        String dlq = env("DLQ_TOPIC", "events.dlq");

        switch (mode) {
            case "consume" -> consume(bootstrap, topic, dlq, env("GROUP_ID", "pipeline"));
            case "produce" -> produce(bootstrap, topic);
            default -> {
                System.err.println("usage: consume | produce");
                System.exit(2);
            }
        }
    }

    private static void consume(String bootstrap, String topic, String dlq, String groupId) throws Exception {
        Metrics metrics = new Metrics();
        KafkaProducer<String, String> dlqProducer = KafkaFactory.producer(bootstrap);
        EventProcessor processor = new EventProcessor(
                demoHandler(),
                new InMemoryDedupStore(100_000),
                new KafkaDeadLetterSink(dlqProducer, dlq),
                new RetryPolicy(4, Duration.ofMillis(200), Duration.ofSeconds(5)),
                Sleeper.SYSTEM,
                metrics);
        PipelineConsumer pipeline = new PipelineConsumer(
                KafkaFactory.consumer(bootstrap, groupId), processor, topic,
                Duration.ofSeconds(1), Sleeper.SYSTEM, Duration.ofSeconds(2));

        Thread worker = new Thread(pipeline, "pipeline-consumer");
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            pipeline.stop();
            try {
                worker.join(10_000);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            dlqProducer.close(Duration.ofSeconds(5));
            LOG.info("final metrics: {}", metrics);
        }));
        worker.start();
        worker.join();
    }

    /** Payload "poison" is unrecoverable, "flaky-*" fails twice then succeeds, anything else just works. */
    private static EventHandler demoHandler() {
        ConcurrentMap<String, AtomicInteger> failures = new ConcurrentHashMap<>();
        return event -> {
            if ("poison".equals(event.payload())) {
                throw new PermanentFailure("poison payload");
            }
            if (event.payload() != null && event.payload().startsWith("flaky")
                    && failures.computeIfAbsent(event.id(), k -> new AtomicInteger()).incrementAndGet() <= 2) {
                throw new IllegalStateException("downstream unavailable");
            }
            LOG.info("handled event {} type={} key={} payload={}", event.id(), event.type(), event.key(),
                    event.payload());
        };
    }

    private static void produce(String bootstrap, String topic) throws Exception {
        try (KafkaProducer<String, String> producer = KafkaFactory.producer(bootstrap)) {
            String duplicateId = UUID.randomUUID().toString();
            send(producer, topic, new Event(UUID.randomUUID().toString(), "order.created", "user-1", "hello", now()));
            send(producer, topic, new Event(UUID.randomUUID().toString(), "order.created", "user-2", "flaky-1", now()));
            send(producer, topic, new Event(duplicateId, "order.paid", "user-1", "pay", now()));
            send(producer, topic, new Event(duplicateId, "order.paid", "user-1", "pay", now())); // redelivery
            send(producer, topic, new Event(UUID.randomUUID().toString(), "order.created", "user-3", "poison", now()));
            producer.send(new ProducerRecord<>(topic, "user-4", "{not json")).get(); // undecodable
            producer.flush();
            LOG.info("produced 6 records (1 duplicate, 1 flaky, 1 poison, 1 malformed)");
        }
    }

    private static void send(KafkaProducer<String, String> producer, String topic, Event e) throws Exception {
        producer.send(new ProducerRecord<>(topic, e.key(), EventCodec.encode(e))).get();
    }

    private static long now() {
        return System.currentTimeMillis();
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }
}
