package dev.tinobritty.pipeline;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Publishes the original, untouched value to the dead-letter topic with diagnostic headers.
 * Waits for the broker ack so the caller can safely commit the source offset afterwards.
 */
public final class KafkaDeadLetterSink implements DeadLetterSink {
    private final Producer<String, String> producer;
    private final String topic;

    public KafkaDeadLetterSink(Producer<String, String> producer, String topic) {
        this.producer = producer;
        this.topic = topic;
    }

    @Override
    public void send(ConsumerRecord<String, String> original, String reason, Throwable cause, int attempts)
            throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, original.key(), original.value());
        header(record, "dlq.reason", reason);
        header(record, "dlq.exception", cause == null ? "" : cause.getClass().getName() + ": " + cause.getMessage());
        header(record, "dlq.source.topic", original.topic());
        header(record, "dlq.source.partition", Integer.toString(original.partition()));
        header(record, "dlq.source.offset", Long.toString(original.offset()));
        header(record, "dlq.attempts", Integer.toString(attempts));
        producer.send(record).get(30, TimeUnit.SECONDS);
    }

    private static void header(ProducerRecord<String, String> record, String name, String value) {
        record.headers().add(name, (value == null ? "" : value).getBytes(StandardCharsets.UTF_8));
    }
}
