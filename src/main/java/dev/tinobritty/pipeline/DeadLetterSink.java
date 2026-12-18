package dev.tinobritty.pipeline;

import org.apache.kafka.clients.consumer.ConsumerRecord;

/** Where records that cannot be processed go. Must throw if the record was not durably stored. */
@FunctionalInterface
public interface DeadLetterSink {
    void send(ConsumerRecord<String, String> original, String reason, Throwable cause, int attempts) throws Exception;
}
