package dev.tinobritty.pipeline;

import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Poll loop with manual offset commits: an offset is committed only after its record was
 * processed, duplicate-skipped or dead-lettered. If processing a record fails outright
 * (for example the dead-letter topic is unreachable) the partition is rewound to that record
 * and everything before it is committed, so nothing is skipped and nothing is lost.
 */
public final class PipelineConsumer implements Runnable {
    private static final Logger LOG = LoggerFactory.getLogger(PipelineConsumer.class);

    private final Consumer<String, String> consumer;
    private final EventProcessor processor;
    private final String topic;
    private final Duration pollTimeout;
    private final Sleeper sleeper;
    private final Duration failureBackoff;

    public PipelineConsumer(Consumer<String, String> consumer, EventProcessor processor, String topic,
                            Duration pollTimeout, Sleeper sleeper, Duration failureBackoff) {
        this.consumer = consumer;
        this.processor = processor;
        this.topic = topic;
        this.pollTimeout = pollTimeout;
        this.sleeper = sleeper;
        this.failureBackoff = failureBackoff;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic));
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(pollTimeout);
                if (!records.isEmpty()) {
                    handleBatch(records);
                }
            }
        } catch (WakeupException e) {
            LOG.info("shutdown requested");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            consumer.close();
        }
    }

    /** Safe to call from any thread. */
    public void stop() {
        consumer.wakeup();
    }

    private void handleBatch(ConsumerRecords<String, String> records) throws InterruptedException {
        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        Set<TopicPartition> failed = new HashSet<>();

        for (ConsumerRecord<String, String> record : records) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            if (failed.contains(tp)) {
                continue; // preserve per-partition ordering: nothing after a failure is processed
            }
            try {
                processor.process(record);
                toCommit.put(tp, new OffsetAndMetadata(record.offset() + 1));
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                LOG.error("giving up on {}-{}@{} for now, rewinding: {}", record.topic(), record.partition(),
                        record.offset(), e.toString());
                failed.add(tp);
                consumer.seek(tp, record.offset());
            }
        }

        if (!toCommit.isEmpty()) {
            consumer.commitSync(toCommit);
        }
        if (!failed.isEmpty()) {
            sleeper.sleep(failureBackoff);
        }
    }
}
