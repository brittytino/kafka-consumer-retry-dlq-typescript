package dev.tinobritty.pipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class PipelineConsumerTest {
    /** MockConsumer rejects reads after close(), so record commits and seeks as they happen. */
    static final class RecordingConsumer extends MockConsumer<String, String> {
        final Map<TopicPartition, Long> committedOffsets = new HashMap<>();
        final Map<TopicPartition, Long> seeks = new HashMap<>();

        RecordingConsumer() {
            super(OffsetResetStrategy.EARLIEST);
        }

        @Override
        public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
            offsets.forEach((tp, om) -> committedOffsets.put(tp, om.offset()));
            super.commitSync(offsets);
        }

        @Override
        public synchronized void seek(TopicPartition partition, long offset) {
            seeks.put(partition, offset);
            super.seek(partition, offset);
        }
    }

    private static final String TOPIC = "events";
    private final TopicPartition tp = new TopicPartition(TOPIC, 0);

    private RecordingConsumer consumerWith(int records) {
        RecordingConsumer consumer = new RecordingConsumer();
        consumer.schedulePollTask(() -> {
            consumer.rebalance(List.of(tp));
            Map<TopicPartition, Long> beginning = new HashMap<>();
            beginning.put(tp, 0L);
            consumer.updateBeginningOffsets(beginning);
            for (int i = 0; i < records; i++) {
                Event e = new Event("id-" + i, "t", "k", "p" + i, 1L);
                consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, i, "k", EventCodec.encode(e)));
            }
        });
        return consumer;
    }

    private PipelineConsumer pipeline(RecordingConsumer consumer, EventHandler handler, DeadLetterSink sink) {
        EventProcessor processor = new EventProcessor(handler, new InMemoryDedupStore(100), sink,
                new RetryPolicy(2, Duration.ofMillis(1), Duration.ofMillis(1)), d -> {}, new Metrics());
        return new PipelineConsumer(consumer, processor, TOPIC, Duration.ofMillis(10), d -> {}, Duration.ZERO);
    }

    @Test
    void commitsOffsetsAfterProcessingBatch() {
        RecordingConsumer consumer = consumerWith(3);
        List<String> handled = new ArrayList<>();
        PipelineConsumer pipeline = pipeline(consumer, e -> handled.add(e.id()), (r, reason, c, a) -> {});
        consumer.schedulePollTask(pipeline::stop);

        pipeline.run();

        assertEquals(List.of("id-0", "id-1", "id-2"), handled, "records handled in order");
        assertEquals(3L, consumer.committedOffsets.get(tp), "committed offset is last processed + 1");
    }

    @Test
    void deadLetteredRecordsAreStillCommitted() {
        RecordingConsumer consumer = consumerWith(2);
        List<String> dead = new ArrayList<>();
        PipelineConsumer pipeline = pipeline(consumer, e -> {
            throw new PermanentFailure("bad");
        }, (r, reason, c, a) -> dead.add(r.key() + "@" + r.offset()));
        consumer.schedulePollTask(pipeline::stop);

        pipeline.run();

        assertEquals(List.of("k@0", "k@1"), dead);
        assertEquals(2L, consumer.committedOffsets.get(tp));
    }

    @Test
    void rewindsAndCommitsOnlyEarlierRecordsWhenDeadLetterFails() {
        RecordingConsumer consumer = consumerWith(3);
        List<String> handled = new ArrayList<>();
        PipelineConsumer pipeline = pipeline(consumer, e -> {
            if (e.id().equals("id-1")) {
                throw new PermanentFailure("bad");
            }
            handled.add(e.id());
        }, (r, reason, c, a) -> {
            throw new IllegalStateException("dlq down");
        });
        consumer.schedulePollTask(pipeline::stop);

        pipeline.run();

        assertEquals(List.of("id-0"), handled, "nothing after the failing record is processed");
        assertEquals(1L, consumer.committedOffsets.get(tp), "only id-0 is committed");
        assertEquals(1L, consumer.seeks.get(tp), "partition rewound to the failed record");
    }

    @Test
    void nothingCommittedWhenFirstRecordFails() {
        RecordingConsumer consumer = consumerWith(1);
        PipelineConsumer pipeline = pipeline(consumer, e -> {
            throw new PermanentFailure("bad");
        }, (r, reason, c, a) -> {
            throw new IllegalStateException("dlq down");
        });
        consumer.schedulePollTask(pipeline::stop);

        pipeline.run();

        assertNull(consumer.committedOffsets.get(tp));
        assertEquals(0L, consumer.seeks.get(tp));
    }
}
