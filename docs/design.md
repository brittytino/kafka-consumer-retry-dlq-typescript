# Design notes

## Goal

Consume a Kafka topic so that a bad record can never silently disappear and never stalls the whole consumer forever.

## Decisions

### 1. Commit after processing, never before

`enable.auto.commit=false`. An offset is committed only once its record has been handled, skipped as a duplicate, or durably written to the dead-letter topic. If the process dies in between, the record is redelivered. The price is at-least-once delivery, so duplicates are possible and must be handled.

### 2. Dead-letter writes are synchronous

`KafkaDeadLetterSink` waits for the broker ack. If it throws, `EventProcessor` lets the exception escape and `PipelineConsumer` does not commit that record. It seeks the partition back to the failed offset, commits everything before it, waits a short backoff, and polls again. The alternative, fire-and-forget DLQ writes, loses records exactly when the cluster is unhealthy.

### 3. Two kinds of failure

- **Transient** (any exception): retried with exponential backoff, capped.
- **Permanent** (`PermanentFailure`, or an undecodable record): retrying cannot help, so it is dead-lettered at once. This keeps poison messages from burning retry time.

### 4. Ordering

Records on one partition are processed in order. After a failure on a partition, the rest of that partition's batch is skipped (and re-polled after the seek), so a later record is never processed before an earlier one. Other partitions keep going.

### 5. Idempotency lives behind an interface

At-least-once delivery means duplicates. `DedupStore` is the seam. The shipped implementation is an in-memory LRU, which is honest about its limit: it is per process and lost on restart. A production store should be shared and ideally updated atomically with the side effect.

The id is recorded after a successful handle, and also after a successful dead-letter write, so a redelivered dead-lettered record is not dead-lettered twice (within the dedupe window).

### 6. Producer settings

`enable.idempotence=true` and `acks=all` stop producer retries from creating duplicates or reordering inside the broker log. This protects the producer-to-broker hop only; the consumer-side dedupe protects the rest.

## What is deliberately missing

| Missing | Why / what to do |
|---|---|
| Retry topics (non-blocking retries) | More moving parts. Needed if handlers can be slow or flaky for minutes |
| Kafka transactions / exactly-once | Only covers Kafka-to-Kafka flows, not external side effects |
| Durable dedupe | Needs an external store. The interface is ready for it |
| Metrics exporter | Counters exist in `Metrics`. Wire to Micrometer or Prometheus |
| Schema registry | Events are plain JSON for readability |
| Broker-backed integration test | Add Testcontainers with `apache/kafka` |

## Testing approach

Kafka's `MockConsumer` and `MockProducer` let the tests run without a broker and in milliseconds. `Sleeper` is injected so retry tests assert the backoff schedule without waiting. `PipelineConsumerTest` uses a `MockConsumer` subclass that records commits and seeks, because the mock refuses reads after `close()`.
