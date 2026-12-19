# Design notes

## Goal

Consume a Kafka topic so that a bad record can never silently disappear and never stalls the whole consumer forever.

## Decisions

### 1. Commit after processing, never before

Auto-commit is off and the batch handler calls `resolveOffset` per record. An offset is resolved only once its record has been handled, skipped as a duplicate, or durably written to the dead-letter topic. If the process dies in between, the record is redelivered. The price is at-least-once delivery, so duplicates are possible and must be handled.

### 2. Dead-letter writes wait for the broker

`KafkaDeadLetterSink.send` resolves only after the broker acknowledged the write. If it rejects, `EventProcessor.process` rejects, and the batch handler commits everything before that record and rethrows. The client then redelivers from the failed record. The alternative, fire-and-forget DLQ writes, loses records exactly when the cluster is unhealthy.

### 3. Two kinds of failure

- **Transient** (any error): retried with exponential backoff, capped.
- **Permanent** (`PermanentFailure`, or an undecodable record): retrying cannot help, so it is dead-lettered at once. This keeps poison messages from burning retry time.

### 4. Ordering

The client hands the handler one partition's batch at a time. Records are processed in order, and after a failure the rest of that batch is not processed, so a later record never runs before an earlier one. Other partitions keep going.

### 5. Idempotency lives behind an interface

At-least-once delivery means duplicates. `DedupStore` is the seam. The shipped implementation is an in-memory LRU, which is honest about its limit: it is per process and lost on restart. A production store should be shared and ideally updated atomically with the side effect.

The id is recorded after a successful handle, and also after a successful dead-letter write, so a redelivered dead-lettered record is not dead-lettered twice (within the dedupe window).

### 6. Producer settings

`idempotent: true` and `acks: -1` stop producer retries from creating duplicates or reordering inside the broker log. This protects the producer-to-broker hop only; the consumer-side dedupe protects the rest.

### 7. Client-agnostic core

`processor.ts` and `batch.ts` depend only on small interfaces (`SourceRecord`, `DeadLetterSink`, `BatchPayload`). Everything that touches the Kafka client is in `kafka.ts`. That keeps the interesting logic unit-testable without a broker.

## What is deliberately missing

| Missing | Why / what to do |
|---|---|
| Retry topics (non-blocking retries) | More moving parts. Needed if handlers can be slow or flaky for minutes |
| Kafka transactions / exactly-once | Only covers Kafka-to-Kafka flows, not external side effects |
| Durable dedupe | Needs an external store. The interface is ready for it |
| Metrics exporter | Counters exist in `Metrics`. Wire to prom-client or OpenTelemetry |
| Schema registry | Events are plain JSON for readability |
| Integration test in CI | Needs a Kafka service container. Run `npm run test:integration` locally |

## Testing approach

`Sleeper` is injected, so retry tests assert the backoff schedule without waiting. The batch handler is tested with a fake batch payload that records `resolveOffset` and commit calls. One integration test runs against a real broker and forces the dead-letter topic to fail twice before recovering.
