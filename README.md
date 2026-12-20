# kafka-event-pipeline

[![CI](https://github.com/brittytino/kafka-consumer-retry-dlq-typescript/actions/workflows/ci.yml/badge.svg)](https://github.com/brittytino/kafka-consumer-retry-dlq-typescript/actions/workflows/ci.yml)
![TypeScript](https://img.shields.io/badge/TypeScript-strict-blue)
![Node 20+](https://img.shields.io/badge/Node-20%2B-green)
![License MIT](https://img.shields.io/badge/license-MIT-green)

A small, readable Kafka consumer pipeline for Node that handles failure on purpose: **retries with backoff, a dead-letter topic, duplicate suppression, and offsets that are committed only after a record is truly dealt with.**

It is a reference for the failure-handling part of consuming Kafka, not a framework. About 430 lines of TypeScript, no framework dependencies.

```
 producer ──► events ──► batch handler ──► EventProcessor ──► your handler
 (idempotent,            (manual offsets)  │  decode ─fail──► events.dlq
  acks=all)                                │  duplicate? ───► skip
                                           │  handler fails ─► retry w/ backoff ─exhausted─► events.dlq
                                           └─ resolve offset only after one of the above succeeded
```

## What it guarantees

| Situation | Behaviour |
|---|---|
| Handler throws a transient error | Retried up to N times with exponential backoff, then dead-lettered |
| Handler throws `PermanentFailure` | Dead-lettered immediately, no retries |
| Record is not valid JSON or has no `id` | Dead-lettered with reason `undecodable` |
| Same event id delivered twice | Second one is skipped, handler not called |
| Dead-letter topic is unreachable | Earlier offsets are committed, the error is rethrown, and the client redelivers from the failed record. Nothing is skipped or reordered |
| Consumer stops or crashes mid-batch | Uncommitted records are redelivered (at-least-once) |
| Order | Preserved per partition. After a failure, later records on that partition wait |

Dead-letter records keep the original key and value untouched and add headers: `dlq.reason`, `dlq.exception`, `dlq.source.topic`, `dlq.source.partition`, `dlq.source.offset`, `dlq.attempts`.

## Verified behaviour

Output of `npm test` (17 unit tests, plus an integration test that runs against a real broker):

```text
RetryPolicy           backs off exponentially and caps; rejects invalid attempts
InMemoryDedupStore    evicts the least recently used id
event codec           round-trips; rejects garbage as permanent failures
EventProcessor        processes a valid event
                      skips a duplicate without calling the handler
                      retries a transient failure with backoff, then succeeds
                      dead-letters after retries are exhausted
                      skips retries on a permanent failure
                      sends undecodable records straight to the dead-letter topic
                      propagates a dead-letter failure so the offset is not committed
batch handler         resolves offsets in order and commits after the batch
                      resolves dead-lettered records too
                      commits only earlier records and rethrows when dead-lettering fails
                      resolves nothing when the first record fails
                      stops early when the consumer is no longer running
Tests  17 passed
```

## Run it

Needs Node 20+ and Docker.

```bash
docker compose up -d      # single-node Kafka (KRaft, no ZooKeeper); topics auto-create
npm install

npm run produce           # sends 6 records: ok, flaky, duplicate x2, poison, malformed
npm run consume           # Ctrl+C to stop
```

Expected consumer output for that batch: one event handled after two failed attempts, one duplicate skipped, and two records dead-lettered (`permanent-failure` and `undecodable`). Inspect the dead letters:

```bash
docker exec pipeline-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic events.dlq --from-beginning --property print.headers=true
```

Configuration is by environment variable: `KAFKA_BOOTSTRAP` (default `localhost:9092`), `EVENTS_TOPIC`, `DLQ_TOPIC`, `GROUP_ID`.

## Use it with your own logic

```ts
const processor = new EventProcessor({
  handler: async (event) => {
    if (!valid(event)) throw new PermanentFailure("bad input"); // straight to the DLQ
    await chargeCustomer(event);                                 // any other error is retried
  },
  dedup: new InMemoryDedupStore(100_000),
  deadLetters: new KafkaDeadLetterSink(producer, "events.dlq"),
  retryPolicy: new RetryPolicy(4, 200, 5_000), // attempts, base ms, max ms
  sleep: systemSleep,
  metrics: new Metrics(),
});
await startPipeline(kafka, processor, "events", "my-group");
```

## Tests

```bash
npm test                  # 17 unit tests, no broker needed
npm run test:integration  # 1 test against a real broker (docker compose up -d first)
```

The unit tests cover retry timing, duplicate handling, dead-lettering, and the offset behaviour of the batch handler. The integration test makes the dead-letter topic fail twice and checks, against a real broker, that no record is skipped or reordered and that the poison record reaches the dead-letter topic exactly once with its headers. CI runs typecheck, unit tests and build; the integration test is run locally.

## Client library

Uses [`@confluentinc/kafka-javascript`](https://github.com/confluentinc/confluent-kafka-javascript) through its KafkaJS-compatible API. It wraps librdkafka and ships prebuilt binaries. `kafkajs` itself was not used because it has had no release since early 2023. The pipeline core (`processor.ts`, `batch.ts`) does not import the client, so swapping it means rewriting only `kafka.ts`.

## Limits you should know about

- **Duplicate suppression is in memory.** It is a bounded LRU per process. After a restart or a partition rebalance, an event that was already handled can be handled again. For real "effectively once" behaviour, implement `DedupStore` on Redis or a database table, and ideally record the id in the same transaction as the side effect.
- **This is at-least-once, not exactly-once.** It does not use Kafka transactions.
- **Retries block the partition.** Backoff happens inline, so a slow failing record delays the records behind it. Keep total retry time well under the consumer's max poll interval. Retry-topic patterns avoid this and are not implemented here.
- **Metrics are plain counters** that are logged. There is no exporter.
- **No schema registry.** Events are JSON.

See [docs/design.md](docs/design.md) for the reasoning behind these choices.

## License

MIT
