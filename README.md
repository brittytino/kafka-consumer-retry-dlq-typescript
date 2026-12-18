# kafka-event-pipeline

[![CI](https://github.com/brittytino/kafka-event-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/brittytino/kafka-event-pipeline/actions/workflows/ci.yml)
![Java 17](https://img.shields.io/badge/Java-17-blue)
![License MIT](https://img.shields.io/badge/license-MIT-green)

A small, readable Kafka consumer pipeline that handles failure on purpose: **retries with backoff, a dead-letter topic, duplicate suppression, and offsets that are committed only after a record is truly dealt with.**

It is a reference for the failure-handling part of consuming Kafka, not a framework. The whole thing is about 500 lines of Java on top of `kafka-clients`.

```
 producer ──► events ──► PipelineConsumer ──► EventProcessor ──► your EventHandler
 (idempotent,            (manual commits)     │  decode ─fail──► events.dlq
  acks=all)                                   │  duplicate? ───► skip
                                              │  handler fails ─► retry w/ backoff ─exhausted─► events.dlq
                                              └─ commit offset only after one of the above succeeded
```

## What it guarantees

| Situation | Behaviour |
|---|---|
| Handler throws a transient error | Retried up to N times with exponential backoff, then dead-lettered |
| Handler throws `PermanentFailure` | Dead-lettered immediately, no retries |
| Record is not valid JSON or has no `id` | Dead-lettered with reason `undecodable` |
| Same event id delivered twice | Second one is skipped, handler not called |
| Dead-letter topic is unreachable | Offset is **not** committed; partition is rewound and the record is retried later. Nothing is skipped |
| Consumer is stopped or crashes mid-batch | Uncommitted records are redelivered (at-least-once) |
| Order | Preserved per partition. After a failure, later records on that partition wait |

Dead-letter records keep the original key and value untouched and add headers: `dlq.reason`, `dlq.exception`, `dlq.source.topic`, `dlq.source.partition`, `dlq.source.offset`, `dlq.attempts`.

## Run it

Needs Java 17, Maven and Docker.

```bash
docker compose up -d                       # single-node Kafka (KRaft, no ZooKeeper)
mvn package                                # runs the tests, builds target/kafka-event-pipeline-0.1.0.jar

# create topics (or rely on broker auto-create)
docker exec pipeline-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic events --partitions 3
docker exec pipeline-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic events.dlq --partitions 1

java -jar target/kafka-event-pipeline-0.1.0.jar produce   # sends 6 records: ok, flaky, duplicate x2, poison, malformed
java -jar target/kafka-event-pipeline-0.1.0.jar consume   # Ctrl+C to stop
```

Expected consumer output for that batch: one event handled after two failed attempts, one duplicate skipped, and two records dead-lettered (`permanent-failure` and `undecodable`).

Configuration is by environment variable: `KAFKA_BOOTSTRAP` (default `localhost:9092`), `EVENTS_TOPIC`, `DLQ_TOPIC`, `GROUP_ID`.

## Use it with your own logic

Implement one interface and pass it to `EventProcessor`:

```java
EventHandler handler = event -> {
    if (!valid(event)) throw new PermanentFailure("bad input"); // goes straight to the DLQ
    chargeCustomer(event);                                       // any other exception is retried
};
```

## Tests

`mvn test` runs 17 unit tests with no broker needed, using Kafka's `MockConsumer` and `MockProducer`. They cover retry timing, duplicate handling, dead-lettering, offset commits, and the rewind behaviour when the dead-letter topic is down.

The end-to-end behaviour above was also checked by hand against a real broker using the steps in "Run it". There is no broker-backed integration test in CI yet.

## Limits you should know about

- **Duplicate suppression is in memory.** It is a bounded LRU per process. After a restart or a partition rebalance, an event that was already handled can be handled again. For real "effectively once" behaviour, implement `DedupStore` on Redis or a database table, and ideally record the id in the same transaction as the side effect.
- **This is at-least-once, not exactly-once.** It does not use Kafka transactions.
- **Retries block the partition.** Backoff happens inline, so a slow failing record delays the records behind it. Keep total retry time well under `max.poll.interval.ms` (5 minutes by default). Retry-topic patterns avoid this and are not implemented here.
- **Metrics are plain counters** that are logged. There is no exporter.
- **No schema registry.** Events are JSON.

See [docs/design.md](docs/design.md) for the reasoning behind these choices.

## License

MIT
