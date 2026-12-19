/** Minimal counters. Replace with prom-client or OpenTelemetry if you need an exporter. */
export class Metrics {
  processed = 0;
  duplicates = 0;
  retries = 0;
  deadLettered = 0;

  toString(): string {
    return `processed=${this.processed} duplicates=${this.duplicates} retries=${this.retries} deadLettered=${this.deadLettered}`;
  }
}
