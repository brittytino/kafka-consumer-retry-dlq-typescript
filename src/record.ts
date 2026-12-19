/** The bits of a consumed Kafka message the pipeline needs. Client-agnostic. */
export interface SourceRecord {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string | null;
}

/** Where records that cannot be processed go. Must reject if the record was not durably stored. */
export interface DeadLetterSink {
  send(original: SourceRecord, reason: string, cause: unknown, attempts: number): Promise<void>;
}

export type EventHandler = (event: import("./event.js").PipelineEvent) => Promise<void> | void;
