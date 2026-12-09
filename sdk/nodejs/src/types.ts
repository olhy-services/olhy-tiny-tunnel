/** Permission level attached to an API key. */
export type Role = "read" | "write" | "admin";

/** A message header. */
export interface Header {
  key: string;
  value: string;
}

/** Headers can be written as an object or as an ordered list. */
export type HeaderInput = Record<string, string> | Header[];

/** A payload can be UTF-8 text or raw bytes. */
export type BinaryInput = string | Uint8Array;

/** One message as returned by read, consume or subscribe. */
export interface Message {
  topic: string;
  partition: number;
  /** Position inside the partition. Offsets are safe integers in practice. */
  offset: number;
  timestamp: Date;
  /** Broker-assigned id used for publish deduplication, when present. */
  msg_id?: string;
  key: Uint8Array | null;
  value: Uint8Array | null;
  headers: Header[];
  /** Delivery attempts, starting at 1. */
  attempts: number;
}

/** One message to append. An omitted value is stored as absent. */
export interface PublishMessage {
  key?: BinaryInput;
  value?: BinaryInput;
  headers?: HeaderInput;
  /** Explicit partition. When omitted, the key chooses one. */
  partition?: number;
  timestamp?: Date;
  /**
   * Idempotency key. Two publishes with the same id inside the broker window
   * store one message; the second returns the original location with
   * `deduped` set.
   */
  msgId?: string;
}

/** Where a published message was stored. */
export interface PublishResult {
  partition: number;
  offset: number;
  /** True when the broker recognised the msgId and stored nothing new. */
  deduped: boolean;
}

/** Snapshot of one partition log. */
export interface PartitionStats {
  partition: number;
  oldest_offset: number;
  next_offset: number;
  messages: number;
  bytes: number;
  segments: number;
}

/** Persisted topic configuration. */
export interface TopicMeta {
  name: string;
  partitions: number;
  retention_ms: number;
  retention_bytes: number;
  segment_bytes: number;
  created_at: string;
}

/** Topic snapshot. */
export interface Topic {
  meta: TopicMeta;
  messages: number;
  bytes: number;
  partitions: PartitionStats[];
  groups: number;
  dlq?: string;
}

/** Options for creating a topic. Zero values inherit broker defaults. */
export interface CreateTopicOptions {
  name: string;
  partitions?: number;
  retentionMs?: number;
  retentionBytes?: number;
  segmentBytes?: number;
}

/** Runtime retention change. At least one field is required. */
export interface UpdateTopicRetention {
  retentionMs?: number;
  retentionBytes?: number;
}

/** A live consumer session. */
export interface GroupMember {
  id: string;
  last_seen: string;
}

/** A group's progress on one partition. */
export interface PartitionAssignment {
  partition: number;
  consumer?: string;
  committed_offset: number;
  delivered_offset: number;
  next_offset: number;
  inflight: number;
  lag: number;
}

/** Consumer group snapshot. */
export interface Group {
  name: string;
  topic: string;
  members: GroupMember[];
  partitions: PartitionAssignment[];
  total_lag: number;
  inflight: number;
  pending_redeliveries: number;
}

/** Fetch one batch from a consumer group. */
export interface ConsumeRequest {
  topic: string;
  group: string;
  consumer: string;
  /** Defaults to 10; the broker caps it at 1000. */
  maxMessages?: number;
  /** Long-poll ceiling. The broker caps it at 30000 ms. */
  maxWaitMs?: number;
  /** Restrict consumption to one partition. */
  partition?: number;
  signal?: AbortSignal;
}

/** One consume response. */
export interface ConsumeResult {
  messages: Message[];
  partitions: number[];
  lag: number;
}

/** Read raw messages from one partition. */
export interface ReadOptions {
  partition?: number;
  /** "earliest", "latest" or a decimal offset. Defaults to "earliest". */
  offset?: string | number;
  /** Defaults to 50; the broker caps it at 1000. */
  limit?: number;
  signal?: AbortSignal;
}

/** One read response. */
export interface ReadResult {
  messages: Message[];
  nextOffset: number;
}

/** Move committed offsets. Set exactly one of offset or timestamp. */
export interface ResetGroupOptions {
  topic: string;
  group: string;
  /** Omit to reset every partition. */
  partition?: number;
  /** "earliest", "latest" or a decimal offset. */
  offset?: "earliest" | "latest" | number | string;
  /** Target the first record at or after this instant. */
  timestamp?: Date;
  signal?: AbortSignal;
}

/** An API key without its secret. */
export interface APIKey {
  id: string;
  name: string;
  role: Role;
  prefix: string;
  created_at: string;
  source: string;
}

/** The one-time result of creating a key. */
export interface CreatedKey {
  key: APIKey;
  token: string;
}

/** One administrative action. */
export interface AuditEntry {
  time: string;
  actor: string;
  role: string;
  action: string;
  target?: string;
  remote?: string;
  detail?: string;
}

/** Unauthenticated liveness response. */
export interface Health {
  status: string;
  ready: boolean;
  version: string;
  uptime_seconds: number;
}

/** Monotonic counters, cumulative since process start. */
export interface MetricsSnapshot {
  published_total: number;
  published_bytes_total: number;
  deduped_total: number;
  consumed_total: number;
  acked_total: number;
  redelivered_total: number;
  dropped_total: number;
  dlq_total: number;
  publish_errors_total: number;
  consume_errors_total: number;
  http_requests_total: number;
  ws_connections: number;
  ws_connections_total: number;
  ws_slow_consumers_total: number;
}

/** Counters reported by the telemetry endpoint (no WebSocket gauges). */
export type TelemetryCounters = Omit<
  MetricsSnapshot,
  "ws_connections" | "ws_connections_total" | "ws_slow_consumers_total"
>;

/** Broker limits reported by GET /v1/server. */
export interface ServerLimits {
  max_message_bytes: number;
  max_batch: number;
  max_ack_pending: number;
  visibility_timeout_ms: number;
  max_attempts: number;
  session_timeout_ms: number;
  dedupe_window_ms: number;
  drain_timeout_ms: number;
  default_partitions: number;
  default_retention_ms: number;
  auto_create_topics: boolean;
  fsync: string;
}

/** Broker configuration and counters. */
export interface ServerInfo {
  version: string;
  uptime_seconds: number;
  started_at: string;
  data_dir: string;
  auth_enabled: boolean;
  topics: number;
  partitions: number;
  groups: number;
  messages: number;
  bytes: number;
  metrics: MetricsSnapshot;
  limits: ServerLimits;
}

/** Broker-wide snapshot from GET /v1/stats. */
export interface Stats {
  version: string;
  uptime_seconds: number;
  started_at: string;
  topics: number;
  partitions: number;
  groups: number;
  messages: number;
  bytes: number;
  metrics: MetricsSnapshot;
  data_dir: string;
}

/** One telemetry sample. */
export interface TelemetrySample {
  time: string;
  published_per_second: number;
  consumed_per_second: number;
  bytes_per_second: number;
  http_per_second: number;
}

/** HTTP latency summary over the retained telemetry window. */
export interface TelemetryHTTP {
  requests: number;
  requests_total: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  window_seconds: number;
}

/** Free space on the data volume. */
export interface TelemetryDisk {
  path: string;
  total_bytes: number;
  free_bytes: number;
  used_bytes: number;
  used_percent: number;
  available: boolean;
}

/** Body of GET /v1/telemetry. */
export interface Telemetry {
  generated_at: string;
  interval_seconds: number;
  window_seconds: number;
  samples: TelemetrySample[];
  counters: TelemetryCounters;
  gauges: {
    topics: number;
    partitions: number;
    groups: number;
    messages: number;
    bytes: number;
  };
  rates: {
    published_per_second: number;
    consumed_per_second: number;
    bytes_per_second: number;
    http_per_second: number;
  };
  http: TelemetryHTTP;
  disk: TelemetryDisk;
}

/** Options for a live subscription. */
export interface SubscribeRequest {
  topic: string;
  group: string;
  consumer: string;
  /** Defaults to 10; the broker caps it at 1000. */
  maxMessages?: number;
  /** Long-poll ceiling. The broker caps it at 30000 ms. */
  maxWaitMs?: number;
  /** Stops the subscription when aborted. */
  signal?: AbortSignal;
  /** Reconnect after a lost connection. Defaults to true. */
  reconnect?: boolean;
  /** First reconnect delay. Defaults to 500 ms. */
  reconnectDelayMs?: number;
  /** Backoff ceiling. Defaults to 10000 ms. */
  maxReconnectDelayMs?: number;
  /** Attempts before giving up. Defaults to Infinity. */
  maxReconnectAttempts?: number;
  /** Receives connection lifecycle events. */
  onEvent?: (event: SubscriptionEvent) => void;
}

/** Lifecycle event emitted by a Subscription. */
export type SubscriptionEvent =
  | { type: "connected" }
  | { type: "subscribed"; topic: string; group: string }
  | { type: "disconnected"; error: Error }
  | { type: "error"; error: Error }
  | { type: "reconnecting"; attempt: number; delayMs: number; error: Error }
  | { type: "draining"; drainTimeoutMs: number }
  | { type: "closed" };

/** Minimal WebSocket constructor, injectable for tests. */
export type WebSocketFactory = new (url: string) => WebSocket;

/** Client constructor options. */
export interface ClientOptions {
  /** Broker base URL, for example http://127.0.0.1:8080. */
  address: string;
  /** Bearer token. Omit when authentication is disabled. */
  token?: string;
  /** Per-request timeout. Defaults to 30000 ms. */
  timeoutMs?: number;
  /** Identifies the client in access logs. */
  userAgent?: string;
  /** Overrides fetch, mainly for tests and custom transports. */
  fetch?: typeof fetch;
  /** Overrides the WebSocket constructor, mainly for tests. */
  webSocket?: WebSocketFactory;
}
