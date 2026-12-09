import { TinyTunnelError, isRecord } from "./errors.js";
import type {
  APIKey,
  AuditEntry,
  CreatedKey,
  Group,
  GroupMember,
  Health,
  Message,
  MetricsSnapshot,
  PartitionAssignment,
  PartitionStats,
  PublishResult,
  Role,
  ServerInfo,
  ServerLimits,
  Stats,
  Telemetry,
  TelemetryCounters,
  TelemetryDisk,
  TelemetryHTTP,
  TelemetrySample,
  Topic,
  TopicMeta,
} from "./types.js";
import { decodeMessage, readMessages } from "./wire.js";

// Every response is validated here before it reaches the typed API. The broker
// is trusted to be correct, but a proxy, a version mismatch or a truncated body
// must fail with a clear error instead of producing undefined fields later.

function invalid(path: string, expected: string): TinyTunnelError {
  return new TinyTunnelError(`invalid response: ${path} must be ${expected}`, {
    code: "invalid_response",
  });
}

function obj(value: unknown, path: string): Record<string, unknown> {
  if (!isRecord(value)) {
    throw invalid(path, "an object");
  }
  return value;
}

function str(source: Record<string, unknown>, key: string, path: string): string {
  const value = source[key];
  if (typeof value !== "string") {
    throw invalid(`${path}.${key}`, "a string");
  }
  return value;
}

function optStr(source: Record<string, unknown>, key: string): string | undefined {
  const value = source[key];
  return typeof value === "string" ? value : undefined;
}

function num(source: Record<string, unknown>, key: string, path: string): number {
  const value = source[key];
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw invalid(`${path}.${key}`, "a number");
  }
  return value;
}

function optNum(source: Record<string, unknown>, key: string, fallback: number): number {
  const value = source[key];
  return typeof value === "number" && Number.isFinite(value) ? value : fallback;
}

function optBool(source: Record<string, unknown>, key: string, fallback: boolean): boolean {
  const value = source[key];
  return typeof value === "boolean" ? value : fallback;
}

function arr(value: unknown, path: string): unknown[] {
  if (!Array.isArray(value)) {
    throw invalid(path, "an array");
  }
  return value;
}

function numArr(value: unknown, path: string): number[] {
  const out: number[] = [];
  for (const item of arr(value, path)) {
    if (typeof item === "number" && Number.isFinite(item)) {
      out.push(item);
    }
  }
  return out;
}

/** Parses a list response wrapped in one key, for example {"topics":[...]}. */
function listOf(value: unknown, key: string): unknown[] {
  const source = obj(value, "response");
  return arr(source[key], key);
}

/** Decodes a batch of wire messages. */
export function parseMessages(value: unknown): Message[] {
  return readMessages(value).map(decodeMessage);
}

/** Parses {"published":[...]}. */
export function parsePublishResults(value: unknown): PublishResult[] {
  const out: PublishResult[] = [];
  for (const item of listOf(value, "published")) {
    const o = obj(item, "published[]");
    out.push({
      partition: num(o, "partition", "published[]"),
      offset: num(o, "offset", "published[]"),
      deduped: optBool(o, "deduped", false),
    });
  }
  return out;
}

function parsePartitionStats(value: unknown): PartitionStats {
  const o = obj(value, "partitions[]");
  return {
    partition: num(o, "partition", "partitions[]"),
    oldest_offset: optNum(o, "oldest_offset", 0),
    next_offset: optNum(o, "next_offset", 0),
    messages: optNum(o, "messages", 0),
    bytes: optNum(o, "bytes", 0),
    segments: optNum(o, "segments", 0),
  };
}

function parseTopicMeta(value: unknown): TopicMeta {
  const o = obj(value, "meta");
  return {
    name: str(o, "name", "meta"),
    partitions: optNum(o, "partitions", 0),
    retention_ms: optNum(o, "retention_ms", 0),
    retention_bytes: optNum(o, "retention_bytes", 0),
    segment_bytes: optNum(o, "segment_bytes", 0),
    created_at: str(o, "created_at", "meta"),
  };
}

/** Parses one topic snapshot. */
export function parseTopic(value: unknown): Topic {
  const o = obj(value, "topic");
  const dlq = optStr(o, "dlq");
  const topic: Topic = {
    meta: parseTopicMeta(o.meta),
    messages: optNum(o, "messages", 0),
    bytes: optNum(o, "bytes", 0),
    partitions: arr(o.partitions, "partitions").map(parsePartitionStats),
    groups: optNum(o, "groups", 0),
  };
  if (dlq !== undefined) {
    topic.dlq = dlq;
  }
  return topic;
}

/** Parses {"topics":[...]}. */
export function parseTopics(value: unknown): Topic[] {
  return listOf(value, "topics").map(parseTopic);
}

function parseGroupMember(value: unknown): GroupMember {
  const o = obj(value, "members[]");
  return {
    id: str(o, "id", "members[]"),
    last_seen: str(o, "last_seen", "members[]"),
  };
}

function parseAssignment(value: unknown): PartitionAssignment {
  const o = obj(value, "partitions[]");
  const assignment: PartitionAssignment = {
    partition: num(o, "partition", "partitions[]"),
    committed_offset: optNum(o, "committed_offset", 0),
    delivered_offset: optNum(o, "delivered_offset", 0),
    next_offset: optNum(o, "next_offset", 0),
    inflight: optNum(o, "inflight", 0),
    lag: optNum(o, "lag", 0),
  };
  const consumer = optStr(o, "consumer");
  if (consumer !== undefined) {
    assignment.consumer = consumer;
  }
  return assignment;
}

/** Parses one consumer group snapshot. */
export function parseGroup(value: unknown): Group {
  const o = obj(value, "group");
  return {
    name: str(o, "name", "group"),
    topic: str(o, "topic", "group"),
    members: arr(o.members, "members").map(parseGroupMember),
    partitions: arr(o.partitions, "partitions").map(parseAssignment),
    total_lag: optNum(o, "total_lag", 0),
    inflight: optNum(o, "inflight", 0),
    pending_redeliveries: optNum(o, "pending_redeliveries", 0),
  };
}

/** Parses {"groups":[...]}. */
export function parseGroups(value: unknown): Group[] {
  return listOf(value, "groups").map(parseGroup);
}

/** Parses a consume response. */
export function parseConsume(value: unknown): { messages: Message[]; partitions: number[]; lag: number } {
  const o = obj(value, "consume");
  return {
    messages: parseMessages(o),
    partitions: numArr(o.partitions, "partitions"),
    lag: optNum(o, "lag", 0),
  };
}

/** Parses a read response. */
export function parseRead(value: unknown): { messages: Message[]; nextOffset: number } {
  const o = obj(value, "read");
  return {
    messages: parseMessages(o),
    nextOffset: optNum(o, "next_offset", 0),
  };
}

function parseMetrics(value: unknown): MetricsSnapshot {
  const o = obj(value, "metrics");
  return {
    published_total: optNum(o, "published_total", 0),
    published_bytes_total: optNum(o, "published_bytes_total", 0),
    deduped_total: optNum(o, "deduped_total", 0),
    consumed_total: optNum(o, "consumed_total", 0),
    acked_total: optNum(o, "acked_total", 0),
    redelivered_total: optNum(o, "redelivered_total", 0),
    dropped_total: optNum(o, "dropped_total", 0),
    dlq_total: optNum(o, "dlq_total", 0),
    publish_errors_total: optNum(o, "publish_errors_total", 0),
    consume_errors_total: optNum(o, "consume_errors_total", 0),
    http_requests_total: optNum(o, "http_requests_total", 0),
    ws_connections: optNum(o, "ws_connections", 0),
    ws_connections_total: optNum(o, "ws_connections_total", 0),
    ws_slow_consumers_total: optNum(o, "ws_slow_consumers_total", 0),
  };
}

function parseLimits(value: unknown): ServerLimits {
  const o = obj(value, "limits");
  return {
    max_message_bytes: optNum(o, "max_message_bytes", 0),
    max_batch: optNum(o, "max_batch", 0),
    max_ack_pending: optNum(o, "max_ack_pending", 0),
    visibility_timeout_ms: optNum(o, "visibility_timeout_ms", 0),
    max_attempts: optNum(o, "max_attempts", 0),
    session_timeout_ms: optNum(o, "session_timeout_ms", 0),
    dedupe_window_ms: optNum(o, "dedupe_window_ms", 0),
    drain_timeout_ms: optNum(o, "drain_timeout_ms", 0),
    default_partitions: optNum(o, "default_partitions", 0),
    default_retention_ms: optNum(o, "default_retention_ms", 0),
    auto_create_topics: optBool(o, "auto_create_topics", false),
    fsync: optStr(o, "fsync") ?? "",
  };
}

/** Parses GET /v1/server. */
export function parseServerInfo(value: unknown): ServerInfo {
  const o = obj(value, "server");
  return {
    version: str(o, "version", "server"),
    uptime_seconds: optNum(o, "uptime_seconds", 0),
    started_at: str(o, "started_at", "server"),
    data_dir: str(o, "data_dir", "server"),
    auth_enabled: optBool(o, "auth_enabled", false),
    topics: optNum(o, "topics", 0),
    partitions: optNum(o, "partitions", 0),
    groups: optNum(o, "groups", 0),
    messages: optNum(o, "messages", 0),
    bytes: optNum(o, "bytes", 0),
    metrics: parseMetrics(o.metrics),
    limits: parseLimits(o.limits),
  };
}

/** Parses GET /v1/stats. */
export function parseStats(value: unknown): Stats {
  const o = obj(value, "stats");
  return {
    version: str(o, "version", "stats"),
    uptime_seconds: optNum(o, "uptime_seconds", 0),
    started_at: str(o, "started_at", "stats"),
    topics: optNum(o, "topics", 0),
    partitions: optNum(o, "partitions", 0),
    groups: optNum(o, "groups", 0),
    messages: optNum(o, "messages", 0),
    bytes: optNum(o, "bytes", 0),
    metrics: parseMetrics(o.metrics),
    data_dir: str(o, "data_dir", "stats"),
  };
}

/** Parses GET /healthz. */
export function parseHealth(value: unknown): Health {
  const o = obj(value, "health");
  return {
    status: str(o, "status", "health"),
    ready: optBool(o, "ready", false),
    version: str(o, "version", "health"),
    uptime_seconds: optNum(o, "uptime_seconds", 0),
  };
}

function parseSample(value: unknown): TelemetrySample {
  const o = obj(value, "samples[]");
  return {
    time: str(o, "time", "samples[]"),
    published_per_second: optNum(o, "published_per_second", 0),
    consumed_per_second: optNum(o, "consumed_per_second", 0),
    bytes_per_second: optNum(o, "bytes_per_second", 0),
    http_per_second: optNum(o, "http_per_second", 0),
  };
}

function parseTelemetryHTTP(value: unknown): TelemetryHTTP {
  const o = obj(value, "http");
  return {
    requests: optNum(o, "requests", 0),
    requests_total: optNum(o, "requests_total", 0),
    p50_ms: optNum(o, "p50_ms", 0),
    p95_ms: optNum(o, "p95_ms", 0),
    p99_ms: optNum(o, "p99_ms", 0),
    window_seconds: optNum(o, "window_seconds", 0),
  };
}

function parseTelemetryDisk(value: unknown): TelemetryDisk {
  const o = obj(value, "disk");
  return {
    path: optStr(o, "path") ?? "",
    total_bytes: optNum(o, "total_bytes", 0),
    free_bytes: optNum(o, "free_bytes", 0),
    used_bytes: optNum(o, "used_bytes", 0),
    used_percent: optNum(o, "used_percent", 0),
    available: optBool(o, "available", false),
  };
}

/** Parses GET /v1/telemetry. */
export function parseTelemetry(value: unknown): Telemetry {
  const o = obj(value, "telemetry");
  const counters: TelemetryCounters = parseMetrics(o.counters);
  const gauges = obj(o.gauges, "gauges");
  const rates = obj(o.rates, "rates");
  return {
    generated_at: str(o, "generated_at", "telemetry"),
    interval_seconds: optNum(o, "interval_seconds", 0),
    window_seconds: optNum(o, "window_seconds", 0),
    samples: arr(o.samples, "samples").map(parseSample),
    counters,
    gauges: {
      topics: optNum(gauges, "topics", 0),
      partitions: optNum(gauges, "partitions", 0),
      groups: optNum(gauges, "groups", 0),
      messages: optNum(gauges, "messages", 0),
      bytes: optNum(gauges, "bytes", 0),
    },
    rates: {
      published_per_second: optNum(rates, "published_per_second", 0),
      consumed_per_second: optNum(rates, "consumed_per_second", 0),
      bytes_per_second: optNum(rates, "bytes_per_second", 0),
      http_per_second: optNum(rates, "http_per_second", 0),
    },
    http: parseTelemetryHTTP(o.http),
    disk: parseTelemetryDisk(o.disk),
  };
}

function parseRole(value: unknown): Role {
  if (value === "read" || value === "write" || value === "admin") {
    return value;
  }
  return "read";
}

function parseKey(value: unknown): APIKey {
  const o = obj(value, "key");
  return {
    id: str(o, "id", "key"),
    name: str(o, "name", "key"),
    role: parseRole(o.role),
    prefix: str(o, "prefix", "key"),
    created_at: str(o, "created_at", "key"),
    source: str(o, "source", "key"),
  };
}

/** Parses {"keys":[...]}. */
export function parseKeys(value: unknown): APIKey[] {
  return listOf(value, "keys").map(parseKey);
}

/** Parses {"key":{...},"token":"..."}. */
export function parseCreatedKey(value: unknown): CreatedKey {
  const o = obj(value, "created_key");
  return {
    key: parseKey(o.key),
    token: str(o, "token", "created_key"),
  };
}

function parseAuditEntry(value: unknown): AuditEntry {
  const o = obj(value, "entries[]");
  const entry: AuditEntry = {
    time: str(o, "time", "entries[]"),
    actor: str(o, "actor", "entries[]"),
    role: str(o, "role", "entries[]"),
    action: str(o, "action", "entries[]"),
  };
  const target = optStr(o, "target");
  if (target !== undefined) {
    entry.target = target;
  }
  const remote = optStr(o, "remote");
  if (remote !== undefined) {
    entry.remote = remote;
  }
  const detail = optStr(o, "detail");
  if (detail !== undefined) {
    entry.detail = detail;
  }
  return entry;
}

/** Parses {"entries":[...]}. */
export function parseAudit(value: unknown): AuditEntry[] {
  return listOf(value, "entries").map(parseAuditEntry);
}

/** Parses {"status":"reset"} or a group snapshot. */
export function parseResetResult(value: unknown): Group | null {
  if (!isRecord(value) || typeof value.name !== "string") {
    return null;
  }
  return parseGroup(value);
}

/** Reads a committed offset from an ack, nack or extend response. */
export function parseCommittedOffset(value: unknown): number {
  const o = obj(value, "commit");
  return optNum(o, "committed_offset", 0);
}
