import { parseErrorEnvelope, TinyTunnelError, isAbortError, isTimeoutError } from "./errors.js";
import {
  parseAudit,
  parseCommittedOffset,
  parseConsume,
  parseCreatedKey,
  parseGroup,
  parseGroups,
  parseHealth,
  parseKeys,
  parsePublishResults,
  parseRead,
  parseResetResult,
  parseServerInfo,
  parseStats,
  parseTelemetry,
  parseTopic,
  parseTopics,
} from "./parse.js";
import { Subscription } from "./subscription.js";
import type {
  APIKey,
  AuditEntry,
  ClientOptions,
  ConsumeRequest,
  ConsumeResult,
  CreateTopicOptions,
  CreatedKey,
  Group,
  Health,
  PublishMessage,
  PublishResult,
  ReadOptions,
  ReadResult,
  ResetGroupOptions,
  Role,
  ServerInfo,
  Stats,
  SubscribeRequest,
  Telemetry,
  Topic,
  UpdateTopicRetention,
  WebSocketFactory,
} from "./types.js";
import { encodePublishMessage } from "./wire.js";

const DEFAULT_TIMEOUT_MS = 30_000;

type QueryValue = string | number | boolean | undefined;

function normalizeBase(address: string): URL {
  const trimmed = address.trim();
  if (trimmed === "") {
    throw new TinyTunnelError("address is required", { code: "invalid_address" });
  }
  const withScheme = trimmed.includes("://") ? trimmed : `http://${trimmed}`;
  let url: URL;
  try {
    url = new URL(withScheme);
  } catch (cause) {
    throw new TinyTunnelError(`invalid address: ${trimmed}`, { code: "invalid_address", cause });
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new TinyTunnelError(`unsupported address protocol: ${url.protocol}`, {
      code: "invalid_address",
    });
  }
  if (url.host === "") {
    throw new TinyTunnelError(`address has no host: ${trimmed}`, { code: "invalid_address" });
  }
  url.pathname = url.pathname.replace(/\/+$/, "");
  url.search = "";
  url.hash = "";
  return url;
}

// The broker rejects unknown fields, so every helper below sends exactly the
// fields the corresponding DTO declares.

/** Client talks to one Olhy Tiny Tunnel broker. */
export class Client {
  private readonly base: URL;
  private readonly token: string;
  private readonly timeoutMs: number;
  private readonly userAgent: string;
  private readonly fetchImpl: typeof fetch;
  private readonly webSocket: WebSocketFactory;

  constructor(options: ClientOptions) {
    this.base = normalizeBase(options.address);
    this.token = options.token ?? "";
    this.timeoutMs = options.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.userAgent = options.userAgent ?? "tinytunnel-node/0.1";
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.webSocket = options.webSocket ?? globalThis.WebSocket;
  }

  /** Builds a client from TINYTUNNEL_URL and TINYTUNNEL_TOKEN. */
  static fromEnv(): Client {
    const address = process.env.TINYTUNNEL_URL ?? "http://127.0.0.1:8080";
    const token = process.env.TINYTUNNEL_TOKEN;
    return new Client(token === undefined ? { address } : { address, token });
  }

  /** Normalised base URL without credentials. */
  get address(): string {
    return this.base.origin + this.base.pathname;
  }

  /** Liveness check. Needs no token. */
  async health(signal?: AbortSignal): Promise<Health> {
    return parseHealth(await this.request("GET", "/healthz", undefined, undefined, signal));
  }

  /** Broker configuration and counters. */
  async serverInfo(signal?: AbortSignal): Promise<ServerInfo> {
    return parseServerInfo(await this.request("GET", "/v1/server", undefined, undefined, signal));
  }

  /** Broker-wide snapshot. */
  async stats(signal?: AbortSignal): Promise<Stats> {
    return parseStats(await this.request("GET", "/v1/stats", undefined, undefined, signal));
  }

  /** Short telemetry history used by the console. */
  async telemetry(signal?: AbortSignal): Promise<Telemetry> {
    return parseTelemetry(await this.request("GET", "/v1/telemetry", undefined, undefined, signal));
  }

  /** Prometheus exposition text. */
  async metrics(signal?: AbortSignal): Promise<string> {
    return this.requestText("GET", "/metrics", undefined, undefined, signal);
  }

  /** Lists every topic, including dead letter topics. */
  async topics(signal?: AbortSignal): Promise<Topic[]> {
    return parseTopics(await this.request("GET", "/v1/topics", undefined, undefined, signal));
  }

  /** Returns one topic snapshot. */
  async topic(name: string, signal?: AbortSignal): Promise<Topic> {
    return parseTopic(
      await this.request("GET", `/v1/topics/${encodeURIComponent(name)}`, undefined, undefined, signal),
    );
  }

  /** Creates a topic and its dead letter topic. */
  async createTopic(options: CreateTopicOptions, signal?: AbortSignal): Promise<Topic> {
    const body = {
      name: options.name,
      partitions: options.partitions,
      retention_ms: options.retentionMs,
      retention_bytes: options.retentionBytes,
      segment_bytes: options.segmentBytes,
    };
    return parseTopic(await this.request("POST", "/v1/topics", undefined, body, signal));
  }

  /** Removes a topic, its groups and its dead letter topic. */
  async deleteTopic(name: string, signal?: AbortSignal): Promise<void> {
    await this.requestText("DELETE", `/v1/topics/${encodeURIComponent(name)}`, undefined, undefined, signal);
  }

  /** Changes the retention policy at runtime. */
  async updateTopicRetention(
    name: string,
    options: UpdateTopicRetention,
    signal?: AbortSignal,
  ): Promise<Topic> {
    if (options.retentionMs === undefined && options.retentionBytes === undefined) {
      throw new TinyTunnelError("provide retentionMs and/or retentionBytes", {
        code: "invalid_request",
      });
    }
    const body = {
      retention_ms: options.retentionMs,
      retention_bytes: options.retentionBytes,
    };
    return parseTopic(
      await this.request(
        "PATCH",
        `/v1/topics/${encodeURIComponent(name)}`,
        undefined,
        body,
        signal,
      ),
    );
  }

  /** Removes every message but keeps offsets continuous. */
  async purgeTopic(name: string, signal?: AbortSignal): Promise<Topic> {
    return parseTopic(
      await this.request(
        "POST",
        `/v1/topics/${encodeURIComponent(name)}/purge`,
        undefined,
        undefined,
        signal,
      ),
    );
  }

  /**
   * Appends messages. The topic is created automatically when the broker allows
   * it. Pass one message or an array.
   */
  async publish(
    topic: string,
    messages: PublishMessage | PublishMessage[],
    signal?: AbortSignal,
  ): Promise<PublishResult[]> {
    const list = Array.isArray(messages) ? messages : [messages];
    if (list.length === 0) {
      throw new TinyTunnelError("publish needs at least one message", { code: "invalid_request" });
    }
    const wire = list.map(encodePublishMessage);
    return parsePublishResults(
      await this.request(
        "POST",
        `/v1/topics/${encodeURIComponent(topic)}/messages`,
        undefined,
        { messages: wire },
        signal,
      ),
    );
  }

  /** Reads raw messages from one partition. */
  async read(topic: string, options: ReadOptions = {}): Promise<ReadResult> {
    const query = {
      partition: options.partition ?? 0,
      limit: options.limit ?? 50,
      offset: options.offset === undefined ? undefined : String(options.offset),
    };
    const result = parseRead(
      await this.request(
        "GET",
        `/v1/topics/${encodeURIComponent(topic)}/messages`,
        query,
        undefined,
        options.signal,
      ),
    );
    return { messages: result.messages, nextOffset: result.nextOffset };
  }

  /** Fetches one batch for a group, long polling up to maxWaitMs. */
  async consume(request: ConsumeRequest): Promise<ConsumeResult> {
    if (request.group === "" || request.consumer === "") {
      throw new TinyTunnelError("consume needs group and consumer", { code: "invalid_request" });
    }
    return parseConsume(
      await this.request(
        "POST",
        `/v1/topics/${encodeURIComponent(request.topic)}/consume`,
        undefined,
        {
          group: request.group,
          consumer: request.consumer,
          max_messages: request.maxMessages,
          max_wait_ms: request.maxWaitMs,
          partition: request.partition,
        },
        request.signal,
      ),
    );
  }

  /** Commits offsets for one partition. The broker commits the contiguous prefix. */
  async ack(
    topic: string,
    group: string,
    partition: number,
    offsets: number | number[],
    signal?: AbortSignal,
  ): Promise<number> {
    return this.commit("ack", topic, group, partition, offsets, undefined, signal);
  }

  /** Rejects offsets. With requeue they are delivered again. */
  async nack(
    topic: string,
    group: string,
    partition: number,
    offsets: number | number[],
    requeue: boolean,
    signal?: AbortSignal,
  ): Promise<number> {
    return this.commit("nack", topic, group, partition, offsets, { requeue, delayMs: 0 }, signal);
  }

  /** Rejects offsets and postpones the redelivery by delayMs. */
  async nackWithDelay(
    topic: string,
    group: string,
    partition: number,
    offsets: number | number[],
    delayMs: number,
    requeue: boolean,
    signal?: AbortSignal,
  ): Promise<number> {
    if (!Number.isFinite(delayMs) || delayMs < 0 || delayMs > 3_600_000) {
      throw new TinyTunnelError("delayMs must be between 0 and 3600000", {
        code: "invalid_request",
      });
    }
    return this.commit("nack", topic, group, partition, offsets, { requeue, delayMs }, signal);
  }

  /** Renews the visibility timeout without committing the offsets. */
  async extend(
    topic: string,
    group: string,
    partition: number,
    offsets: number | number[],
    signal?: AbortSignal,
  ): Promise<number> {
    return this.commit("extend", topic, group, partition, offsets, undefined, signal);
  }

  /** Lists groups, optionally filtered by topic. */
  async groups(topic?: string, signal?: AbortSignal): Promise<Group[]> {
    const path =
      topic === undefined || topic === ""
        ? "/v1/groups"
        : `/v1/topics/${encodeURIComponent(topic)}/groups`;
    return parseGroups(await this.request("GET", path, undefined, undefined, signal));
  }

  /** Returns one group snapshot. */
  async group(topic: string, group: string, signal?: AbortSignal): Promise<Group> {
    return parseGroup(
      await this.request(
        "GET",
        `/v1/topics/${encodeURIComponent(topic)}/groups/${encodeURIComponent(group)}`,
        undefined,
        undefined,
        signal,
      ),
    );
  }

  /**
   * Moves committed offsets to "earliest", "latest" or a decimal offset.
   * Returns the updated group, or null when the broker could not read it back.
   */
  async resetGroup(options: ResetGroupOptions): Promise<Group | null> {
    const hasOffset = options.offset !== undefined && options.offset !== "";
    const hasTimestamp = options.timestamp !== undefined;
    if (hasOffset === hasTimestamp) {
      throw new TinyTunnelError("reset needs exactly one of offset or timestamp", {
        code: "invalid_request",
      });
    }
    const body: { partition?: number; offset?: string; timestamp?: string } = {};
    if (hasOffset) {
      body.offset = String(options.offset);
    }
    if (hasTimestamp) {
      const timestamp = options.timestamp;
      if (timestamp === undefined || Number.isNaN(timestamp.getTime())) {
        throw new TinyTunnelError("timestamp must be a valid Date", { code: "invalid_request" });
      }
      body.timestamp = timestamp.toISOString();
    }
    if (options.partition !== undefined) {
      body.partition = options.partition;
    }
    const raw = await this.requestText(
      "POST",
      `/v1/topics/${encodeURIComponent(options.topic)}/groups/${encodeURIComponent(options.group)}/reset`,
      undefined,
      body,
      options.signal,
    );
    if (raw.trim() === "") {
      return null;
    }
    return parseResetResult(JSON.parse(raw));
  }

  /** Removes a group and its offsets. */
  async deleteGroup(topic: string, group: string, signal?: AbortSignal): Promise<void> {
    await this.requestText(
      "DELETE",
      `/v1/topics/${encodeURIComponent(topic)}/groups/${encodeURIComponent(group)}`,
      undefined,
      undefined,
      signal,
    );
  }

  /** Lists environment and dynamic API keys. Admin role required. */
  async keys(signal?: AbortSignal): Promise<APIKey[]> {
    return parseKeys(await this.request("GET", "/v1/keys", undefined, undefined, signal));
  }

  /** Creates an API key. The plaintext token is returned only once. */
  async createKey(name: string, role: Role = "write", signal?: AbortSignal): Promise<CreatedKey> {
    return parseCreatedKey(
      await this.request("POST", "/v1/keys", undefined, { name, role }, signal),
    );
  }

  /** Revokes a dynamic API key. */
  async deleteKey(id: string, signal?: AbortSignal): Promise<void> {
    await this.requestText(
      "DELETE",
      `/v1/keys/${encodeURIComponent(id)}`,
      undefined,
      undefined,
      signal,
    );
  }

  /** Returns administrative actions, newest first. */
  async audit(limit?: number, signal?: AbortSignal): Promise<AuditEntry[]> {
    const query = limit === undefined ? undefined : { limit };
    return parseAudit(await this.request("GET", "/v1/audit", query, undefined, signal));
  }

  /**
   * Opens a WebSocket consumer session. Resolves after the broker confirms the
   * subscription; later connection losses are retried in the background when
   * reconnect is enabled (the default).
   */
  async subscribe(request: SubscribeRequest): Promise<Subscription> {
    if (request.topic === "" || request.group === "" || request.consumer === "") {
      throw new TinyTunnelError("subscribe needs topic, group and consumer", {
        code: "invalid_request",
      });
    }
    if (request.signal?.aborted === true) {
      throw new TinyTunnelError("subscription aborted", { code: "aborted" });
    }
    const subscription = new Subscription(this.base, this.token, request, this.webSocket);
    await subscription.ready;
    return subscription;
  }

  private async commit(
    action: "ack" | "nack" | "extend",
    topic: string,
    group: string,
    partition: number,
    offsets: number | number[],
    nack: { requeue: boolean; delayMs: number } | undefined,
    signal?: AbortSignal,
  ): Promise<number> {
    const list = Array.isArray(offsets) ? offsets : [offsets];
    if (list.length === 0) {
      throw new TinyTunnelError("offsets cannot be empty", { code: "invalid_request" });
    }
    // ack and extend accept only partition and offsets; nack also accepts
    // requeue and delay_ms. Sending extra fields makes the broker reject the
    // request, so the body is built per action.
    const body: {
      partition: number;
      offsets: number[];
      requeue?: boolean;
      delay_ms?: number;
    } = { partition, offsets: list };
    if (action === "nack" && nack !== undefined) {
      body.requeue = nack.requeue;
      body.delay_ms = nack.delayMs;
    }
    const path = `/v1/topics/${encodeURIComponent(topic)}/groups/${encodeURIComponent(group)}/${action}`;
    return parseCommittedOffset(await this.request("POST", path, undefined, body, signal));
  }

  private buildURL(path: string, query?: Record<string, QueryValue>): URL {
    const url = new URL(this.base.toString());
    url.pathname = this.base.pathname.replace(/\/+$/, "") + path;
    url.search = "";
    if (query !== undefined) {
      for (const [key, value] of Object.entries(query)) {
        if (value !== undefined) {
          url.searchParams.set(key, String(value));
        }
      }
    }
    return url;
  }

  private async request(
    method: string,
    path: string,
    query?: Record<string, QueryValue>,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<unknown> {
    const raw = await this.requestText(method, path, query, body, signal);
    try {
      const parsed: unknown = JSON.parse(raw);
      return parsed;
    } catch (cause) {
      throw new TinyTunnelError("response is not valid JSON", {
        code: "invalid_response",
        cause,
      });
    }
  }

  private async requestText(
    method: string,
    path: string,
    query?: Record<string, QueryValue>,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<string> {
    const url = this.buildURL(path, query);
    const timeout = AbortSignal.timeout(this.timeoutMs);
    const combined = signal === undefined ? timeout : AbortSignal.any([signal, timeout]);
    const headers: Record<string, string> = {
      Accept: "application/json",
      "User-Agent": this.userAgent,
    };
    if (body !== undefined) {
      headers["Content-Type"] = "application/json";
    }
    if (this.token !== "") {
      headers["Authorization"] = `Bearer ${this.token}`;
    }

    let response: Response;
    try {
      response = await this.fetchImpl(url, {
        method,
        headers,
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: combined,
      });
    } catch (cause) {
      if (signal?.aborted === true) {
        throw new TinyTunnelError("request aborted", { code: "aborted", cause });
      }
      if (timeout.aborted || isTimeoutError(cause)) {
        throw new TinyTunnelError(`request timed out after ${this.timeoutMs} ms`, {
          code: "timeout",
          cause,
        });
      }
      if (isAbortError(cause)) {
        throw new TinyTunnelError("request aborted", { code: "aborted", cause });
      }
      throw new TinyTunnelError("network error", { code: "network_error", cause });
    }

    const raw = await response.text();
    if (!response.ok) {
      const parsed = parseErrorEnvelope(raw);
      throw new TinyTunnelError(parsed?.message || `http ${response.status}`, {
        status: response.status,
        code: parsed?.code || "http_error",
      });
    }
    return raw;
  }
}
