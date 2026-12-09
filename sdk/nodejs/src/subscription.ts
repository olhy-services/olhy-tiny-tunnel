import { TinyTunnelError, isRecord, toError } from "./errors.js";
import type {
  Message,
  SubscribeRequest,
  SubscriptionEvent,
  WebSocketFactory,
} from "./types.js";
import { decodeMessage, readMessages } from "./wire.js";

const WS_OPEN = 1;

/** Wire format of a command sent to the broker. */
interface WireCommand {
  type: "subscribe" | "unsubscribe" | "ack" | "nack" | "extend" | "ping";
  topic?: string;
  group?: string;
  consumer?: string;
  max_messages?: number;
  wait_ms?: number;
  partition?: number;
  offsets?: number[];
  requeue?: boolean;
  delay_ms?: number;
}

/** Wire format of an event sent by the broker. */
interface WireEvent {
  type: string;
  topic?: string;
  group?: string;
  code?: string;
  message?: string;
  messages?: unknown;
  partition?: number;
  committed_offset?: number;
  drain_timeout_ms?: number;
}

interface Waiter {
  resolve: (message: Message | null) => void;
  reject: (error: Error) => void;
  removeAbort: () => void;
}

/** Nack options. */
export interface NackOptions {
  /** Deliver the messages again. Defaults to true. */
  requeue?: boolean;
  /** Postpone the redelivery. */
  delayMs?: number;
}

function parseEvent(value: unknown): WireEvent | null {
  if (!isRecord(value) || typeof value.type !== "string") {
    return null;
  }
  const event: WireEvent = { type: value.type };
  if (typeof value.topic === "string") {
    event.topic = value.topic;
  }
  if (typeof value.group === "string") {
    event.group = value.group;
  }
  if (typeof value.code === "string") {
    event.code = value.code;
  }
  if (typeof value.message === "string") {
    event.message = value.message;
  }
  if (Array.isArray(value.messages)) {
    event.messages = value.messages;
  }
  if (typeof value.partition === "number") {
    event.partition = value.partition;
  }
  if (typeof value.committed_offset === "number") {
    event.committed_offset = value.committed_offset;
  }
  if (typeof value.drain_timeout_ms === "number") {
    event.drain_timeout_ms = value.drain_timeout_ms;
  }
  return event;
}

function field(event: unknown, key: string): unknown {
  return isRecord(event) ? event[key] : undefined;
}

function eventError(event: WireEvent): TinyTunnelError {
  return new TinyTunnelError(event.message ?? "broker reported an error", {
    code: event.code ?? "broker_error",
  });
}

function abortError(): TinyTunnelError {
  return new TinyTunnelError("operation aborted", { code: "aborted" });
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) {
      reject(abortError());
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(abortError());
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Subscription is a live consumer over the WebSocket protocol.
 *
 * The broker pauses after each batch until the batch is acknowledged, nacked or
 * extended, or until the visibility timeout expires. Because offsets live on the
 * server, a reconnection resumes from the group's committed offsets; messages
 * that were in flight are redelivered after the visibility timeout.
 */
export class Subscription {
  /** Resolves when the first subscription is confirmed. */
  readonly ready: Promise<void>;

  private readonly base: URL;
  private readonly token: string;
  private readonly request: SubscribeRequest;
  private readonly socketFactory: WebSocketFactory;
  private readonly reconnectEnabled: boolean;
  private readonly reconnectDelayMs: number;
  private readonly maxReconnectDelayMs: number;
  private readonly maxReconnectAttempts: number;
  private readonly abort = new AbortController();

  private socket: WebSocket | null = null;
  private queue: Message[] = [];
  private waiters: Waiter[] = [];
  private closed = false;
  private stopError: Error | null = null;
  private reconnectAttempt = 0;
  private reconnecting = false;

  constructor(
    base: URL,
    token: string,
    request: SubscribeRequest,
    socketFactory: WebSocketFactory,
  ) {
    this.base = base;
    this.token = token;
    this.request = request;
    this.socketFactory = socketFactory;
    this.reconnectEnabled = request.reconnect ?? true;
    this.reconnectDelayMs = Math.max(request.reconnectDelayMs ?? 500, 1);
    this.maxReconnectDelayMs = Math.max(
      request.maxReconnectDelayMs ?? 10_000,
      this.reconnectDelayMs,
    );
    this.maxReconnectAttempts = request.maxReconnectAttempts ?? Number.POSITIVE_INFINITY;
    request.signal?.addEventListener("abort", () => this.close(), { once: true });
    this.ready = this.start();
  }

  /** True after close, or after the reconnect budget is exhausted. */
  get isClosed(): boolean {
    return this.closed;
  }

  /** Waits for the next message. Resolves null once the subscription is closed. */
  next(signal?: AbortSignal): Promise<Message | null> {
    const head = this.queue.shift();
    if (head !== undefined) {
      return Promise.resolve(head);
    }
    if (this.closed) {
      return this.stopError === null ? Promise.resolve(null) : Promise.reject(this.stopError);
    }
    if (signal?.aborted === true) {
      return Promise.reject(abortError());
    }
    return new Promise((resolve, reject) => {
      const waiter: Waiter = { resolve, reject, removeAbort: () => {} };
      if (signal !== undefined) {
        const onAbort = (): void => {
          this.removeWaiter(waiter);
          reject(abortError());
        };
        signal.addEventListener("abort", onAbort, { once: true });
        waiter.removeAbort = () => signal.removeEventListener("abort", onAbort);
      }
      this.waiters.push(waiter);
    });
  }

  /** Iterates messages until the subscription ends. */
  async *messages(signal?: AbortSignal): AsyncGenerator<Message, void, void> {
    for (;;) {
      const message = await this.next(signal);
      if (message === null) {
        return;
      }
      yield message;
    }
  }

  /** Commits one message or a batch, grouped by partition. */
  ack(messages: Message | Message[]): void {
    this.sendForEachPartition(messages, (partition, offsets) => ({
      type: "ack",
      partition,
      offsets,
    }));
  }

  /** Rejects one message or a batch. */
  nack(messages: Message | Message[], options: NackOptions = {}): void {
    const requeue = options.requeue ?? true;
    const delayMs = options.delayMs ?? 0;
    if (!Number.isFinite(delayMs) || delayMs < 0 || delayMs > 3_600_000) {
      throw new TinyTunnelError("delayMs must be between 0 and 3600000", {
        code: "invalid_request",
      });
    }
    this.sendForEachPartition(messages, (partition, offsets) => ({
      type: "nack",
      partition,
      offsets,
      requeue,
      delay_ms: delayMs,
    }));
  }

  /** Renews the visibility timeout without committing. */
  extend(messages: Message | Message[]): void {
    this.sendForEachPartition(messages, (partition, offsets) => ({
      type: "extend",
      partition,
      offsets,
    }));
  }

  /** Closes the subscription and releases every pending next(). */
  close(): void {
    if (this.closed) {
      return;
    }
    this.abort.abort();
    const socket = this.socket;
    this.socket = null;
    if (socket !== null) {
      try {
        socket.close(1000, "client closing");
      } catch {
        // The socket may already be closed.
      }
    }
    this.finish(null);
  }

  private async start(): Promise<void> {
    try {
      await this.connect();
    } catch (cause) {
      const error = toError(cause);
      this.finish(error);
      throw error;
    }
  }

  /** Opens one socket and completes the ready -> subscribe handshake. */
  private connect(): Promise<void> {
    if (this.closed) {
      return Promise.reject(new TinyTunnelError("subscription is closed", { code: "closed" }));
    }
    const socket = new this.socketFactory(this.socketURL());
    this.socket = socket;

    return new Promise((resolve, reject) => {
      let phase: "ready" | "subscribing" | "live" = "ready";
      let settled = false;

      const cleanup = (): void => {
        socket.removeEventListener("open", onOpen);
        socket.removeEventListener("message", onMessage);
        socket.removeEventListener("close", onClose);
        socket.removeEventListener("error", onError);
      };

      const fail = (cause: unknown): void => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        if (this.socket === socket) {
          this.socket = null;
        }
        try {
          socket.close();
        } catch {
          // Already closed.
        }
        reject(toError(cause));
      };

      const onOpen = (): void => {
        this.emit({ type: "connected" });
      };

      const onError = (): void => {
        // Node emits an ErrorEvent without a useful status; the close event
        // that follows reports the outcome.
      };

      const onClose = (event: Event): void => {
        const rawReason = field(event, "reason");
        const reason = typeof rawReason === "string" && rawReason !== "" ? `: ${rawReason}` : "";
        fail(
          new TinyTunnelError(`websocket closed before subscribing${reason}`, {
            code: "websocket_closed",
          }),
        );
      };

      const onMessage = (event: Event): void => {
        const data = field(event, "data");
        if (typeof data !== "string") {
          return;
        }
        let parsed: unknown;
        try {
          parsed = JSON.parse(data);
        } catch {
          return;
        }
        const wire = parseEvent(parsed);
        if (wire === null) {
          return;
        }
        if (phase === "ready") {
          if (wire.type === "error") {
            fail(eventError(wire));
            return;
          }
          if (wire.type !== "ready") {
            fail(
              new TinyTunnelError(`unexpected websocket event ${wire.type}`, {
                code: "protocol_error",
              }),
            );
            return;
          }
          phase = "subscribing";
          socket.send(JSON.stringify(this.subscribeCommand()));
          return;
        }
        if (phase === "subscribing") {
          if (wire.type === "error") {
            fail(eventError(wire));
            return;
          }
          if (wire.type !== "subscribed") {
            return;
          }
          phase = "live";
          settled = true;
          cleanup();
          this.attach(socket);
          this.emit({ type: "subscribed", topic: this.request.topic, group: this.request.group });
          resolve();
        }
      };

      socket.addEventListener("open", onOpen);
      socket.addEventListener("message", onMessage);
      socket.addEventListener("close", onClose);
      socket.addEventListener("error", onError);
    });
  }

  private subscribeCommand(): WireCommand {
    const command: WireCommand = {
      type: "subscribe",
      topic: this.request.topic,
      group: this.request.group,
      consumer: this.request.consumer,
    };
    if (this.request.maxMessages !== undefined) {
      command.max_messages = this.request.maxMessages;
    }
    if (this.request.maxWaitMs !== undefined) {
      command.wait_ms = this.request.maxWaitMs;
    }
    return command;
  }

  private attach(socket: WebSocket): void {
    socket.addEventListener("message", (event: Event) => {
      const data = field(event, "data");
      if (typeof data !== "string") {
        return;
      }
      let parsed: unknown;
      try {
        parsed = JSON.parse(data);
      } catch {
        return;
      }
      const wire = parseEvent(parsed);
      if (wire === null) {
        return;
      }
      switch (wire.type) {
        case "messages": {
          const batch = readMessages({ messages: wire.messages }).map(decodeMessage);
          this.push(batch);
          break;
        }
        case "error":
          this.emit({ type: "error", error: eventError(wire) });
          break;
        case "draining":
          this.emit({ type: "draining", drainTimeoutMs: wire.drain_timeout_ms ?? 0 });
          break;
        default:
          // ready, subscribed, pong, ack, nack and extend confirmations.
          break;
      }
    });
    socket.addEventListener("close", (event: Event) => {
      this.handleClose(socket, event);
    });
  }

  private handleClose(socket: WebSocket, event: Event): void {
    if (this.closed || this.socket !== socket) {
      return;
    }
    this.socket = null;
    const rawCode = field(event, "code");
    const code = typeof rawCode === "number" ? rawCode : 1006;
    const rawClean = field(event, "wasClean");
    const wasClean = typeof rawClean === "boolean" ? rawClean : code === 1000;
    const error = new TinyTunnelError(
      wasClean
        ? "websocket closed by the broker"
        : `websocket closed with code ${code}`,
      { code: "websocket_closed" },
    );
    this.emit({ type: "disconnected", error });
    if (!this.reconnectEnabled) {
      this.finish(error);
      return;
    }
    void this.scheduleReconnect(error);
  }

  private async scheduleReconnect(cause: Error): Promise<void> {
    if (this.reconnecting) {
      return;
    }
    this.reconnecting = true;
    let lastError = cause;
    try {
      while (!this.closed) {
        this.reconnectAttempt += 1;
        const attempt = this.reconnectAttempt;
        if (attempt > this.maxReconnectAttempts) {
          this.finish(
            new TinyTunnelError("reconnect attempts exhausted", {
              code: "reconnect_failed",
              cause: lastError,
            }),
          );
          return;
        }
        const exponent = Math.min(attempt - 1, 30);
        const delayMs = Math.min(this.reconnectDelayMs * 2 ** exponent, this.maxReconnectDelayMs);
        this.emit({ type: "reconnecting", attempt, delayMs, error: lastError });
        try {
          await sleep(delayMs, this.abort.signal);
        } catch {
          return;
        }
        if (this.closed) {
          return;
        }
        try {
          await this.connect();
          this.reconnectAttempt = 0;
          return;
        } catch (next) {
          lastError = toError(next);
        }
      }
    } finally {
      this.reconnecting = false;
    }
  }

  private push(batch: Message[]): void {
    for (const message of batch) {
      const waiter = this.takeWaiter();
      if (waiter === null) {
        this.queue.push(message);
      } else {
        waiter.resolve(message);
      }
    }
  }

  private takeWaiter(): Waiter | null {
    const waiter = this.waiters.shift();
    if (waiter === undefined) {
      return null;
    }
    waiter.removeAbort();
    return waiter;
  }

  private removeWaiter(target: Waiter): void {
    const index = this.waiters.indexOf(target);
    if (index >= 0) {
      this.waiters.splice(index, 1);
    }
    target.removeAbort();
  }

  private finish(error: Error | null): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.stopError = error;
    this.abort.abort();
    const waiters = this.waiters;
    this.waiters = [];
    for (const waiter of waiters) {
      waiter.removeAbort();
      if (error === null) {
        waiter.resolve(null);
      } else {
        waiter.reject(error);
      }
    }
    this.emit({ type: "closed" });
  }

  private sendForEachPartition(
    messages: Message | Message[],
    build: (partition: number, offsets: number[]) => WireCommand,
  ): void {
    const list = Array.isArray(messages) ? messages : [messages];
    if (list.length === 0) {
      throw new TinyTunnelError("messages cannot be empty", { code: "invalid_request" });
    }
    const byPartition = new Map<number, number[]>();
    for (const message of list) {
      const offsets = byPartition.get(message.partition);
      if (offsets === undefined) {
        byPartition.set(message.partition, [message.offset]);
      } else {
        offsets.push(message.offset);
      }
    }
    for (const [partition, offsets] of byPartition) {
      const command = build(partition, offsets);
      command.topic = this.request.topic;
      command.group = this.request.group;
      this.sendCommand(command);
    }
  }

  private sendCommand(command: WireCommand): void {
    const socket = this.socket;
    if (this.closed || socket === null || socket.readyState !== WS_OPEN) {
      throw new TinyTunnelError("subscription is not connected", { code: "disconnected" });
    }
    socket.send(JSON.stringify(command));
  }

  private socketURL(): string {
    const url = new URL(this.base.toString());
    url.protocol = this.base.protocol === "https:" ? "wss:" : "ws:";
    url.pathname = `${this.base.pathname.replace(/\/+$/, "")}/v1/ws`;
    url.search = "";
    if (this.token !== "") {
      url.searchParams.set("token", this.token);
    }
    return url.toString();
  }

  private emit(event: SubscriptionEvent): void {
    try {
      this.request.onEvent?.(event);
    } catch {
      // A listener must not break the message stream.
    }
  }
}
