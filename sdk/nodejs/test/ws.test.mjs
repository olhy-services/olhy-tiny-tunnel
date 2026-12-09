import assert from "node:assert/strict";
import { test } from "node:test";

import { Client } from "../dist/index.js";

/** Minimal stand-in for the browser/Node WebSocket used by the SDK. */
class FakeWebSocket {
  static instances = [];

  /** When positive, the next freshly opened sockets close immediately. */
  static autoCloseNext = 0;

  constructor(url) {
    this.url = url;
    this.readyState = 0;
    this.sent = [];
    this.listeners = new Map();
    FakeWebSocket.instances.push(this);
    queueMicrotask(() => {
      this.readyState = 1;
      this.dispatch("open", { type: "open" });
      if (FakeWebSocket.autoCloseNext > 0) {
        FakeWebSocket.autoCloseNext -= 1;
        this.close(1006, "refused");
      }
    });
  }

  addEventListener(type, listener) {
    const list = this.listeners.get(type);
    if (list === undefined) {
      this.listeners.set(type, [listener]);
      return;
    }
    list.push(listener);
  }

  removeEventListener(type, listener) {
    const list = this.listeners.get(type);
    if (list === undefined) {
      return;
    }
    const index = list.indexOf(listener);
    if (index >= 0) {
      list.splice(index, 1);
    }
  }

  send(data) {
    this.sent.push(JSON.parse(data));
  }

  close(code = 1000, reason = "") {
    if (this.readyState === 3) {
      return;
    }
    this.readyState = 3;
    this.dispatch("close", { type: "close", code, reason, wasClean: code === 1000 });
  }

  emit(event) {
    this.dispatch("message", { type: "message", data: JSON.stringify(event) });
  }

  dispatch(type, event) {
    for (const listener of [...(this.listeners.get(type) ?? [])]) {
      listener(event);
    }
  }
}

async function waitFor(check, label, timeoutMs = 2000) {
  const started = Date.now();
  for (;;) {
    const value = check();
    if (value) {
      return value;
    }
    if (Date.now() - started > timeoutMs) {
      throw new Error(`timed out waiting for ${label}`);
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function makeClient() {
  FakeWebSocket.instances = [];
  FakeWebSocket.autoCloseNext = 0;
  return new Client({
    address: "http://127.0.0.1:8080",
    token: "secret",
    webSocket: FakeWebSocket,
  });
}

async function open(client, request, events) {
  const pending = client.subscribe({ ...request, onEvent: (event) => events.push(event) });
  const socket = await waitFor(() => FakeWebSocket.instances[0], "socket");
  assert.equal(socket.url, "ws://127.0.0.1:8080/v1/ws?token=secret");
  socket.emit({ type: "ready" });
  await waitFor(() => socket.sent.length === 1, "subscribe command");
  assert.deepEqual(socket.sent[0], {
    type: "subscribe",
    topic: "orders",
    group: "billing",
    consumer: "worker-1",
  });
  socket.emit({ type: "subscribed" });
  const subscription = await pending;
  return { subscription, socket };
}

test("subscription handshakes, delivers and acknowledges by partition", async () => {
  const events = [];
  const client = makeClient();
  const { subscription, socket } = await open(
    client,
    { topic: "orders", group: "billing", consumer: "worker-1" },
    events,
  );

  socket.emit({
    type: "messages",
    topic: "orders",
    partitions: [0, 1],
    lag: 4,
    messages: [
      { topic: "orders", partition: 0, offset: 10, timestamp: "2026-01-01T00:00:00Z", value: "a", headers: [] },
      { topic: "orders", partition: 0, offset: 11, timestamp: "2026-01-01T00:00:01Z", value: "b", headers: [] },
      { topic: "orders", partition: 1, offset: 4, timestamp: "2026-01-01T00:00:02Z", value: "c", headers: [] },
    ],
  });

  const first = await subscription.next();
  const second = await subscription.next();
  const third = await subscription.next();
  assert.equal(first.offset, 10);
  assert.equal(second.offset, 11);
  assert.equal(third.partition, 1);

  subscription.ack([first, second]);
  subscription.ack(third);
  assert.deepEqual(socket.sent[1], {
    type: "ack",
    partition: 0,
    offsets: [10, 11],
    topic: "orders",
    group: "billing",
  });
  assert.deepEqual(socket.sent[2], {
    type: "ack",
    partition: 1,
    offsets: [4],
    topic: "orders",
    group: "billing",
  });

  subscription.nack(first, { delayMs: 250, requeue: true });
  assert.deepEqual(socket.sent[3], {
    type: "nack",
    partition: 0,
    offsets: [10],
    requeue: true,
    delay_ms: 250,
    topic: "orders",
    group: "billing",
  });

  subscription.close();
  assert.equal(await subscription.next(), null);
  assert.deepEqual(
    events.map((event) => event.type),
    ["connected", "subscribed", "closed"],
  );
});

test("subscription reconnects with backoff and resubscribes", async () => {
  const events = [];
  const client = makeClient();
  const { subscription, socket } = await open(
    client,
    {
      topic: "orders",
      group: "billing",
      consumer: "worker-1",
      reconnectDelayMs: 10,
      maxReconnectDelayMs: 20,
    },
    events,
  );

  socket.close(1006, "network lost");
  const second = await waitFor(() => FakeWebSocket.instances[1], "second socket");
  await waitFor(
    () => events.some((event) => event.type === "reconnecting"),
    "reconnecting event",
  );
  second.emit({ type: "ready" });
  await waitFor(() => second.sent.length === 1, "resubscribe");
  assert.equal(second.sent[0].type, "subscribe");
  second.emit({ type: "subscribed" });

  second.emit({
    type: "messages",
    messages: [
      { topic: "orders", partition: 0, offset: 12, timestamp: "2026-01-01T00:00:03Z", value: "d", headers: [] },
    ],
  });
  const message = await subscription.next();
  assert.equal(message.offset, 12);
  subscription.close();
});

test("subscription gives up after the reconnect budget", async () => {
  const events = [];
  const client = makeClient();
  const { subscription, socket } = await open(
    client,
    {
      topic: "orders",
      group: "billing",
      consumer: "worker-1",
      reconnectDelayMs: 5,
      maxReconnectAttempts: 1,
    },
    events,
  );
  FakeWebSocket.autoCloseNext = 10;
  socket.close(1006, "gone");
  await assert.rejects(subscription.next(), (error) => {
    assert.equal(error.code, "reconnect_failed");
    return true;
  });
  assert.ok(subscription.isClosed);
});

test("next() waits for a message and close() releases it", async () => {
  const events = [];
  const client = makeClient();
  const { subscription } = await open(
    client,
    { topic: "orders", group: "billing", consumer: "worker-1" },
    events,
  );
  const pending = subscription.next();
  subscription.close();
  assert.equal(await pending, null);
});

test("subscription surfaces draining and keeps msg_id", async () => {
  const events = [];
  const client = makeClient();
  const { subscription, socket } = await open(
    client,
    { topic: "orders", group: "billing", consumer: "worker-1" },
    events,
  );
  socket.emit({
    type: "messages",
    messages: [
      {
        topic: "orders",
        partition: 1,
        offset: 4,
        timestamp: "2026-01-01T00:00:00Z",
        msg_id: "order-4",
        value: "x",
        headers: [],
      },
    ],
  });
  const message = await subscription.next();
  assert.equal(message.msg_id, "order-4");
  socket.emit({ type: "draining", drain_timeout_ms: 5000 });
  const draining = await waitFor(
    () => events.find((event) => event.type === "draining"),
    "draining event",
  );
  assert.equal(draining.drainTimeoutMs, 5000);
  subscription.close();
});

test("subscription errors from the broker surface as events", async () => {
  const events = [];
  const client = makeClient();
  const { subscription, socket } = await open(
    client,
    { topic: "orders", group: "billing", consumer: "worker-1" },
    events,
  );
  socket.emit({ type: "error", code: "ack_failed", message: "cannot commit" });
  await waitFor(() => events.some((event) => event.type === "error"), "error event");
  const error = events.find((event) => event.type === "error").error;
  assert.equal(error.code, "ack_failed");
  subscription.close();
});
