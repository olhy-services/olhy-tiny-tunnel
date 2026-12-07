import assert from "node:assert/strict";
import { test } from "node:test";

import { Client } from "../dist/index.js";

// Set TINYTUNNEL_URL (for example http://127.0.0.1:8080) to run this file
// against a real broker. TINYTUNNEL_TOKEN is optional.
const address = process.env.TINYTUNNEL_URL;
const token = process.env.TINYTUNNEL_TOKEN;
const skip = address === undefined ? "set TINYTUNNEL_URL to run integration tests" : false;

function makeClient() {
  return new Client(token === undefined ? { address } : { address, token });
}

test("end to end: publish, read, consume, ack and subscribe", { skip }, async (t) => {
  const client = makeClient();
  const suffix = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  const topic = `sdk-it-${suffix}`;
  const first = `g1-${suffix}`;
  const second = `g2-${suffix}`;
  const consumer = `c-${suffix}`;

  await client.createTopic({ name: topic, partitions: 1, retentionMs: 3_600_000 });
  t.after(async () => {
    await client.deleteTopic(topic).catch(() => undefined);
  });

  const published = await client.publish(topic, [
    { value: "hello", headers: { trace: suffix }, partition: 0 },
    { value: new Uint8Array([0x00, 0x01, 0x02]), partition: 0 },
  ]);
  assert.equal(published.length, 2);
  assert.equal(published[0].partition, 0);
  assert.equal(published[0].offset + 1, published[1].offset);

  const read = await client.read(topic, { partition: 0, offset: "earliest", limit: 10 });
  assert.ok(read.messages.length >= 2);
  const hello = read.messages.find((message) => message.headers.some((h) => h.value === suffix));
  assert.ok(hello);
  assert.equal(new TextDecoder().decode(hello.value), "hello");
  const binary = read.messages.find((message) => message.value?.length === 3);
  assert.deepEqual([...binary.value], [0x00, 0x01, 0x02]);

  const consumed = await client.consume({
    topic,
    group: first,
    consumer,
    maxMessages: 10,
    maxWaitMs: 2000,
  });
  assert.ok(consumed.messages.length >= 2);
  assert.equal(consumed.partitions.includes(0), true);
  await client.ack(topic, first, 0, consumed.messages.map((message) => message.offset));

  const progress = await client.group(topic, first);
  assert.equal(progress.total_lag, 0);
  assert.equal(progress.partitions[0].committed_offset, published[1].offset + 1);

  const subscription = await client.subscribe({
    topic,
    group: second,
    consumer,
    maxMessages: 10,
    maxWaitMs: 1000,
    reconnect: false,
  });
  t.after(() => subscription.close());
  const received = [await subscription.next(), await subscription.next()];
  assert.ok(received[0]);
  assert.ok(received[1]);
  assert.deepEqual(
    received.map((message) => message.offset),
    [published[0].offset, published[1].offset],
  );
  subscription.ack(received);
  const tail = await client.consume({
    topic,
    group: second,
    consumer,
    maxMessages: 10,
    maxWaitMs: 0,
  });
  assert.equal(tail.messages.length, 0);
  subscription.close();

  const info = await client.serverInfo();
  assert.equal(typeof info.limits.max_message_bytes, "number");
  const health = await client.health();
  assert.equal(health.status, "ok");
});

test("reset replays a group from the earliest offset", { skip }, async (t) => {
  const client = makeClient();
  const suffix = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  const topic = `sdk-reset-${suffix}`;
  const group = `g-${suffix}`;
  const consumer = `c-${suffix}`;

  await client.createTopic({ name: topic, partitions: 1 });
  t.after(async () => {
    await client.deleteTopic(topic).catch(() => undefined);
  });
  await client.publish(topic, [{ value: "a", partition: 0 }, { value: "b", partition: 0 }]);

  const consumed = await client.consume({
    topic,
    group,
    consumer,
    maxMessages: 10,
    maxWaitMs: 2000,
  });
  assert.equal(consumed.messages.length, 2);
  await client.ack(topic, group, 0, consumed.messages.map((message) => message.offset));
  assert.equal((await client.group(topic, group)).total_lag, 0);

  const reset = await client.resetGroup({ topic, group, partition: 0, offset: "earliest" });
  assert.ok(reset);
  assert.equal(reset.total_lag, 2);

  const replayed = await client.consume({
    topic,
    group,
    consumer,
    maxMessages: 10,
    maxWaitMs: 2000,
  });
  assert.equal(replayed.messages.length, 2);
});
