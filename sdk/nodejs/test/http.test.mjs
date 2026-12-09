import assert from "node:assert/strict";
import { createServer } from "node:http";
import { test } from "node:test";

import { Client, TinyTunnelError, isCode } from "../dist/index.js";

/** Starts a broker stand-in and returns its address plus the recorded calls. */
async function withServer(handler, run) {
  const calls = [];
  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) {
      chunks.push(chunk);
    }
    const raw = Buffer.concat(chunks).toString("utf8");
    const call = {
      method: req.method,
      url: req.url,
      headers: req.headers,
      body: raw === "" ? undefined : JSON.parse(raw),
    };
    calls.push(call);
    const reply = await handler(call);
    res.writeHead(reply.status ?? 200, { "Content-Type": "application/json" });
    res.end(reply.body === undefined ? "" : JSON.stringify(reply.body));
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  try {
    await run(`http://127.0.0.1:${address.port}`, calls);
  } finally {
    await new Promise((resolve) => server.close(resolve));
  }
}

test("publish encodes text, binary and headers", async () => {
  await withServer(
    () => ({ status: 201, body: { published: [{ partition: 1, offset: 7 }] } }),
    async (address, calls) => {
      const client = new Client({ address, token: "secret" });
      const results = await client.publish("orders", [
        { key: "a", value: "hello", headers: { trace: "1" } },
        { value: new Uint8Array([0xff, 0xfe]) },
      ]);
      assert.deepEqual(results, [{ partition: 1, offset: 7, deduped: false }]);
      assert.equal(calls[0].method, "POST");
      assert.equal(calls[0].url, "/v1/topics/orders/messages");
      assert.equal(calls[0].headers.authorization, "Bearer secret");
      assert.deepEqual(calls[0].body, {
        messages: [{ key: "a", value: "hello", headers: [{ key: "trace", value: "1" }] }, { value_base64: "//4=" }],
      });
    },
  );
});

test("publish sends msg_id and reports deduplication", async () => {
  await withServer(
    () => ({
      status: 201,
      body: {
        published: [
          { partition: 0, offset: 9 },
          { partition: 0, offset: 9, deduped: true },
        ],
      },
    }),
    async (address, calls) => {
      const client = new Client({ address });
      const results = await client.publish("orders", [
        { value: "one", msgId: "order-1" },
        { value: "one", msgId: "order-1" },
      ]);
      assert.deepEqual(calls[0].body, {
        messages: [
          { value: "one", msg_id: "order-1" },
          { value: "one", msg_id: "order-1" },
        ],
      });
      assert.deepEqual(results, [
        { partition: 0, offset: 9, deduped: false },
        { partition: 0, offset: 9, deduped: true },
      ]);
    },
  );
});

test("ack and extend send only partition and offsets", async () => {
  await withServer(
    () => ({ body: { partition: 2, committed_offset: 42 } }),
    async (address, calls) => {
      const client = new Client({ address });
      assert.equal(await client.ack("orders", "billing", 2, [40, 41]), 42);
      assert.equal(await client.extend("orders", "billing", 2, 41), 42);
      assert.deepEqual(calls[0].body, { partition: 2, offsets: [40, 41] });
      assert.deepEqual(calls[1].body, { partition: 2, offsets: [41] });
      assert.ok(!("requeue" in calls[0].body));
      assert.ok(!("delay_ms" in calls[0].body));
    },
  );
});

test("nackWithDelay sends requeue and delay_ms", async () => {
  await withServer(
    () => ({ body: { partition: 0, committed_offset: 3 } }),
    async (address, calls) => {
      const client = new Client({ address });
      await client.nackWithDelay("orders", "billing", 0, [3], 1500, true);
      assert.deepEqual(calls[0].body, {
        partition: 0,
        offsets: [3],
        requeue: true,
        delay_ms: 1500,
      });
    },
  );
});

test("reset sends an offset and parses the group", async () => {
  const group = {
    name: "billing",
    topic: "orders",
    members: [{ id: "worker-1", last_seen: "2026-01-01T00:00:00Z" }],
    partitions: [
      {
        partition: 0,
        committed_offset: 5,
        delivered_offset: 5,
        next_offset: 5,
        inflight: 0,
        lag: 0,
      },
    ],
    total_lag: 0,
    inflight: 0,
    pending_redeliveries: 0,
  };
  await withServer(
    () => ({ body: group }),
    async (address, calls) => {
      const client = new Client({ address });
      const updated = await client.resetGroup({ topic: "orders", group: "billing", offset: "latest" });
      assert.equal(updated?.name, "billing");
      assert.deepEqual(calls[0].body, { offset: "latest" });
    },
  );
});

test("reset sends a timestamp and rejects ambiguous targets", async () => {
  const group = {
    name: "billing",
    topic: "orders",
    members: [],
    partitions: [],
    total_lag: 0,
    inflight: 0,
    pending_redeliveries: 0,
  };
  await withServer(
    () => ({ body: group }),
    async (address, calls) => {
      const client = new Client({ address });
      const at = new Date("2026-02-03T04:05:06.000Z");
      await client.resetGroup({ topic: "orders", group: "billing", timestamp: at, partition: 2 });
      assert.deepEqual(calls[0].body, { timestamp: "2026-02-03T04:05:06.000Z", partition: 2 });
      await assert.rejects(
        client.resetGroup({ topic: "orders", group: "billing", offset: "latest", timestamp: at }),
        /exactly one/,
      );
      await assert.rejects(client.resetGroup({ topic: "orders", group: "billing" }), /exactly one/);
    },
  );
});

test("reset tolerates the status fallback", async () => {
  await withServer(
    () => ({ body: { status: "reset" } }),
    async (address) => {
      const client = new Client({ address });
      assert.equal(await client.resetGroup({ topic: "orders", group: "billing", offset: 0 }), null);
    },
  );
});

test("read decodes base64 and text values", async () => {
  await withServer(
    () => ({
      body: {
        topic: "orders",
        partition: 0,
        messages: [
          { topic: "orders", partition: 0, offset: 1, timestamp: "2026-01-01T00:00:00Z", value: "one", headers: [] },
          {
            topic: "orders",
            partition: 0,
            offset: 2,
            timestamp: "2026-01-01T00:00:01Z",
            value_base64: "//4=",
            headers: [{ key: "k", value: "v" }],
            attempts: 2,
          },
        ],
        next_offset: 3,
      },
    }),
    async (address, calls) => {
      const client = new Client({ address });
      const result = await client.read("orders", { partition: 0, offset: "earliest", limit: 2 });
      assert.equal(result.nextOffset, 3);
      assert.equal(result.messages.length, 2);
      assert.equal(new TextDecoder().decode(result.messages[0].value), "one");
      assert.deepEqual([...result.messages[1].value], [0xff, 0xfe]);
      assert.equal(result.messages[1].attempts, 2);
      assert.equal(calls[0].url, "/v1/topics/orders/messages?partition=0&limit=2&offset=earliest");
    },
  );
});

test("error envelope becomes a TinyTunnelError", async () => {
  await withServer(
    () => ({ status: 404, body: { error: { code: "not_found", message: "topic orders" } } }),
    async (address) => {
      const client = new Client({ address });
      await assert.rejects(client.topic("orders"), (error) => {
        assert.ok(error instanceof TinyTunnelError);
        assert.equal(error.status, 404);
        assert.equal(error.code, "not_found");
        assert.equal(error.message, "topic orders");
        assert.ok(isCode(error, "not_found"));
        return true;
      });
    },
  );
});

test("health needs no token and server info parses limits", async () => {
  await withServer(
    (call) => {
      if (call.url === "/healthz") {
        return { body: { status: "ok", ready: true, version: "1.0", uptime_seconds: 9 } };
      }
      return {
        body: {
          version: "1.0",
          uptime_seconds: 9,
          started_at: "2026-01-01T00:00:00Z",
          data_dir: "/data",
          auth_enabled: false,
          topics: 1,
          partitions: 4,
          groups: 1,
          messages: 10,
          bytes: 100,
          metrics: { published_total: 10 },
          limits: { max_message_bytes: 8388608, auto_create_topics: true, fsync: "interval" },
        },
      };
    },
    async (address, calls) => {
      const client = new Client({ address, token: "t" });
      const health = await client.health();
      assert.equal(health.status, "ok");
      // /healthz ignores the token, so sending it on every request is harmless.
      assert.equal(calls[0].headers.authorization, "Bearer t");
      const info = await client.serverInfo();
      assert.equal(info.limits.max_message_bytes, 8388608);
      assert.equal(info.limits.auto_create_topics, true);
      assert.equal(calls[1].headers.authorization, "Bearer t");
    },
  );
});

test("invalid JSON is reported as invalid_response", async () => {
  await withServer(
    () => ({ status: 200, body: undefined }),
    async (address) => {
      const client = new Client({ address });
      await assert.rejects(client.topic("orders"), (error) => {
        assert.ok(isCode(error, "invalid_response"));
        return true;
      });
    },
  );
});

test("request timeouts use the timeout code", async () => {
  const server = createServer(() => {
    // Never responds.
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  try {
    const client = new Client({ address: `http://127.0.0.1:${address.port}`, timeoutMs: 25 });
    await assert.rejects(client.health(), (error) => {
      assert.ok(isCode(error, "timeout"));
      return true;
    });
  } finally {
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  }
});
