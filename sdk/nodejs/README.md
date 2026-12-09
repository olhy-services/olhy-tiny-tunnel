# @olhy-services/tinytunnel

Cliente Node.js oficial do [Olhy Tiny Tunnel](../../README.md). Zero dependências
de runtime: usa o `fetch` e o `WebSocket` globais do Node 22.

- **HTTP**: publicar, ler, consumir, confirmar, rejeitar, renovar, tópicos,
  grupos, chaves, auditoria, estatísticas e telemetria.
- **WebSocket**: assinatura contínua com reconexão automática e backoff. Como os
  offsets ficam no servidor, a reconexão retoma do offset commitado; mensagens
  em voo são reentregues depois do visibility timeout.
- **Tipagem**: TypeScript estrito, respostas validadas antes de chegarem à API.
  Uma resposta truncada ou de versão diferente falha com
  `TinyTunnelError`/`invalid_response`, em vez de produzir campo `undefined`.

## Instalação

O pacote ainda não é publicado no registro npm. Por enquanto, instale direto do
repositório:

```bash
npm install /caminho/para/olhy-tiny-tunnel/sdk/nodejs
```

Node.js 22 ou superior (o broker não é embutido; ele roda como processo Go).

## Publicar e consumir

```ts
import { Client } from "@olhy-services/tinytunnel";

const client = new Client({
  address: "http://127.0.0.1:8080",
  token: process.env.TINYTUNNEL_TOKEN, // omita quando a autenticação está desligada
});

await client.publish("pedidos", {
  msgId: "pedido-42-criado",
  key: "pedido-42",
  value: JSON.stringify({ id: 42 }),
  headers: { source: "erp" },
});

const batch = await client.consume({
  topic: "pedidos",
  group: "billing",
  consumer: "worker-1",
  maxMessages: 10,
  maxWaitMs: 5000,
});

await client.ack(
  "pedidos",
  "billing",
  0,
  batch.messages.map((message) => message.offset),
);
```

`message.value` é `Uint8Array | null`. Use `new TextDecoder().decode(value)` para
texto. Payloads binários são enviados como `value_base64` automaticamente; o
mesmo vale para `key`.

`msgId` é opcional e ativa a deduplicação de publish: reenviar o mesmo id no
mesmo tópico dentro da janela do broker devolve o resultado original com
`deduped: true` e não grava outra mensagem. A janela é em memória
(`TINYTUNNEL_DEDUPE_WINDOW_MS`, padrão 2 min) e reinicia no restart.

## Assinatura contínua

```ts
const subscription = await client.subscribe({
  topic: "pedidos",
  group: "billing",
  consumer: "worker-1",
  maxMessages: 20,
  maxWaitMs: 5000,
  onEvent: (event) => console.log(event.type),
});

for await (const message of subscription.messages()) {
  try {
    await handle(message); // seu processamento
    subscription.ack(message);
  } catch {
    subscription.nack(message, { requeue: true, delayMs: 5000 });
  }
}
```

- `ack`, `nack` e `extend` agrupam por partição e são enviados na hora; falhas do
  broker chegam como evento `error` no `onEvent`.
- `next()` espera uma mensagem e resolve `null` quando a assinatura termina;
  `messages()` é o iterador assíncrono.
- `close()` encerra a assinatura e libera qualquer `next()` pendente.
- A reconexão tenta de novo com backoff exponencial (500 ms até 10 s por padrão).
  Ajuste com `reconnect`, `reconnectDelayMs`, `maxReconnectDelayMs` e
  `maxReconnectAttempts`. Para desligar, passe `reconnect: false`.
- Quando o broker vai desligar, ele envia `{ type: "draining", drainTimeoutMs }`
  e espera o ack do que já entregou. Confirme as mensagens em voo normalmente
  dentro desse prazo; depois do fechamento a assinatura reconecta (ou encerra, se
  `reconnect: false`).

## Erros

```ts
import { TinyTunnelError, isCode } from "@olhy-services/tinytunnel";

try {
  await client.topic("nao-existe");
} catch (error) {
  if (isCode(error, "not_found")) {
    // 404 do broker
  }
  // error.status, error.code e error.message vêm do envelope
  // {"error":{"code","message"}}; sem resposta, status = 0.
}
```

Códigos comuns: `invalid_request`, `not_found`, `already_exists`,
`offset_out_of_range`, `unauthorized`, `forbidden`, `shutting_down`,
`reconnect_failed`, `timeout`, `network_error` e `invalid_response`.

## API

O cliente espelha o contrato HTTP. Caminhos e formatos estão em
[`docs/API.md`](../../docs/API.md).

| Método | Rota |
|---|---|
| `health()` | `GET /healthz` |
| `serverInfo()` / `stats()` / `telemetry()` | `GET /v1/server`, `/v1/stats`, `/v1/telemetry` |
| `metrics()` | `GET /metrics` (texto Prometheus) |
| `topics()` / `topic(name)` | `GET /v1/topics`, `/v1/topics/{topic}` |
| `createTopic(options)` / `deleteTopic(name)` | `POST`/`DELETE /v1/topics` |
| `updateTopicRetention(name, options)` / `purgeTopic(name)` | `PATCH /v1/topics/{topic}`, `POST .../purge` |
| `publish(topic, messages)` | `POST /v1/topics/{topic}/messages` |
| `read(topic, options)` | `GET /v1/topics/{topic}/messages` |
| `consume(request)` | `POST /v1/topics/{topic}/consume` |
| `ack` / `nack` / `nackWithDelay` / `extend` | `POST /v1/topics/{topic}/groups/{group}/{action}` |
| `groups(topic?)` / `group(topic, name)` | `GET /v1/groups`, `/v1/topics/{topic}/groups` |
| `resetGroup(options)` / `deleteGroup(topic, group)` | `POST .../reset`, `DELETE .../groups/{group}` |
| `keys()` / `createKey()` / `deleteKey()` | `/v1/keys` |
| `audit(limit?)` | `GET /v1/audit` |
| `subscribe(request)` | `GET /v1/ws` (WebSocket) |

`resetGroup` aceita `offset: "earliest" | "latest" | number` ou `timestamp: Date`,
nunca os dois. Com `timestamp`, o grupo assume o primeiro offset gravado a partir
daquele instante.

## Desenvolvimento

```bash
npm install
npm run typecheck
npm test                      # testes HTTP e WebSocket com servidor falso
npm run build

# integração contra um broker real
TINYTUNNEL_URL=http://127.0.0.1:8080 npm test
```

Os testes de integração são pulados quando `TINYTUNNEL_URL` não está definido.
