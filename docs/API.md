# Referência da API

Versão atual: `v1` (prefixo `/v1`). O console embutido usa exatamente esta API;
não existe API privilegiada separada.

- Base local: `http://127.0.0.1:8080`
- Formato: JSON (`application/json`)
- Autenticação: `Authorization: Bearer <token>` ou `X-API-Key: <token>`
- Papéis: `read` (1) < `write` (2) < `admin` (3)
- WebSocket: `GET /v1/ws` (token também aceito via `?token=`)
- Telemetria do console: `GET /v1/telemetry` (janela curta em memória)

Quando nenhuma chave está configurada, a autenticação fica desligada e todas as
requisições recebem o papel `admin` com ator `anonymous`.

## Envelope de erro

Todo erro retorna o mesmo formato:

```json
{
  "error": {
    "code": "not_found",
    "message": "topic \"pedidos\" not found"
  }
}
```

| HTTP | `code` | Quando |
|---|---|---|
| 400 | `invalid_json` | Corpo vazio, JSON inválido ou campo desconhecido. |
| 400 | `invalid_request` | Valor fora do domínio, offset inválido, lote vazio. |
| 400 | `offset_out_of_range` | Offset anterior ao menor offset retido. |
| 401 | `unauthorized` | Token ausente ou inválido. |
| 403 | `forbidden` | Token válido sem o papel necessário. |
| 404 | `not_found` | Tópico, grupo, chave ou rota inexistente. |
| 409 | `already_exists` | Tópico já existe. |
| 413 | `body_too_large` | Corpo maior que `max_body_bytes`. |
| 429 | `rate_limited` | Muitas falhas de autenticação do mesmo IP. |
| 500 | `internal_error` | Falha inesperada (detalhe fica no log). |
| 503 | `shutting_down` | Broker em encerramento. |
| 503 | `draining` | Nova conexão `/v1/ws` durante a drenagem do shutdown. |
| 503 | `storage_failed` | Um fsync falhou; a partição recusa escritas até o processo reiniciar. |

O decoder rejeita campos desconhecidos (`DisallowUnknownFields`). Um typo em
`max_messsages` falha em vez de ser ignorado.

## Formatos de mensagem

Mensagens têm chave e valor binários. A API aceita duas representações por campo:

| Campo de entrada | Uso |
|---|---|
| `key` / `value` | Texto UTF-8. |
| `key_base64` / `value_base64` | Bytes arbitrários em base64 padrão. |

Na resposta, o broker preenche `key`/`value` quando o conteúdo é UTF-8 válido e
`key_base64`/`value_base64` caso contrário. Nunca os dois para o mesmo campo.

Um header é `{"key":"nome","value":"valor"}`. Limites: 100 headers por mensagem,
chave de header até 1 KiB, valor até 64 KiB.

---

## Saúde e metadados

### `GET /healthz` — público

```json
{
  "status": "ok",
  "ready": true,
  "version": "dev",
  "uptime_seconds": 42
}
```

Durante o shutdown o processo entra em drenagem **antes** de fechar o listener:
`GET /healthz` responde `503` com `{"status":"draining","ready":false}`. Um load
balancer que consulta o endpoint para de mandar tráfego novo antes do corte.

Se um fsync falhar em qualquer partição, o endpoint passa a responder `503` com
`{"status":"storage_failed","ready":false}` até o processo reiniciar, e as
publicações nessa partição recebem `503 storage_failed`. Leituras continuam
funcionando. O endpoint é público e não revela segredos.

### `GET /metrics` — `read`

Texto no formato Prometheus (`text/plain; version=0.0.4`). Ver a lista de
métricas no [README](../README.md#observabilidade).

### `GET /v1/server` — `read`

Informações completas do processo, limites efetivos e métricas.

```json
{
  "version": "dev",
  "uptime_seconds": 42,
  "started_at": "2026-12-05T22:00:00Z",
  "data_dir": "./data",
  "auth_enabled": true,
  "topics": 2,
  "partitions": 5,
  "groups": 1,
  "messages": 120,
  "bytes": 40960,
  "metrics": {
    "published_total": 120,
    "published_bytes_total": 40960,
    "consumed_total": 100,
    "acked_total": 100,
    "redelivered_total": 0,
    "deduped_total": 3,
    "dropped_total": 0,
    "dlq_total": 0,
    "publish_errors_total": 0,
    "consume_errors_total": 0,
    "http_requests_total": 512,
    "ws_connections": 2,
    "ws_connections_total": 14,
    "ws_slow_consumers_total": 0
  },
  "limits": {
    "max_message_bytes": 8388608,
    "max_batch": 1000,
    "max_ack_pending": 0,
    "visibility_timeout_ms": 30000,
    "max_attempts": 5,
    "session_timeout_ms": 30000,
    "dedupe_window_ms": 120000,
    "drain_timeout_ms": 5000,
    "default_partitions": 4,
    "default_retention_ms": 604800000,
    "auto_create_topics": true,
    "fsync": "interval"
  }
}
```

### `GET /v1/stats` — `read`

Mesmo conteúdo de `broker.Stats`: `version`, `uptime_seconds`, `started_at`,
`topics`, `partitions`, `groups`, `messages`, `bytes`, `metrics`, `data_dir`.

### `GET /v1/telemetry` — `read`

Histórico curto em memória usado pelo console: até 180 amostras de 5 s (15 min).
A amostragem acontece **na leitura**: a rota registra uma amostra se pelo menos
5 s se passaram desde a anterior. Broker ocioso não gera trabalho de telemetria.

```json
{
  "generated_at": "2026-12-05T22:10:00Z",
  "interval_seconds": 5,
  "window_seconds": 30,
  "samples": [
    {
      "time": "2026-12-05T22:09:30Z",
      "published_per_second": 0,
      "consumed_per_second": 0,
      "bytes_per_second": 0,
      "http_per_second": 0
    },
    {
      "time": "2026-12-05T22:09:35Z",
      "published_per_second": 2.4,
      "consumed_per_second": 2,
      "bytes_per_second": 819.2,
      "http_per_second": 10.2
    }
  ],
  "counters": {
    "published_total": 120,
    "published_bytes_total": 40960,
    "consumed_total": 100,
    "acked_total": 100,
    "redelivered_total": 0,
    "deduped_total": 3,
    "dropped_total": 0,
    "dlq_total": 0,
    "publish_errors_total": 0,
    "consume_errors_total": 0,
    "http_requests_total": 512
  },
  "gauges": {
    "topics": 2,
    "partitions": 5,
    "groups": 1,
    "messages": 120,
    "bytes": 40960
  },
  "rates": {
    "published_per_second": 2.4,
    "consumed_per_second": 2,
    "bytes_per_second": 819.2,
    "http_per_second": 10.2
  },
  "http": {
    "requests": 40,
    "requests_total": 512,
    "p50_ms": 1.8,
    "p95_ms": 4.2,
    "p99_ms": 9.1,
    "window_seconds": 30
  },
  "disk": {
    "path": "./data",
    "total_bytes": 107374182400,
    "free_bytes": 64424509440,
    "used_bytes": 42949672960,
    "used_percent": 40,
    "available": true
  }
}
```

- `samples`: série retida. A primeira amostra de cada janela não tem taxa (0);
  taxas precisam de duas amostras.
- `rates`: delta entre as duas amostras mais recentes; zero enquanto houver menos
  de duas.
- `http`: requisições e quantis de latência sobre a janela retida, calculados por
  histograma fixo em milissegundos. Sem requisições, os quantis são zero.
- `disk`: lido com `statfs` na hora da chamada. Em plataformas sem suporte,
  `available` é `false` e os campos numéricos vêm zerados — o console mostra
  estado vazio em vez de número inventado.

---

## Tópicos

### `GET /v1/topics` — `read`

```json
{ "topics": [ /* TopicStats */ ] }
```

### `POST /v1/topics` — `write`

```json
{
  "name": "pedidos",
  "partitions": 4,
  "retention_ms": 604800000,
  "retention_bytes": 0,
  "segment_bytes": 134217728
}
```

Todos os campos, exceto `name`, são opcionais e herdam os defaults do broker.
`retention_ms` e `retention_bytes` aceitam `0` para "sem limite"; `segment_bytes`
mínimo é 1 MiB. Cria também `<name>.dlq` com uma partição e a mesma retenção.

Resposta `201` com `TopicStats`:

```json
{
  "meta": {
    "name": "pedidos",
    "partitions": 4,
    "retention_ms": 604800000,
    "retention_bytes": 0,
    "segment_bytes": 134217728,
    "created_at": "2026-12-05T22:00:00Z"
  },
  "messages": 0,
  "bytes": 0,
  "partitions": [
    {
      "partition": 0,
      "oldest_offset": 0,
      "next_offset": 0,
      "messages": 0,
      "bytes": 0,
      "segments": 0
    }
  ],
  "groups": 0,
  "dlq": "pedidos.dlq"
}
```

### `GET /v1/topics/{topic}` — `read`

Retorna `TopicStats`. `404` se o tópico não existir.

### `PATCH /v1/topics/{topic}` — `admin`

```json
{ "retention_ms": 86400000, "retention_bytes": 1073741824 }
```

Informe pelo menos um dos campos. Retorna `TopicStats` atualizado. A mudança vale
para os segmentos seguintes; a retenção é aplicada pelo janitor.

### `DELETE /v1/topics/{topic}` — `admin`

Remove o tópico, as mensagens em disco, os grupos associados e a DLQ.
Resposta `204`.

### `POST /v1/topics/{topic}/purge` — `admin`

Remove as mensagens retidas sem resetar offsets nem apagar grupos. Offsets
continuam avançando. Resposta `200` com `TopicStats` atualizado.

---

## Publicação

### `POST /v1/topics/{topic}/messages` — `write`

```json
{
  "messages": [
    {
      "msg_id": "pedido-42-criado",
      "key": "pedido-42",
      "value": "{\"id\":42,\"status\":\"criado\"}",
      "headers": [{ "key": "source", "value": "erp" }],
      "timestamp": "2026-12-05T22:00:00Z",
      "partition": 2
    }
  ]
}
```

- `messages`: 1 a `max_batch` (padrão 1000).
- `partition`: opcional; se omitido, usa hash da chave ou round-robin.
- `timestamp`: opcional; o broker preenche com o horário atual (UTC) se ausente.
- `msg_id`: opcional; identificador de idempotência com até 256 bytes UTF-8, sem
  caracteres de controle. O broker grava o id no header reservado `x-msg-id`;
  enviar esse header em `headers` é rejeitado com `400`. Repetir o mesmo
  `msg_id` no mesmo tópico dentro da janela de deduplicação
  (`dedupe_window_ms`, padrão 2 min) não grava uma segunda mensagem.
- Se o tópico não existir e `auto_create_topics=true`, ele é criado com os
  defaults.

Resposta `201`:

```json
{ "published": [{ "partition": 2, "offset": 17, "deduped": false }] }
```

`deduped: true` significa que o `msg_id` já existia na janela: `partition` e
`offset` apontam para a mensagem original e nada novo foi gravado. A janela é
em memória e recomeça vazia depois de um restart.

Os offsets são atribuídos na ordem do lote dentro de cada partição.

---

## Leitura direta

### `GET /v1/topics/{topic}/messages` — `read`

Query string:

| Parâmetro | Default | Descrição |
|---|---|---|
| `partition` | `0` | Partição a ler. |
| `offset` | `earliest` | `earliest`, `latest` ou número não negativo. |
| `limit` | `50` | 1 a 1000 mensagens. |

```json
{
  "topic": "pedidos",
  "partition": 0,
  "messages": [
    {
      "topic": "pedidos",
      "partition": 0,
      "offset": 17,
      "timestamp": "2026-12-05T22:00:00Z",
      "key": "pedido-42",
      "value": "{\"id\":42}",
      "headers": [{ "key": "source", "value": "erp" }]
    }
  ],
  "next_offset": 18
}
```

Leitura direta não altera offsets de grupo. Serve para inspeção e replay manual.
Use `next_offset` como próximo `offset` para paginar.

---

## Consumo com grupo

### `POST /v1/topics/{topic}/consume` — `read`

```json
{
  "group": "billing",
  "consumer": "worker-1",
  "max_messages": 10,
  "max_wait_ms": 5000,
  "partition": null
}
```

| Campo | Default | Descrição |
|---|---|---|
| `group` | obrigatório | Nome do grupo (`[a-zA-Z0-9][a-zA-Z0-9._-]{0,190}`). |
| `consumer` | obrigatório | ID do consumidor (`[a-zA-Z0-9][a-zA-Z0-9._:@-]{0,190}`). |
| `max_messages` | `10` | 1 a 1000. |
| `max_wait_ms` | `0` | 0 a 30000. Long polling. |
| `partition` | `null` | Se informado, restringe a leitura àquela partição (sem atribuição de grupo). |

O grupo é criado no primeiro consume. Se não houver mensagens, a chamada segura
até `max_wait_ms` e retorna `200` com lista vazia.

```json
{
  "messages": [
    {
      "topic": "pedidos",
      "partition": 0,
      "offset": 17,
      "timestamp": "2026-12-05T22:00:00Z",
      "key": "pedido-42",
      "value": "{\"id\":42}",
      "headers": [],
      "attempts": 1
    }
  ],
  "partitions": [0, 2],
  "lag": 3
}
```

- `partitions`: partições atribuídas a este consumidor no momento.
- `lag`: mensagens da atribuição que ainda **não foram entregues**. Não é o
  `total_lag` do grupo; ver a diferença abaixo.
- `attempts`: número de tentativas daquela mensagem.

As mensagens retornadas ficam **in-flight** até `ack`, `nack`, `extend` ou o
visibility timeout. Um consumidor que não confirma volta a receber as mesmas
mensagens, com atraso crescente (visibility timeout, 2x, 4x, limitado a 5 min) e
`attempts` incrementado. Com `TINYTUNNEL_MAX_ACK_PENDING` configurado, o
consumidor para de receber ao atingir o limite de mensagens em voo.

### `POST /v1/topics/{topic}/groups/{group}/ack` — `read`

```json
{ "partition": 0, "offsets": [17, 18, 19] }
```

```json
{ "partition": 0, "committed_offset": 20 }
```

O offset comprometido é o maior offset contíguo confirmado. Ack de um offset que
não está in-flight retorna `400`.

### `POST /v1/topics/{topic}/groups/{group}/nack` — `read`

```json
{ "partition": 0, "offsets": [17], "requeue": true, "delay_ms": 5000 }
```

- `requeue=true`: devolve para entrega (se ainda houver tentativas).
- `delay_ms`: opcional; adia a reentrega (máximo de 1 h). Sem ele, a mensagem
  fica elegível imediatamente.
- `requeue=false`: envia direto para `<topic>.dlq`.
- Se as tentativas esgotarem (`max_attempts`), vai para a DLQ.

Resposta igual ao ack, com `committed_offset`.

### `POST /v1/topics/{topic}/groups/{group}/extend` — `read`

```json
{ "partition": 0, "offsets": [17, 18] }
```

Renova o visibility timeout das mensagens em voo sem confirmá-las — equivalente
ao *in-progress* do NATS. Use quando o processamento pode passar do visibility
timeout. Só aceita offsets que estão in-flight; resposta igual ao ack, com o
offset comprometido inalterado.

### `POST /v1/topics/{topic}/groups/{group}/reset` — `admin`

```json
{ "partition": 0, "offset": "earliest" }
```

- `offset`: `earliest`, `latest` ou número não negativo.
- `timestamp`: RFC3339; o grupo assume o primeiro offset gravado a partir desse
  horário. Se nenhuma mensagem existir a partir dele, o commit vai para o
  próximo offset do log (o fim).
- `partition`: opcional; ausente reseta todas.
- Envie **exatamente um** de `offset` ou `timestamp`. Os dois juntos, ou nenhum,
  retornam `400`.

```json
{ "partition": 1, "timestamp": "2026-12-05T22:00:00Z" }
```

Retorna `GroupStats` atualizado (ou `{"status":"reset"}` se o grupo sumir durante
a operação).

### `GET /v1/groups` — `read`

Todos os grupos de todos os tópicos: `{"groups":[/* GroupStats */]}`.

### `GET /v1/topics/{topic}/groups` — `read`

Grupos de um tópico: `{"groups":[/* GroupStats */]}`.

### `GET /v1/topics/{topic}/groups/{group}` — `read`

```json
{
  "name": "billing",
  "topic": "pedidos",
  "members": [
    { "id": "worker-1", "last_seen": "2026-12-05T22:00:05Z" }
  ],
  "partitions": [
    {
      "partition": 0,
      "consumer": "worker-1",
      "committed_offset": 20,
      "delivered_offset": 23,
      "next_offset": 30,
      "inflight": 2,
      "lag": 10
    }
  ],
  "total_lag": 10,
  "inflight": 2,
  "pending_redeliveries": 0
}
```

`total_lag` = `next_offset - committed_offset` (definição clássica).
`lag` por partição na resposta de consume = mensagens ainda não entregues.

### `DELETE /v1/topics/{topic}/groups/{group}` — `admin`

Remove o grupo e seus offsets. Resposta `204`.

---

## Chaves de API

### `GET /v1/keys` — `admin`

```json
{
  "keys": [
    {
      "id": "env-1",
      "name": "environment",
      "role": "admin",
      "prefix": "admin-loca",
      "created_at": "0001-01-01T00:00:00Z",
      "source": "env"
    },
    {
      "id": "9f2c1a0b7d3e4f56",
      "name": "billing-worker",
      "role": "write",
      "prefix": "tt_AbCdEf",
      "created_at": "2026-12-05T22:00:00Z",
      "source": "api"
    }
  ],
  "auth_model": "bearer"
}
```

Chaves de ambiente mostram apenas papel e prefixo; o token nunca é retornado.
O hash SHA-256 não aparece na API.

### `POST /v1/keys` — `admin`

```json
{ "name": "billing-worker", "role": "write" }
```

`role` default é `write`. Resposta `201`:

```json
{
  "key": {
    "id": "9f2c1a0b7d3e4f56",
    "name": "billing-worker",
    "role": "write",
    "prefix": "tt_AbCdEf",
    "created_at": "2026-12-05T22:00:00Z",
    "source": "api"
  },
  "token": "tt_AbCdEfGhIjKlMnOpQrStUvWxYz0123456789"
}
```

O `token` é exibido **uma única vez**. Guarde-o antes de fechar a resposta.

### `DELETE /v1/keys/{id}` — `admin`

Revoga uma chave dinâmica. Chaves de ambiente não podem ser revogadas pela API.
Resposta `204`.

---

## Auditoria

### `GET /v1/audit` — `admin`

Query string `limit` (1 a 1000, default 100).

```json
{
  "entries": [
    {
      "time": "2026-12-05T22:00:00Z",
      "actor": "key:billing-worker",
      "role": "write",
      "action": "topic.create",
      "target": "pedidos",
      "remote": "10.0.0.10",
      "detail": "partitions=4"
    }
  ]
}
```

Ações registradas: `topic.create`, `topic.update`, `topic.delete`, `topic.purge`,
`group.delete`, `group.reset`, `key.create`, `key.delete`.

---

## Protocolo WebSocket

`GET /v1/ws` aceita token via `Authorization` ou `?token=`. Browsers não
conseguem definir header no handshake, por isso o token por query é permitido.
A query string é omitida dos logs de acesso.

### Eventos

| `type` | Direção | Campos |
|---|---|---|
| `ready` | servidor | — |
| `subscribe` | cliente | `topic`, `group`, `consumer`, `max_messages`, `wait_ms` |
| `subscribed` | servidor | `topic`, `group` |
| `unsubscribe` | cliente | — |
| `unsubscribed` | servidor | — |
| `messages` | servidor | `topic`, `partitions`, `lag`, `messages[]` |
| `ack` / `nack` | cliente | `topic`, `group`, `partition`, `offsets[]`, `requeue`, `delay_ms` (só nack) |
| `extend` | cliente | `topic`, `group`, `partition`, `offsets[]` |
| `ack` / `nack` / `extend` | servidor | `topic`, `partition`, `committed_offset` |
| `ping` | cliente | — |
| `pong` | servidor | — |
| `draining` | servidor | `drain_timeout_ms` |
| `error` | servidor | `code`, `message` |

O servidor envia `ping` de controle a cada 30 s. O cliente deve responder com
`pong`; conexões sem atividade por 90 s são fechadas.

### Exemplo

```jsonc
// → cliente
{ "type": "subscribe", "topic": "pedidos", "group": "billing", "consumer": "worker-1", "max_messages": 10, "wait_ms": 5000 }

// ← servidor
{ "type": "subscribed", "topic": "pedidos", "group": "billing" }

// ← servidor
{
  "type": "messages",
  "topic": "pedidos",
  "partitions": [0, 2],
  "lag": 3,
  "messages": [
    { "topic": "pedidos", "partition": 0, "offset": 17, "msg_id": "pedido-42-criado", "timestamp": "2026-12-05T22:00:00Z", "key": "pedido-42", "value": "{\"id\":42}", "headers": [], "attempts": 1 }
  ]
}

// → cliente
{ "type": "ack", "topic": "pedidos", "group": "billing", "partition": 0, "offsets": [17] }

// ← servidor
{ "type": "ack", "topic": "pedidos", "partition": 0, "committed_offset": 18 }
```

Após cada lote entregue, a sessão pausa até receber `ack`/`nack`/`extend` ou até
o visibility timeout. `extend` renova o prazo sem confirmar; `nack` aceita
`delay_ms` para adiar a reentrega. O WebSocket usa a atribuição de grupo (não
aceita `partition` fixa no `subscribe`).

### Drenagem no shutdown

Quando o processo recebe `SIGTERM`/`SIGINT`, o servidor entra em drenagem antes de
fechar o listener:

1. novas conexões `/v1/ws` recebem `503` com código `draining`;
2. cada sessão ativa recebe `{"type":"draining","drain_timeout_ms":5000}`;
3. a sessão para de buscar lotes novos, mas continua aceitando `ack`, `nack` e
   `extend` das mensagens já entregues;
4. a conexão é fechada quando não há mais ack pendente ou quando
   `drain_timeout_ms` (`TINYTUNNEL_DRAIN_TIMEOUT_MS`, padrão 5 s) expira.

`GET /healthz` responde `503` durante a drenagem. O processo só termina depois de
`WaitDrained`, então um ack enviado dentro da janela ainda é gravado.

O SDK Node.js ([`sdk/nodejs`](../sdk/nodejs)) expõe o mesmo contrato com
reconexão automática:

```ts
const sub = await client.subscribe({
  topic: "pedidos", group: "billing", consumer: "worker-1",
  maxMessages: 10, maxWaitMs: 5000,
});

for await (const message of sub.messages()) {
  await process(message);
  sub.ack(message);
}
```

O SDK Go expõe esse protocolo em `pkg/client`:

```go
sub, err := c.Subscribe(ctx, client.ConsumeRequest{
	Topic: "pedidos", Group: "billing", Consumer: "worker-1",
	MaxMessages: 10, MaxWait: 5 * time.Second,
})
if err != nil {
	return err
}
defer sub.Close()

msgs, lag, err := sub.Next(ctx)
// ...
m := msgs[0]
switch process(m) {
case errTransient:
	// Adiar a reentrega de uma mensagem que falhou por dependência indisponível.
	return sub.NackWithDelay("pedidos", "billing", m.Partition, 5*time.Second, true, m.Offset)
case errSlow:
	// Trabalho que passa do visibility timeout: renovar sem confirmar.
	return sub.Extend("pedidos", "billing", m.Partition, m.Offset)
default:
	return sub.Ack("pedidos", "billing", m.Partition, m.Offset)
}
```

---

## Rate limit de autenticação

Falhas de autenticação são contadas por IP. Após 20 falhas em um minuto, novas
tentativas recebem `429` com `Retry-After: 60`. Sucessos não zeram o contador
imediatamente; a janela é deslizante por minuto. Esse limite existe para
dificultar força bruta, não para limitar tráfego legítimo.

## Idempotência

A idempotência de publicação é opcional e explícita: envie `msg_id` no publish.
Dentro da janela de deduplicação (`TINYTUNNEL_DEDUPE_WINDOW_MS`, padrão 2 min),
repetir `(tópico, msg_id)` devolve o `partition`/`offset` originais com
`deduped: true` e não grava uma segunda mensagem. Concorrência pelo mesmo id é
serializada, então o lote inteiro nunca grava o id duas vezes.

A janela é em memória e reinicia no restart: duplicatas publicadas antes do
restart são aceitas de novo. Sem `msg_id`, todo publish grava uma nova mensagem,
mesmo com chave e valor idênticos; deduplicar por chave de negócio continua sendo
responsabilidade do consumidor.
