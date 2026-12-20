# Olhy Tiny Tunnel

[![CI](https://img.shields.io/github/actions/workflow/status/olhy-services/olhy-tiny-tunnel/ci.yml?branch=main&label=ci)](https://github.com/olhy-services/olhy-tiny-tunnel/actions)
[![Go](https://img.shields.io/github/go-mod/go-version/olhy-services/olhy-tiny-tunnel)](https://go.dev)
[![License](https://img.shields.io/github/license/olhy-services/olhy-tiny-tunnel)](LICENSE)

**Site:** [tiny-tunnel.olhy.com.br](https://tiny-tunnel.olhy.com.br) — simulador interativo do broker, arquitetura, API e início rápido.

Broker de mensagens leve, single-node, escrito em Go. Fala HTTP/JSON e WebSocket,
guarda tudo em disco com um log append-only por partição e traz um console
administrativo embutido no próprio binário — sem JVM, sem cluster obrigatório,
sem etapa de build no frontend.

O objetivo é ser o broker que você sobe em um servidor pequeno e consegue
entender inteiro: um binário, um diretório de dados, uma API HTTP previsível.

---

## Por que existe

Kafka, NATS e RabbitMQ resolvem problemas grandes, mas cobram um preço de
operação que nem toda aplicação precisa pagar. Para filas de trabalho, eventos
de domínio, fan-out de webhooks e pipelines internos, muitas vezes o que falta é
um broker com:

- **uma unidade de deploy** (binário estático, sem runtime externo);
- **um formato de fio legível** (JSON sobre HTTP, depurável com `curl`);
- **um console que já vem junto**, para operar sem instalar outra ferramenta;
- **persistência previsível** (segmentos em disco, CRC, retenção por tempo e tamanho).

O Tiny Tunnel ocupa esse espaço. Ele não tenta ser compatível com nenhum protocolo
existente: o protocolo é dele, documentado em [`docs/API.md`](docs/API.md).

## O que você ganha

- Tópicos com partições, offsets monotônicos e chave de particionamento.
- Publicação idempotente opcional por `msg_id`, com janela de deduplicação em
  memória e métrica de duplicatas suprimidas.
- Consumer groups com offsets no servidor, long polling, visibility timeout,
  ack/nack, extensão de prazo (*in-progress*), reentrega com backoff, limite
  opcional de mensagens em voo por consumidor e reset por offset, `earliest`,
  `latest` ou timestamp.
- Dead letter topic automático por tópico (`<topico>.dlq`), terminal.
- Retenção por tempo e/ou tamanho, com remoção de segmentos antigos sem parar a escrita.
- Fsync configurável (`always`, `interval`, `never`) e recuperação de cauda
  parcialmente escrita após queda.
- Autenticação por chaves de API com papéis `read`, `write` e `admin`, chaves
  dinâmicas persistidas como hash SHA-256 e diário de auditoria.
- Console embutido (HTML/CSS/JS puro, `go:embed`) para criar tópicos, publicar,
  ler, consumir, inspecionar grupos, gerenciar chaves e ver a auditoria.
- Telemetria curta no console: taxas de publicação/consumo/HTTP, latência p95 e
  disco livre, amostrados na leitura — sem goroutine de fundo.
- `/metrics` no formato Prometheus (contadores, gauges de WebSocket e histograma
  de latência HTTP) e `/healthz` público, que responde `503` durante o shutdown
  e quando um fsync falha.
- SDK Go em `pkg/client`, SDK Node.js em `sdk/nodejs` e CLI `tinytunnel` no
  mesmo binário, com `bench` para medir vazão e latência de publicação, uma a uma
  ou em lote. Números de referência em [docs/BENCHMARK.md](docs/BENCHMARK.md).
- WebSocket com reconexão automática nos dois SDKs e drenagem no shutdown: o
  servidor avisa `draining`, espera o ack do que já entregou e só então fecha.

## O que ele não é

| | Tiny Tunnel | Kafka | NATS JetStream | RabbitMQ |
|---|---|---|---|---|
| Protocolo | HTTP/JSON + WebSocket | binário próprio | binário próprio | AMQP |
| Deploy | 1 binário | cluster + KRaft/ZooKeeper | 1 binário | Erlang + plugins |
| Modelo | tópicos, partições, offsets | tópicos, partições, offsets | streams + subjects | filas e exchanges |
| Entrega | at-least-once | at-least-once / exactly-once | at-least-once | at-least-once |
| Cluster | não (single-node) | sim | sim | sim |
| Transações | não | sim | sim | sim |
| Console | embutido | externo | externo | externo |

Se você precisa de replicação entre data centers, transações distribuídas ou
throughput de milhões de mensagens por segundo, use um dos projetos acima. Se
precisa de um broker que caiba na cabeça e no servidor, continue lendo.

Um modelo só: tópico com partições e consumer groups cobre fan-out (um grupo por
serviço), fila (vários consumers no mesmo grupo) e replay (`reset` do offset).
Não há subjects, exchanges nem bindings; a decisão está na
[ADR 0009](docs/adr/0009-um-modelo-topico-particao-grupo.md).

---

## Início rápido

### Build local

Requisitos: Go 1.22+.

```bash
git clone https://github.com/olhy-services/olhy-tiny-tunnel.git
cd olhy-tiny-tunnel
make build
./bin/tinytunnel serve
```

Abra <http://localhost:8080>. O console é servido pelo próprio broker.

Sem chaves configuradas, o broker sobe **aberto** e o console não pede login.
Isso é conveniente para avaliar e perigoso em rede exposta. Para exigir
autenticação desde o primeiro segundo:

```bash
TINYTUNNEL_API_KEYS="admin-local:admin" ./bin/tinytunnel serve
```

### Docker

```bash
docker build -t olhy-tinytunnel:dev .
docker run --rm -p 8080:8080 -v tt-data:/data olhy-tinytunnel:dev
```

Ou com Compose:

```bash
docker compose up --build
```

### Primeiros passos pela CLI

```bash
export TINYTUNNEL_URL=http://127.0.0.1:8080
export TINYTUNNEL_TOKEN=admin-local   # apenas se a autenticação estiver ligada

tinytunnel topics create pedidos --partitions 4 --retention 168h
tinytunnel produce pedidos '{"id":42,"status":"criado"}' --key pedido-42
tinytunnel consume pedidos --group billing --once
tinytunnel topics info pedidos
tinytunnel groups ls pedidos
```

O comando `consume` usa ack automático por padrão. Use `--once` para pegar um
lote e sair, `--ws` para usar o protocolo WebSocket e `--no-ack` para deixar as
mensagens voltarem após o visibility timeout.

---

## Conceitos

| Conceito | Definição |
|---|---|
| **Tópico** | Fluxo nomeado de mensagens, dividido em partições. Nome segue `[a-zA-Z0-9][a-zA-Z0-9._-]{0,190}`; prefixo `__` é reservado. |
| **Partição** | Log append-only independente, com offsets próprios. É a unidade de paralelismo. |
| **Offset** | Posição monotônica de uma mensagem dentro de uma partição. Continua avançando após purge. |
| **Chave** | Bytes opcionais usados para escolher a partição (`FNV-1a 32` módulo o número de partições). |
| **Grupo** | Conjunto de consumidores que divide as partições de um tópico. Offsets ficam no servidor. |
| **Consumer** | Identidade dentro do grupo. Partições são atribuídas por `partição % número de membros`, com membros ordenados por ID. |
| **Dead letter** | Tópico `<topico>.dlq` criado junto com o tópico normal. Recebe mensagens que esgotaram as tentativas. |
| **Visibility timeout** | Tempo que uma mensagem entregue fica reservada antes de voltar para reentrega. |

### Como a partição é escolhida

1. `partition` explícita na mensagem, se válida;
2. senão, hash FNV-1a da chave, módulo o número de partições;
3. senão, round-robin por tópico.

Mensagens com a mesma chave caem na mesma partição, o que preserva a ordem
**por chave**. A ordem global do tópico não é garantida — assim como em qualquer
broker particionado.

---

## Arquitetura

```
                        HTTP/JSON + WebSocket
                                 │
                    ┌────────────▼────────────┐
                    │       internal/api       │
                    │ auth · CORS · headers    │
                    │ rotas · handlers · WS    │
                    └───────┬─────────┬────────┘
                            │         │
              ┌─────────────▼──┐   ┌──▼─────────────┐
              │ internal/broker│   │ internal/auth  │
              │ tópicos        │   │ internal/audit │
              │ partições      │   └────────────────┘
              │ grupos · DLQ   │
              │ offsets        │
              └───────┬────────┘
                      │
        ┌─────────────┼──────────────┐
        ▼             ▼              ▼
  ┌──────────┐  ┌──────────┐  ┌─────────────┐
  │ partição │  │ partição │  │ offsets por │
  │    0     │  │    N     │  │ grupo/tópico│
  └────┬─────┘  └────┬─────┘  └──────┬──────┘
       │             │               │
       ▼             ▼               ▼
  segmentos .log + .index       offsets.jsonl
       (internal/logstore)
```

### Pacotes

| Pacote | Responsabilidade |
|---|---|
| `cmd/tinytunnel` | Binário único: `serve` (broker) e comandos remotos (`topics`, `produce`, `consume`, `groups`, `keys`, `health`). |
| `internal/config` | Leitura de ambiente, flags, defaults, validação e avisos. |
| `internal/logstore` | Log append-only por partição: segmentos, CRC32-C, índice esparso, recuperação de cauda, retenção. |
| `internal/broker` | Tópicos, partições, publish/read, consumer groups, atribuição, ack/nack, DLQ, offsets e métricas. |
| `internal/auth` | Chaves de API de ambiente e dinâmicas, hash SHA-256, papéis, comparação em tempo constante. |
| `internal/audit` | Diário append-only das ações administrativas, com os últimos N registros em memória. |
| `internal/telemetry` | Janela curta de taxas, latência HTTP e disco livre para o console, amostrada na leitura. |
| `internal/api` | Superfície HTTP e WebSocket, middlewares de auth/CORS/headers/log, handlers e envelopes de erro. |
| `internal/web` | Console embutido via `go:embed` (HTML, CSS e JS sem build). |
| `pkg/client` | SDK Go (HTTP e WebSocket) usado pela CLI e disponível para aplicações. |
| `sdk/nodejs` | SDK Node.js/TypeScript (HTTP e WebSocket), sem dependências de runtime. |

### Caminho de escrita

1. `POST /v1/topics/{topic}/messages` recebe um lote (até `max_batch`, padrão 1000).
2. Cada mensagem tem chave/valor validados (UTF-8 vai como texto; binário vai como base64).
3. O broker escolhe a partição (explícita, hash da chave ou round-robin).
4. O lote é agrupado por partição e anexado ao log de cada uma.
5. O log atribui offsets, codifica o registro com CRC32-C e grava no segmento ativo.
6. Conforme `fsync`, o segmento é sincronizado antes da resposta (`always`) ou em
   background (`interval`, padrão a cada 100 ms). No `always`, publicações
   simultâneas dividem o mesmo fsync (*group commit*) e as partições de um lote
   são sincronizadas em paralelo.
7. A resposta devolve `partition` e `offset` de cada mensagem.

### Caminho de consumo

1. O consumidor chama `POST /v1/topics/{topic}/consume` (ou abre `/v1/ws`).
2. O broker registra/atualiza o membro no grupo e calcula quais partições são dele.
3. Mensagens não entregues são lidas a partir do cursor de entrega da partição.
4. Cada mensagem fica **in-flight** até `ack`, `nack`, `extend` ou o visibility timeout.
5. `ack` avança o offset comprometido; `nack` devolve para reentrega (com atraso
   opcional) ou manda para a DLQ; `extend` renova o prazo sem confirmar.
6. Sem `ack` dentro do timeout, a mensagem volta a ser entregue, o contador de
   tentativas aumenta e a espera entre tentativas cresce (2x, até 5 min). Ao
   atingir `max_attempts`, vai para `<topico>.dlq`.

O consumo é **at-least-once**. Um consumidor pode receber a mesma mensagem mais
de uma vez se cair antes do `ack`; por isso o consumidor precisa ser idempotente.

### Layout no disco

```
data/
├── topics/
│   └── pedidos/
│       ├── topic.json              # metadados (partições, retenção, segmento)
│       └── partitions/
│           ├── 0/
│           │   ├── 00000000000000000000.log
│           │   └── 00000000000000000000.index
│           └── 1/...
├── groups/
│   └── billing/
│       └── pedidos/
│           └── offsets.jsonl       # offsets comprometidos por partição
├── api-keys.json                   # chaves dinâmicas (hash, nunca o token)
└── audit.log                       # diário administrativo append-only
```

Cada registro tem um cabeçalho fixo de 32 bytes: offset (8), timestamp em
milissegundos (8), tamanho da chave (4), tamanho do valor (4), tamanho dos
headers (4) e CRC32-C (4). O índice esparso aponta para o início de cada bloco de
4 KiB, permitindo localizar um offset sem varrer o segmento inteiro.

### Recuperação e retenção

- Na abertura, cada segmento é validado a partir da última posição indexada.
- Uma cauda parcial (escrita interrompida por queda) é truncada e o índice é
  ajustado, em vez de o broker se recusar a subir.
- Retenção por tempo remove segmentos inteiros cujo último registro é mais antigo
  que a janela configurada.
- Retenção por tamanho remove os segmentos mais antigos até caber no limite.
- O segmento ativo nunca é removido por retenção.

O janitor roda a cada segundo e aplica a retenção. O log de offset comprometido
(`offsets.jsonl`) é compactado periodicamente.

---

## Entregas, falhas e DLQ

| Situação | O que acontece |
|---|---|
| `ack` | Offset comprometido avança; a mensagem não é mais entregue àquele grupo. |
| `extend` | Renova o visibility timeout sem confirmar (equivalente ao *in-progress*). |
| `nack` com `requeue=true` | Volta para entrega imediata, se ainda houver tentativas. |
| `nack` com `delay_ms` | Volta depois do atraso pedido (até 1 h), se ainda houver tentativas. |
| `nack` sem `requeue` | Vai para a DLQ (ou é descartada, se a DLQ não existir). |
| Visibility timeout | Reentrega automática com tentativa incrementada e backoff (2x, 4x, até 5 min). |
| `max_attempts` atingido | Vai para `<topico>.dlq`. |

Com `TINYTUNNEL_MAX_ACK_PENDING` maior que zero, cada consumidor para de receber
ao atingir o limite de mensagens em voo e volta assim que confirma alguma. O
valor padrão `0` mantém o comportamento sem limite.

O tópico de dead letter é criado automaticamente com **uma partição** e a mesma
retenção do tópico original. Ele é terminal: não gera `<topico>.dlq.dlq`.

Toda mensagem enviada para a DLQ carrega headers de diagnóstico:

| Header | Conteúdo |
|---|---|
| `x-original-topic` | Tópico de origem. |
| `x-original-partition` | Partição de origem. |
| `x-original-offset` | Offset original. |
| `x-attempts` | Número de tentativas. |
| `x-error` | Motivo (`nack`, `max_attempts`, etc.). |
| `x-failed-at` | Timestamp do envio para a DLQ. |

### Definições de lag

Há duas leituras diferentes, de propósito:

- **`total_lag` do grupo**: `next_offset - committed_offset`, a definição
  clássica de quanto ainda não foi confirmado.
- **`lag` da resposta de consume**: quantas mensagens ainda **não foram
  entregues** (`pendingLocked`), útil para o consumidor decidir se continua
  puxando.

---

## Console

O console é servido em `/` e não tem build separado. Ele usa polling curto
(3–5 s) sobre a mesma API pública; não há SSE nem WebSocket no painel. O token
fica em `localStorage` na chave `tt.token`.

Telas:

- **Visão geral**: tópicos, partições, grupos, mensagens, bytes, métricas do broker
  (incluindo duplicatas suprimidas) e a faixa de atividade (taxas, p95 e disco
  livre) dos últimos 15 minutos.
- **Tópicos**: criação, detalhe por partição, publicação com `msg_id` opcional,
  leitura por offset, purge, alteração de retenção e exclusão.
- **Grupos**: membros, atribuição, inflight, lag, reset de offset por
  `earliest`/`latest`/número/timestamp e exclusão.
- **Chaves**: chaves de ambiente e dinâmicas, criação (token exibido uma única vez)
  e revogação.
- **Auditoria**: últimas ações administrativas.

O console nunca inventa dados: quando não há amostra ou histórico, mostra estado
vazio em vez de número fictício.

---

## API

A referência completa, com corpos, respostas e exemplos, está em
[`docs/API.md`](docs/API.md). Resumo:

| Método | Rota | Papel |
|---|---|---|
| `GET` | `/healthz` | público |
| `GET` | `/metrics` | read |
| `GET` | `/v1/server` | read |
| `GET` | `/v1/stats` | read |
| `GET` | `/v1/telemetry` | read |
| `GET` | `/v1/topics` | read |
| `POST` | `/v1/topics` | write |
| `GET` | `/v1/topics/{topic}` | read |
| `PATCH` | `/v1/topics/{topic}` | admin |
| `DELETE` | `/v1/topics/{topic}` | admin |
| `POST` | `/v1/topics/{topic}/purge` | admin |
| `GET` | `/v1/topics/{topic}/messages` | read |
| `POST` | `/v1/topics/{topic}/messages` | write |
| `POST` | `/v1/topics/{topic}/consume` | read |
| `GET` | `/v1/groups` | read |
| `GET` | `/v1/topics/{topic}/groups` | read |
| `GET` | `/v1/topics/{topic}/groups/{group}` | read |
| `DELETE` | `/v1/topics/{topic}/groups/{group}` | admin |
| `POST` | `/v1/topics/{topic}/groups/{group}/ack` | read |
| `POST` | `/v1/topics/{topic}/groups/{group}/nack` | read |
| `POST` | `/v1/topics/{topic}/groups/{group}/extend` | read |
| `POST` | `/v1/topics/{topic}/groups/{group}/reset` | admin |
| `GET` | `/v1/keys` | admin |
| `POST` | `/v1/keys` | admin |
| `DELETE` | `/v1/keys/{id}` | admin |
| `GET` | `/v1/audit` | admin |
| `GET` | `/v1/ws` | read (token via query) |

Erros usam sempre o mesmo envelope:

```json
{
  "error": {
    "code": "not_found",
    "message": "topic \"pedidos\" not found"
  }
}
```

### Exemplo com `curl`

```bash
# criar tópico
curl -sS -X POST http://127.0.0.1:8080/v1/topics \
  -H 'Authorization: Bearer admin-local' \
  -H 'Content-Type: application/json' \
  -d '{"name":"pedidos","partitions":4}'

# publicar (msg_id torna o reenvio idempotente dentro da janela)
curl -sS -X POST http://127.0.0.1:8080/v1/topics/pedidos/messages \
  -H 'Authorization: Bearer admin-local' \
  -H 'Content-Type: application/json' \
  -d '{"messages":[{"msg_id":"pedido-42-criado","key":"pedido-42","value":"{\"id\":42}"}]}'

# consumir com grupo
curl -sS -X POST http://127.0.0.1:8080/v1/topics/pedidos/consume \
  -H 'Authorization: Bearer admin-local' \
  -H 'Content-Type: application/json' \
  -d '{"group":"billing","consumer":"api-1","max_messages":10,"max_wait_ms":5000}'

# confirmar
curl -sS -X POST http://127.0.0.1:8080/v1/topics/pedidos/groups/billing/ack \
  -H 'Authorization: Bearer admin-local' \
  -H 'Content-Type: application/json' \
  -d '{"partition":0,"offsets":[0,1,2]}'
```

Chaves e valores podem ser texto UTF-8 (`key`, `value`) ou binário
(`key_base64`, `value_base64`). Na resposta, o broker devolve o campo adequado;
quando o conteúdo não é UTF-8 válido, ele aparece em base64.

---

## CLI

O binário `tinytunnel` é broker e cliente ao mesmo tempo.

```text
tinytunnel serve [flags]              inicia o broker e o console
tinytunnel health                     verifica um broker em execução
tinytunnel topics ls|info|create|rm|purge
tinytunnel produce <topic> [valor]    publica uma mensagem
tinytunnel consume <topic> --group g  consome com um grupo
tinytunnel bench <topic>              mede vazão e latência de publicação
tinytunnel groups ls|info|reset|rm
tinytunnel keys ls|create|rm
tinytunnel version
```

Comandos remotos leem `TINYTUNNEL_URL` (padrão `http://127.0.0.1:8080`) e
`TINYTUNNEL_TOKEN`. Use `--json` para saída legível por máquina, `--server` e
`--token` para sobrescrever, e `-h` em qualquer subcomando para ver as flags.

Produção:

```bash
tinytunnel produce pedidos '{"id":42}' --key pedido-42
cat payload.bin | tinytunnel produce pedidos --value-base64 --file -
tinytunnel produce pedidos --file ./payload.json -H source=erp
tinytunnel consume pedidos --group billing --format raw
tinytunnel consume pedidos --group billing --ws --max 100 --wait 30s
tinytunnel bench pedidos -n 2000 -c 16 -size 512
tinytunnel bench pedidos -n 200000 -c 16 -batch 100
```

---

## SDK Go

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/pkg/client"
)

func main() {
	c, err := client.New(client.Options{
		Address: "http://127.0.0.1:8080",
		Token:   "admin-local",
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx := context.Background()

	if _, err := c.Publish(ctx, "pedidos", client.PublishMessage{
		Key:   []byte("pedido-42"),
		Value: []byte(`{"id":42}`),
	}); err != nil {
		log.Fatal(err)
	}

	res, err := c.Consume(ctx, client.ConsumeRequest{
		Topic:       "pedidos",
		Group:       "billing",
		Consumer:    "worker-1",
		MaxMessages: 10,
		MaxWait:     5 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}

	for _, m := range res.Messages {
		log.Printf("partition=%d offset=%d value=%s", m.Partition, m.Offset, m.Value)
		if _, err := c.Ack(ctx, "pedidos", "billing", m.Partition, m.Offset); err != nil {
			log.Fatal(err)
		}
	}
}
```

Para consumo contínuo, use o protocolo WebSocket com `client.Subscribe`, que
devolve uma `*client.Subscription` com `Next`, `Ack`, `Nack`, `NackWithDelay`,
`Extend` e `Close`. A assinatura reconecta sozinha por padrão: backoff
exponencial de 500 ms a 10 s, re-subscribe com o offset que o grupo já commitou e
evento `draining` quando o servidor vai desligar. Para controlar o comportamento,
use `SubscribeWithOptions` com `client.DefaultSubscriptionOptions()`:

```go
sub, err := c.SubscribeWithOptions(ctx, client.ConsumeRequest{
	Topic: "pedidos", Group: "billing", Consumer: "worker-1",
}, client.SubscriptionOptions{
	Reconnect:            true,
	ReconnectDelay:       500 * time.Millisecond,
	MaxReconnectDelay:    10 * time.Second,
	MaxReconnectAttempts: 0, // ilimitado
	OnEvent: func(ev client.SubscriptionEvent) {
		log.Printf("subscription %s attempt=%d delay=%s err=%v", ev.Type, ev.Attempt, ev.Delay, ev.Error)
	},
})
```

`Next` devolve `client.ErrSubscriptionClosed` quando a assinatura foi fechada ou
o orçamento de reconexão acabou. `sub.Draining()` informa se o servidor pediu
drenagem; `sub.Close()` encerra sem tentar reconectar.

---

## SDK Node.js

O SDK em [`sdk/nodejs`](sdk/nodejs) é TypeScript, ESM e não tem dependências de
runtime: usa o `fetch` e o `WebSocket` globais do Node 22. A API espelha o SDK Go;
a diferença é que a assinatura WebSocket reconecta sozinha, com backoff. Ainda não
há publicação no npm: instale pelo caminho local (`npm install ./sdk/nodejs`).

```ts
import { Client } from "@olhy-services/tinytunnel";

const client = new Client({ address: "http://127.0.0.1:8080" });

await client.publish("pedidos", { key: "pedido-42", value: '{"id":42}' });

const subscription = await client.subscribe({
  topic: "pedidos",
  group: "billing",
  consumer: "worker-1",
});

for await (const message of subscription.messages()) {
  await handle(message);
  subscription.ack(message); // ack/nack/extend agrupam por partição
}
```

A reconexão retoma do offset commitado no servidor; mensagens em voo são
reentregues após o visibility timeout. `onEvent` recebe `connected`,
`subscribed`, `disconnected`, `reconnecting`, `error` e `closed`. Detalhes,
tabela de métodos e códigos de erro estão no [README do SDK](sdk/nodejs/README.md).

---

## Configuração

Tudo tem default seguro; o broker sobe sem nenhuma variável. Flags de `serve`
sobrescrevem o ambiente correspondente.

| Variável | Default | Descrição |
|---|---|---|
| `TINYTUNNEL_ADDR` | `:8080` | Endereço de escuta. |
| `TINYTUNNEL_DATA_DIR` | `./data` | Diretório de dados. |
| `TINYTUNNEL_API_KEYS` | vazio | Lista `token:role` separada por vírgula. Vazio desliga a autenticação. |
| `TINYTUNNEL_LOG_LEVEL` | `info` | `debug`, `info`, `warn` ou `error`. |
| `TINYTUNNEL_LOG_FORMAT` | `json` | `json` ou `text`. |
| `TINYTUNNEL_DEFAULT_PARTITIONS` | `4` | Partições para tópicos novos. |
| `TINYTUNNEL_DEFAULT_RETENTION_MS` | `604800000` (7 dias) | Retenção padrão por tempo. |
| `TINYTUNNEL_DEFAULT_RETENTION_BYTES` | `0` | Retenção padrão por tamanho; `0` = sem limite. |
| `TINYTUNNEL_SEGMENT_BYTES` | `134217728` (128 MiB) | Tamanho do segmento. |
| `TINYTUNNEL_MAX_MESSAGE_BYTES` | `8388608` (8 MiB) | Tamanho máximo de uma mensagem. |
| `TINYTUNNEL_MAX_BODY_BYTES` | `33554432` (32 MiB) | Tamanho máximo do corpo HTTP. |
| `TINYTUNNEL_MAX_BATCH` | `1000` | Mensagens por publish. |
| `TINYTUNNEL_MAX_ACK_PENDING` | `0` | Mensagens em voo por consumidor; `0` = sem limite. |
| `TINYTUNNEL_VISIBILITY_TIMEOUT_MS` | `30000` | Timeout de reentrega. |
| `TINYTUNNEL_MAX_ATTEMPTS` | `5` | Tentativas antes da DLQ. |
| `TINYTUNNEL_SESSION_TIMEOUT_MS` | `30000` | Expiração de membro inativo do grupo. |
| `TINYTUNNEL_DEDUPE_WINDOW_MS` | `120000` (2 min) | Janela de deduplicação por `msg_id`; `0` desliga. |
| `TINYTUNNEL_DRAIN_TIMEOUT_MS` | `5000` | Espera por ack das mensagens em voo no shutdown. |
| `TINYTUNNEL_FSYNC` | `interval` | `always`, `interval` ou `never`. |
| `TINYTUNNEL_SYNC_INTERVAL_MS` | `100` | Intervalo do fsync quando `interval`. |
| `TINYTUNNEL_AUTO_CREATE_TOPICS` | `true` | Cria tópico no primeiro publish. |
| `TINYTUNNEL_CORS_ORIGINS` | vazio | Origens permitidas para clientes de navegador. |
| `TINYTUNNEL_READ_TIMEOUT_MS` | `15000` | Timeout de leitura HTTP. |
| `TINYTUNNEL_WRITE_TIMEOUT_MS` | `30000` | Timeout de escrita HTTP. |
| `TINYTUNNEL_IDLE_TIMEOUT_MS` | `60000` | Timeout de conexão ociosa. |
| `TINYTUNNEL_SHUTDOWN_TIMEOUT_MS` | `10000` | Tempo de shutdown gracioso. |
| `TINYTUNNEL_TLS_CERT` / `TINYTUNNEL_TLS_KEY` | vazio | TLS nativo; precisam ser informados juntos. |
| `TINYTUNNEL_TRUSTED_PROXY` | `false` | Confia em `X-Forwarded-For` de um proxy seu. |
| `TINYTUNNEL_VERSION` | `dev` | Versão exibida em `/healthz` e no console. |

Tamanhos aceitam sufixos binários (`64MiB`) e decimais (`512MB`). O `serve` aceita
flags equivalentes para os campos mais usados: `--addr`, `--data-dir`,
`--api-key`, `--fsync`, `--default-partitions`, `--default-retention`,
`--visibility-timeout`, `--max-attempts`, `--dedupe-window`, `--drain-timeout`,
`--tls-cert`, `--tls-key`, `--trusted-proxy`, entre outras.

---

## Segurança

- **Autenticação**: `Authorization: Bearer <token>` ou `X-API-Key: <token>`.
  Roles: `read` (1) < `write` (2) < `admin` (3).
- **Sem chaves configuradas**, o broker roda aberto e concede `admin` a
  `anonymous`. Isso é intencional para avaliação local, mas aparece como warning
  no log. Em qualquer ambiente exposto, configure `TINYTUNNEL_API_KEYS`.
- **Chaves dinâmicas** são geradas com 32 bytes aleatórios, prefixadas por `tt_`,
  persistidas apenas como SHA-256 em `api-keys.json` (modo `0600`) e exibidas uma
  única vez na criação.
- **Comparação em tempo constante** para tokens e hashes.
- **Rate limit** de tentativas de autenticação falhas por IP (20 por minuto).
- **CORS** restrito: mesma origem sempre; origens cruzadas apenas as listadas em
  `TINYTUNNEL_CORS_ORIGINS`.
- **WebSocket** aceita token por query string (`/v1/ws?token=...`) porque
  navegadores não conseguem definir `Authorization` no handshake. Os logs de
  acesso omitem a query string de propósito.
- **Headers de segurança** aplicados em todas as respostas.
- **Auditoria**: criação/exclusão de tópico, chave, grupo, reset, purge e
  alterações de retenção ficam em `audit.log`.

Para reportar vulnerabilidades, siga [`SECURITY.md`](SECURITY.md).

---

## Observabilidade

`GET /metrics` (role `read`) expõe:

- `tinytunnel_published_total`, `tinytunnel_published_bytes_total`
- `tinytunnel_consumed_total`, `tinytunnel_acked_total`
- `tinytunnel_redelivered_total`, `tinytunnel_deduped_total`,
  `tinytunnel_dlq_total`, `tinytunnel_dropped_total`
- `tinytunnel_publish_errors_total`, `tinytunnel_consume_errors_total`
- `tinytunnel_http_requests_total`
- `tinytunnel_http_request_duration_seconds` (histograma com buckets fixos)
- `tinytunnel_ws_connections`, `tinytunnel_ws_connections_total`,
  `tinytunnel_ws_slow_consumers_total`
- gauges `tinytunnel_topics`, `tinytunnel_partitions`, `tinytunnel_groups`,
  `tinytunnel_stored_messages`, `tinytunnel_stored_bytes`

`GET /healthz` é público e devolve status, prontidão, versão e uptime. Durante o
shutdown o processo entra em drenagem antes de fechar o listener e o endpoint
responde `503` com `status: "draining"`, para um load balancer parar de mandar
tráfego novo. Se um fsync falhar, a partição passa a recusar escritas até o
processo reiniciar (as publicações recebem `503 storage_failed`) e o endpoint
responde `503` com `status: "storage_failed"`: depois de um fsync com erro, o
kernel pode ter descartado dados, e aceitar novas escritas esconderia a perda.
Os logs são estruturados (`slog`), em JSON por padrão, com nível
configurável.

`GET /v1/telemetry` (role `read`) devolve a janela curta do console: até 180
amostras de 5 s com taxas de publicação, consumo, bytes e HTTP, quantis de
latência (p50/p95/p99) e espaço livre no volume de dados. A amostra é registrada
na própria leitura, então broker ocioso não paga por telemetria; com menos de
duas amostras o console mostra o estado de coleta em vez de zero. A decisão está
em [`docs/adr/0007`](docs/adr/0007-telemetria-amostrada-na-leitura.md).

---

## Operação

### Backup

Com o broker parado, copie o diretório de dados:

```bash
tar -C /var/lib -czf tinytunnel-$(date +%F).tar.gz tinytunnel
```

Com o broker rodando, o jeito consistente é parar, copiar e subir de novo. O log
append-only tolera cópia com o processo ativo na maioria dos casos, mas a única
garantia forte é parar o processo ou usar snapshot de filesystem (LVM, ZFS,
EBS). Não copie apenas os `.log` e esqueça os `.index` e `offsets.jsonl`.

### Restore

Pare o broker, substitua o diretório de dados, suba. Na abertura, cada segmento
é recuperado e validado; caudas parciais são truncadas.

### Disco

A retenção por tempo e por tamanho é aplicada por tópico. Para evitar surpresa:

- monitore `tinytunnel_stored_bytes` e o espaço livre do volume;
- configure `retention_bytes` em tópicos de alto volume;
- use `retention_ms` menor em tópicos de debug;
- a DLQ conta no espaço e **não é apagada automaticamente**.

### Upgrade

1. Pare o broker com `SIGTERM` (shutdown gracioso).
2. Substitua o binário.
3. Suba apontando para o mesmo `--data-dir`.

Não há migração de formato entre versões enquanto o projeto estiver em `0.x`.
Leia as release notes antes de atualizar.

### Escala

O Tiny Tunnel é **single-node**. Para aumentar throughput:

- aumente o número de partições (tópicos novos; partições existentes não mudam);
- rode mais consumidores no mesmo grupo (a atribuição divide as partições);
- separe tópicos diferentes em brokers diferentes;
- publique em lote: 100 mensagens por requisição rendem ~10 vezes mais que uma a
  uma (ver [docs/BENCHMARK.md](docs/BENCHMARK.md));
- use `fsync=interval` em vez de `always` quando a durabilidade imediata não for crítica.

Para replicação, sharding entre nós ou failover automático, este não é o produto.

O `--data-dir` fica travado (`flock` no arquivo `LOCK`) enquanto o processo
roda: um segundo processo no mesmo diretório se recusa a subir e informa o PID de
quem segura a trava. Um `kill -9` não deixa trava órfã. Em volumes de rede sem
suporte a `flock` (alguns NFS) a trava não protege.

---

## Limitações e roadmap

Limitações atuais, assumidas de propósito:

- **Single-node**, sem replicação, quorum ou failover.
- **Sem transações** e sem exactly-once: a entrega é at-least-once e o consumidor
  deve ser idempotente. O publish aceita `msg_id` opcional com deduplicação em
  memória por janela curta; não é exactly-once e a janela reinicia no restart.
- **Sem compactação de log** por chave (retenção apenas por tempo/tamanho).
- **Sem quotas** por cliente ou tópico.
- **Sem autenticação mútua TLS** nem integração com OIDC.
- **Sem schema registry** (a mensagem é bytes com headers).
- **Histórico curto no console**: a telemetria cobre até 15 minutos, amostrados
  enquanto alguém lê; histórico de longo prazo é papel do Prometheus.

O foco do projeto é ser **o melhor broker de um nó para times e produtos pequenos
e médios**, com prioridade para estabilidade, velocidade, resiliência e
confiabilidade ([ADR 0014](docs/adr/0014-foco-em-times-pequenos-e-medios.md)).
Os avanços, em ordem e com estado, estão em [`docs/ROADMAP.md`](docs/ROADMAP.md)
(nada ali é promessa de data). O principal é disponibilidade **sem** cluster
([ADR 0013](docs/adr/0013-disponibilidade-sem-cluster.md)):

0. trava exclusiva do diretório de dados — **feito**;
1. ativo/passivo com volume compartilhado;
2. backup contínuo dos segmentos fechados para storage S3-compatível;
3. réplica assíncrona só de leitura, com promoção manual.

Depois vêm quotas e permissão por tópico, compressão, lote automático no SDK e
deduplicação persistente. Cluster com consenso, protocolo binário, transações e
o resto do que separa um nó de um Kafka de milhares de nós ficam registrados como
futuro distante no mesmo arquivo
([ADR 0005](docs/adr/0005-single-node-primeiro.md)).

O estudo comparativo com o NATS, com o que foi adotado e o que ficou de fora,
está em [`docs/REFERENCES.md`](docs/REFERENCES.md); as decisões que mudaram
contrato estão em [`docs/adr/`](docs/adr/).

---

## Desenvolvimento

```bash
make build        # binário em bin/tinytunnel
make run          # build + serve
make test         # go test ./...
make test-race    # go test -race ./...
make vet          # go vet ./...
make fmt          # gofmt -w
make lint         # gofmt check + go vet
make cover        # relatório de cobertura
make docker-build # imagem local
make clean
```

Sem Docker, os mesmos comandos funcionam direto:

```bash
go build -o bin/tinytunnel ./cmd/tinytunnel
go test ./...
go vet ./...
```

A suíte de testes cobre:

- publish → consume → ack, long polling e expiração de visibility;
- nack e envio para DLQ;
- papéis de autenticação e chaves dinâmicas;
- purge e continuidade de offsets;
- protocolo WebSocket de consumo;
- telemetria (amostragem, taxas, ring buffer e quantis da latência);
- validação de entrada, health, server info, métricas e 404 JSON;
- recuperação do logstore e semântica de grupos.

### Estrutura de contribuição

Leia [`CONTRIBUTING.md`](CONTRIBUTING.md). Decisões de arquitetura que mudam o
contrato do produto devem virar um ADR em `docs/adr/` antes do código.

---

## Licença

MIT — ver [`LICENSE`](LICENSE).
