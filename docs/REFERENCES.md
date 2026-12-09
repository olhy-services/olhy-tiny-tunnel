# Referências de estudo — NATS

Estudo comparativo, não um plano de cópia. O Olhy Tiny Tunnel é um broker
nativo com tópicos/partições e grupos com offsets persistidos; o objetivo aqui é
comparar decisões nos pontos em que já existe código e registrar o que muda (ou
não muda) no nosso.

Fontes lidas (documentação oficial, versão 2.15):

- [Pull consumers in depth](https://docs.nats.io/learn/jetstream/pull-consumers)
- [Delivery and acknowledgment](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment)
- [Ack responses and redelivery](https://docs.nats.io/learn/jetstream/acknowledgment)
- [Scaling a consumer](https://docs.nats.io/learn/jetstream/worker-pool)
- [Resilient clients](https://docs.nats.io/learn/resilient-clients) e
  subpáginas (conexão, reconexão, eventos, drain, slow consumers)
- [Monitoring endpoints](https://docs.nats.io/learn/monitoring/monitoring-endpoints)
- [JetStream health](https://docs.nats.io/learn/monitoring/jetstream-health)
- [Configuration management](https://docs.nats.io/running-a-nats-service/configuration)
  (dry-run, reload, lame duck)

## Comparação por área

### 1. Modelo de consumidor

| NATS (JetStream) | Nós | Leitura |
|---|---|---|
| Consumidor é uma entidade nomeada e persistida no servidor, com estado próprio (ack floor, pendências, redelivery, filtros). | Grupo + `consumer_id` efêmero; o estado persistido é só o offset commitado por partição. | O modelo deles permite configurar política de entrega por consumidor. O nosso prende tudo na configuração global do broker. Copiar a entidade inteira agora seria um segundo modelo de estado para manter; não vale. |
| `DeliverPolicy`: `all`, `last`, `new`, `by_start_sequence`, `by_start_time`, `last_per_subject`. | `reset` aceita `earliest`, `latest`, um offset numérico ou `timestamp`. | **Adotado**: `reset` por horário grava no grupo o primeiro offset publicado a partir do instante, em uma partição ou em todas. Sem `by_start_sequence` explícito — um offset numérico já cobre isso. Ver ADR 0011. |
| Filtros por subject; um stream serve vários consumidores com recortes diferentes. | Um grupo pertence a um tópico; sem filtro por header. | Fora de escopo: filtro por header em consumer group é feature nova, não correção. |
| `MaxAckPending` limita mensagens em voo por consumidor. | Sem limite: um consumidor pode pedir 1000 e segurar 1000. | **Adotado como configuração opcional** (`TINYTUNNEL_MAX_ACK_PENDING`, 0 = ilimitado). Ver ADR 0008. |
| Poll vazio é normal: `408` (expirou) ou `404` (sem mensagem) não são erro. | `consume` com `max_wait_ms` devolve `messages: []` e `lag`. | Já estamos corretos: lista vazia não é erro. Documentado no `docs/API.md`. |

### 2. Ack, nack e reentrega

| NATS | Nós | Leitura |
|---|---|---|
| `Ack` explícito, `AckSync` (espera confirmação do servidor), `AckAll` (confirma tudo até a sequência), `AckNone`. | Ack explícito por offset; commit avança só no prefixo contíguo. Não há `AckSync` separado (a resposta HTTP já é o round trip) nem `AckNone`. | O commit contíguo dá a mesma garantia prática de `AckAll` sem API extra. `AckNone` não combina com at-least-once; fica de fora. |
| `InProgress` renova o `AckWait` sem confirmar. | **Implementado nesta rodada**: `POST .../extend` e comando `extend` no WebSocket. | Fecha a lacuna mais citada por quem processa mensagem lenta. |
| `Nak` reentrega; `NakWithDelay` reentrega depois de um atraso; `Term` encerra a reentrega. | `nack` com `requeue`; sem atraso; `requeue=false` ou orçamento esgotado vai para `<topic>.dlq`. | **Implementado**: `delay_ms` no nack e backoff exponencial na reentrega por visibility timeout. `Term` ≈ `requeue=false` (vai para DLQ em vez de sumir). Ver ADR 0008. |
| `MaxDeliver` por consumidor; `BackOff` com lista de intervalos por tentativa. | `TINYTUNNEL_MAX_ATTEMPTS` global; visibility timeout fixo. | Backoff agora é exponencial sobre o visibility timeout, limitado a 5 min. Lista customizada por consumidor não vale o estado extra. |
| Deduplicação por `Nats-Msg-Id` com janela de duplicados (2 min por padrão). | **Implementado nesta rodada**: `msg_id` opcional no publish, header reservado `x-msg-id`, janela em memória configurável (`TINYTUNNEL_DEDUPE_WINDOW_MS`, padrão 2 min), publish repetido devolve o offset original com `deduped: true`. | **Adotado com escopo menor**: a janela é por processo e reinicia no restart, então não é exactly-once. O consumidor continua responsável por idempotência de negócio. Ver ADR 0010. |
| Ordered consumer: efêmero, sem ack, reinicia na primeira lacuna. | Ordem garantida dentro da partição; commit contíguo detecta lacuna e não avança. | Nossa ordem é mais simples e suficiente. Não copiar o conceito de ordered consumer. |

### 3. Saúde, ciclo de vida e configuração

| NATS | Nós | Leitura |
|---|---|---|
| `/healthz` responde `200` saudável e `503` doente; é o mesmo endpoint que o Kubernetes usa. | `/healthz` responde `200` com `status: "ok"` e `503` com `status: "draining"` no shutdown. | **Equivalente** ao que o Kubernetes espera; readiness deixa de mentir. |
| Lame duck mode drena conexões antes de encerrar. | **Implementado nesta rodada**: no shutdown o servidor rejeita novas conexões `/v1/ws`, emite `draining` nas sessões ativas, para de buscar lotes, aceita ack/nack/extend do que já foi entregue e fecha após o ack pendente zerar ou `TINYTUNNEL_DRAIN_TIMEOUT_MS` (5 s). | Fecha a lacuna de cortar o WebSocket no meio de um lote. O processo espera `WaitDrained` antes de sair. Ver ADR 0012. |
| Config aceita dry-run (`-t`) e reload por `SIGHUP`, com lista explícita do que é recarregável. | Configuração só por flags/env, lida no boot; mudança exige reiniciar. | **Decisão mantida**: reload ao vivo exige reconciliação de partições, retenção e tempo de vida — muito risco para pouco ganho agora. Registrado como não-objetivo. |
| Porta de monitoração separada (`-m 8222`), sem autenticação por padrão. | Mesma porta, tudo passa por auth; `/healthz` é público e o resto exige papel `read`. | **Não copiar o padrão inseguro.** Nossa escolha é deliberada; documentada no README. Quem quiser porta separada põe um proxy na frente. |

### 4. Observabilidade

| NATS | Nós | Leitura |
|---|---|---|
| `/varz`, `/connz`, `/routez`, `/jsz`, `/subsz`, `/accountz`, todos sob demanda. | `/v1/stats`, `/v1/telemetry`, `/metrics` e as tabelas do console. | Cobertura equivalente para single-node, com muito menos superfície. |
| `slow_consumers` conta clientes que não acompanham o fluxo. | WebSocket pode ficar lento, mas não temos contador. | **Adicionado**: `tinytunnel_ws_slow_consumers_total`, incrementado quando a escrita para o cliente estoura o deadline e a conexão é derrubada por não acompanhar. |
| `/varz` separa `connections` (vivas) de `total_connections` (acumulado). | Só tínhamos contadores de mensagens. | **Adicionado**: `tinytunnel_ws_connections` (gauge) e `tinytunnel_ws_connections_total` (contador). |
| Exportador Prometheus expõe histograma de latência. | `/metrics` só tinha contadores. | **Adicionado**: histograma `tinytunnel_http_request_duration_seconds` com buckets fixos. |
| Métricas de processo (memória, CPU, goroutines). | Nenhuma. | Fora do nosso escopo: o runtime já expõe `go_*` no exporter padrão quando necessário; não vamos reimplementar. |

### 5. Cliente e resiliência

| NATS | Nós | Leitura |
|---|---|---|
| Reconexão automática com backoff, buffer de publicação durante a queda, eventos de conexão (`disconnected`, `reconnected`, `slow_consumer`), `drain` antes de fechar. | **Implementado nesta rodada nos dois SDKs**: assinatura WebSocket reconecta com backoff (500 ms→10 s), re-subscribe no offset commitado, eventos `connected`, `subscribed`, `disconnected`, `reconnecting`, `draining`, `error` e `closed`. No SDK Go, `SubscribeWithOptions` controla tentativas e `DefaultSubscriptionOptions` liga a reconexão. | Falta só o buffer de publicação durante a queda; o resto da lacuna está fechado. Ver ADR 0012. |
| `ping_interval`/`max_pings_out` no cliente. | Servidor manda ping a cada 30 s; cliente Gorilla responde. | Equivalente para o nosso caso; sem ação. |
| CLI `nats` com `pub`, `sub`, `stream`, `consumer`, `bench`, saída tabular e `--json`. | `produce`, `consume`, `topics`, `groups`, `keys`, `health` e `bench`, todos com `--json`. | **`bench` adicionado** nesta rodada (throughput e latência de publicação); cobre o uso prático do dia a dia. |
| IDs aleatórios (NUID) gerados pela biblioteca. | `consumer_id` é escolhido e validado; offset é o ID implícito da mensagem. | Não há problema a resolver. |

### 6. Retenção e armazenamento

| NATS | Nós | Leitura |
|---|---|---|
| Limites por mensagens, bytes, idade e por subject; `Discard` old/new. | Retenção por tempo e bytes, descarte do mais antigo, segmentos com CRC e índice esparso. | Nosso modelo é mais simples e previsível para o caso de uso. `Discard new` (rejeitar publicação quando cheio) não existe: publicar sempre aceita e a retenção corta o antigo. Documentado como comportamento, não como bug. |
| Armazenamento em memória ou arquivo, por stream. | Sempre arquivo. | Fora de escopo. |
| Consumer state em arquivo próprio. | Offsets em `offsets.jsonl` por grupo/tópico. | Equivalente em intenção. |

## Um modelo só: tópico, partição e grupo

A pergunta "vale ter streams + subjects ou filas + exchanges?" está respondida na
[ADR 0009](adr/0009-um-modelo-topico-particao-grupo.md): **não**. Um broker com
dois modelos de roteamento dobra a superfície (comandos, console, SDK, semântica
de entrega) sem um caso de uso concreto que o modelo atual não cubra.

O que os outros modelos chamam de fila ou de fan-out já existe aqui:

| Necessidade | Tiny Tunnel | NATS JetStream | RabbitMQ |
|---|---|---|---|
| Fan-out para vários serviços | um consumer group por serviço | várias subscriptions duráveis no mesmo stream | várias filas ligadas na exchange |
| Dividir trabalho entre réplicas | vários consumers no mesmo grupo | queue group / `MaxAckPending` | vários consumidores na mesma fila |
| Reprocessar | `reset` do grupo | replay por offset/time | reenfileirar / nova fila |
| Roteamento | o produtor escolhe o tópico | subject hierárquico com wildcards | routing key + binding |
| Topologia declarada | só tópicos e grupos | streams, subjects, bindings | exchanges, queues, bindings |

O roteamento fica com o produtor (qual tópico) e o fan-out com o consumidor
(qual grupo). O broker não guarda um grafo de topologia para versionar e
inspecionar. Se aparecer um caso que realmente não caiba — por exemplo,
transformação declarativa encadeada —, ele volta como ADR com o caso escrito.

## O que não vamos copiar (e por quê)

- **Protocolo de fio NATS**: nosso contrato é HTTP/JSON + WebSocket.
- **Subjects com wildcard e roteamento por interesse**: usamos tópicos com
  partições e offsets persistidos. A decisão está na [ADR 0009](adr/0009-um-modelo-topico-particao-grupo.md).
- **Cluster/RAFT**: single-node primeiro; cluster exige ADR novo.
- **Entidade consumidor persistida no servidor**: duplicaria o estado de offset
  que já temos; `MaxAckPending` global cobre o caso prático.
- **Reload de configuração ao vivo**: risco de reconciliação sem ganho imediato.
- **Porta de monitoração sem autenticação**: decisão de segurança contrária.

## O que foi feito nesta rodada

| Mudança | Onde |
|---|---|
| Dedupe por `msg_id` com janela configurável e métrica `deduped_total` | `internal/broker/dedupe.go`, `internal/broker/broker.go`, `internal/api/messages.go` |
| `reset` de grupo por timestamp | `internal/logstore/log.go`, `internal/broker/group.go`, `internal/api/handlers_groups.go`, `cmd/tinytunnel/groups.go` |
| Drain de WebSocket no shutdown com evento `draining` | `internal/api/server.go`, `internal/api/ws.go`, `cmd/tinytunnel/serve.go` |
| Reconexão automática no SDK Go com eventos e retomada | `pkg/client/ws.go`, `cmd/tinytunnel/consume.go` |
| `extend` (in-progress) por HTTP, WebSocket e SDK | `internal/broker/group.go`, `internal/api/handlers_groups.go`, `pkg/client/client.go` |
| Nack com `delay_ms` e backoff exponencial | `internal/broker/group.go`, `internal/api/handlers_groups.go` |
| Limite opcional de mensagens em voo por consumidor | `internal/config`, `internal/broker/group.go` |
| `/healthz` `503` durante o shutdown | `internal/api/server.go`, `cmd/tinytunnel/serve.go` |
| Histograma HTTP e gauges de WebSocket no `/metrics` | `internal/broker/metrics.go`, `internal/api/middleware.go`, `internal/api/ws.go` |
| `tinytunnel bench` | `cmd/tinytunnel/bench.go` |
| SDK Node.js (HTTP + WebSocket, reconexão automática) | `sdk/nodejs` |
| Modelo único de roteamento registrado | [ADR 0009](adr/0009-um-modelo-topico-particao-grupo.md) |

Decisões que mudaram contrato estão em
[ADR 0008](adr/0008-controles-de-entrega-do-consumidor.md),
[ADR 0009](adr/0009-um-modelo-topico-particao-grupo.md),
[ADR 0010](adr/0010-dedupe-por-msg-id-em-memoria.md),
[ADR 0011](adr/0011-reset-por-timestamp.md) e
[ADR 0012](adr/0012-drain-de-websocket-e-reconexao.md).

## Backlog derivado (não implementado)

1. Filtro por header em consumer group (feature, não correção).
2. Buffer de publicação no cliente durante a queda de conexão.
3. Mais testes de caos em recuperação de segmento.
