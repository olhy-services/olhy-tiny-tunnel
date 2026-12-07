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
| `DeliverPolicy`: `all`, `last`, `new`, `by_start_sequence`, `by_start_time`, `last_per_subject`. | `reset` aceita `earliest`, `latest` ou um offset numérico. | Lacuna real: não existe "começar de um instante". Baixo custo adicionar `reset` com timestamp, mas não é necessário para a primeira versão. |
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
| Deduplicação por `Nats-Msg-Id` com janela de duplicados (2 min por padrão). | Não existe deduplicação; a entrega é at-least-once e o consumidor deve ser idempotente. | **Lacuna consciente.** Implementar dedupe exige índice de IDs com expiração no `logstore`; fica registrado no roadmap, não entra agora. |
| Ordered consumer: efêmero, sem ack, reinicia na primeira lacuna. | Ordem garantida dentro da partição; commit contíguo detecta lacuna e não avança. | Nossa ordem é mais simples e suficiente. Não copiar o conceito de ordered consumer. |

### 3. Saúde, ciclo de vida e configuração

| NATS | Nós | Leitura |
|---|---|---|
| `/healthz` responde `200` saudável e `503` doente; é o mesmo endpoint que o Kubernetes usa. | `/healthz` sempre `200`. | **Corrigido**: durante o shutdown o endpoint responde `503` com `status: "draining"`, antes de fechar o listener. Readiness deixa de mentir. |
| Lame duck mode drena conexões antes de encerrar. | `srv.Shutdown` com timeout; WebSocket é cortado. | O `503` cobre o essencial. Drain de WebSocket (avisar o cliente e esperar o ack) fica como próximo passo; não fingimos que existe. |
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
| Reconexão automática com backoff, buffer de publicação durante a queda, eventos de conexão (`disconnected`, `reconnected`, `slow_consumer`), `drain` antes de fechar. | `pkg/client` (Go) não reconecta; o SDK Node.js reconecta com backoff e eventos de ciclo de vida. | **Entregue no SDK Node.js** (`sdk/nodejs`): a assinatura retoma do offset commitado e reentrega o que estava em voo após o visibility timeout. No SDK Go continua pendente; não há buffer de publicação durante a queda em nenhum dos dois. |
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
| `extend` (in-progress) por HTTP, WebSocket e SDK | `internal/broker/group.go`, `internal/api/handlers_groups.go`, `pkg/client/client.go` |
| Nack com `delay_ms` e backoff exponencial | `internal/broker/group.go`, `internal/api/handlers_groups.go` |
| Limite opcional de mensagens em voo por consumidor | `internal/config`, `internal/broker/group.go` |
| `/healthz` `503` durante o shutdown | `internal/api/server.go`, `cmd/tinytunnel/serve.go` |
| Histograma HTTP e gauges de WebSocket no `/metrics` | `internal/broker/metrics.go`, `internal/api/middleware.go`, `internal/api/ws.go` |
| `tinytunnel bench` | `cmd/tinytunnel/bench.go` |
| SDK Node.js (HTTP + WebSocket, reconexão automática) | `sdk/nodejs` |
| Modelo único de roteamento registrado | [ADR 0009](adr/0009-um-modelo-topico-particao-grupo.md) |

Decisões que mudaram contrato estão em
[ADR 0008](adr/0008-controles-de-entrega-do-consumidor.md) e
[ADR 0009](adr/0009-um-modelo-topico-particao-grupo.md).

## Backlog derivado (não implementado)

1. Reconexão automática no SDK Go, com retomada implícita pelo offset commitado
   (o servidor já reentrega o não confirmado; o SDK Node.js já reconecta).
2. Deduplicação opcional por `msg_id` com janela configurável.
3. `reset` por timestamp (`by_start_time`).
4. `--json` nos comandos do CLI.
5. Drain de WebSocket no shutdown: evento `draining`, espera curta pelo ack.
6. Filtro por header em consumer group (feature, não correção).
