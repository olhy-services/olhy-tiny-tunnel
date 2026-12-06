# 0008 — Controles de entrega do consumidor

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

O estudo do NATS (`docs/REFERENCES.md`) mostrou três lacunas no nosso consumo
que aparecem em qualquer fila real:

1. **mensagem lenta**: o visibility timeout é fixo e o `ack` só existe no fim;
   quem processa por mais tempo que o timeout recebe a mesma mensagem em paralelo
   e produz trabalho duplicado. O NATS resolve com `InProgress`.
2. **falha que merece espera**: o `nack` devolve a mensagem imediatamente, então
   uma dependência fora do ar é martelada sem pausa. O NATS tem `NakWithDelay` e
   `BackOff`.
3. **consumidor ganancioso**: nada limita quantas mensagens um consumidor segura.
   Um lote de 1000 em voo pode estourar memória e esconder o backlog. O NATS
   resolve com `MaxAckPending`.

A entrega continua at-least-once; nenhuma dessas mudanças introduz garantia nova
de exactly-once.

## Decisão

- **`extend`**: novo endpoint `POST /v1/topics/{topic}/groups/{group}/extend`,
  comando `extend` no WebSocket e `Client.Extend`/`Subscription.Extend` no SDK.
  Renova o deadline das mensagens in-flight; não altera o offset comprometido.
  Offsets fora de voo retornam `400`, exceto os já confirmados, que são ignorados.
- **Nack com atraso**: `delay_ms` opcional (0 a 1 h) no HTTP e no WebSocket,
  exposto como `Client.NackWithDelay` e `Subscription.NackWithDelay`. Sem
  `delay_ms`, a reentrega é imediata, preservando o comportamento anterior.
- **Backoff automático**: quando a reentrega acontece por *visibility timeout*,
  o próximo prazo cresce como o dobro do anterior, começando no próprio
  visibility timeout e limitado a 5 minutos. O primeiro retry continua imediato
  após o timeout expirar; o atraso só cresce a partir do segundo. O cálculo
  parte do deadline original, não do instante em que o broker percebeu a
  expiração, para não somar duas esperas.
- **Limite em voo**: `TINYTUNNEL_MAX_ACK_PENDING` (flag `--max-ack-pending`),
  `0` = ilimitado. A contagem é por `consumer_id` e cobre todas as partições
  atribuídas. Ao atingir o limite, o consumidor para de receber e um long poll
  fica parado até um `ack`/`nack` liberar capacidade (o `ack`/`nack` acorda os
  waiters). O valor aparece em `/v1/server` como `limits.max_ack_pending`.

## Alternativas consideradas

- **Entidade consumidor persistida no servidor** (como o JetStream): permitiria
  configurar `MaxAckPending`, `BackOff` e `AckWait` por consumidor. Rejeitada
  nesta fase: duplica o estado de offsets que já existe e aumenta a superfície
  de reconciliação. Configuração global cobre o caso prático.
- **Backoff também no `nack` explícito**: tornaria o `nack` previsível para
  retry, mas quebra o contrato atual e a expectativa de quem usa `nack` para
  devolver rápido. O `delay_ms` explícito cobre quem precisa; o padrão fica
  imediato.
- **Deduplicação por `msg_id`**: resolveria efeito colateral de reentrega, mas
  exige índice com expiração no `logstore`. Fica no roadmap, não nesta rodada.

## Consequências

- Contratos HTTP e WebSocket ganharam um endpoint e um campo opcional; clientes
  antigos continuam funcionando.
- O teste `TestNackRequeue` continua válido (nack sem atraso = entrega imediata).
- O long poll passa a acordar também no instante em que um backoff vence, e não
  só em publish/ack.
- `TINYTUNNEL_MAX_ACK_PENDING > 0` muda o ritmo de entrega: um consumidor que
  não confirma para de receber. É opt-in para não surpreender quem já usa o
  broker sem limite.
- `docs/API.md`, README e console passam a documentar `extend`, `delay_ms`,
  backoff e o limite em voo.
