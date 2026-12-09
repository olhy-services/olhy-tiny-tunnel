# 0012 — Drain de WebSocket no shutdown e reconexão no SDK Go

- Status: aceito
- Data: 2026-12-08
- Decisores: Thulio Xavier

## Contexto

O shutdown do processo já marcava o broker como não pronto e fazia `/healthz`
responder `503`, mas as conexões WebSocket eram cortadas junto com o listener. Um
consumidor podia ter um lote entregue e não confirmado quando o processo saía: a
mensagem voltava para a reentrega (at-least-once preservado), porém o consumo
reiniciava do visibility timeout sem aviso, e o cliente não sabia distinguir um
shutdown planejado de uma queda de rede.

Do lado do cliente, o SDK Node.js já reconectava, mas o SDK Go não: uma queda de
rede encerrava a assinatura. O `docs/REFERENCES.md` registrava as duas lacunas.

## Decisão

### Servidor

- No shutdown, o `serve` liga `SetDraining()` **antes** de fechar o listener.
  `/healthz` responde `503` com `status: "draining"` e novas conexões `/v1/ws`
  recebem `503` com código `draining`.
- Cada sessão ativa recebe `{"type":"draining","drain_timeout_ms":N}`. A sessão
  para de buscar lotes novos, mas continua aceitando `ack`, `nack` e `extend` das
  mensagens já entregues.
- A conexão fecha com close frame `going away` quando o conjunto de acks pendentes
  zera ou quando `TINYTUNNEL_DRAIN_TIMEOUT_MS` (flag `--drain-timeout`, padrão 5 s)
  expira. `drain_timeout_ms: 0` fecha assim que o evento é escrito.
- `serve` espera `WaitDrained` (com folga de 2 s sobre o timeout) antes de
  retornar, então um ack enviado dentro da janela ainda é gravado antes do
  processo sair.
- Os limites `dedupe_window_ms` e `drain_timeout_ms` aparecem em `/v1/server`.

### SDK Go

- `Subscribe` passa a usar `DefaultSubscriptionOptions()`, ou seja, reconexão
  automática ligada. `SubscribeWithOptions` aceita `SubscriptionOptions` com
  `Reconnect`, `ReconnectDelay` (500 ms), `MaxReconnectDelay` (10 s),
  `MaxReconnectAttempts` (0 = ilimitado) e `OnEvent`.
- Eventos: `connected`, `subscribed`, `disconnected`, `reconnecting`, `draining`,
  `error` e `closed`. `Subscription.Draining()` expõe o estado.
- A retomada é por re-subscribe: o cliente reabre `/v1/ws` e pede o mesmo
  `ConsumeRequest`; o grupo continua do offset que o servidor já commitou. O que
  estava em voo sem ack é reentregue após o visibility timeout.
- `Next` devolve `ErrSubscriptionClosed` quando o `Close` foi chamado ou o
  orçamento de reconexão acabou; a causa original vai no erro embrulhado.
- O comando `tinytunnel consume --ws` expõe as flags de reconexão.

## Alternativas consideradas

- **Cortar o WebSocket imediatamente no shutdown**: simples, mas perde a janela em
  que o consumidor já processou e só falta confirmar. O drain custa no máximo
  `DrainTimeout` e evita reentrega desnecessária.
- **Esperar indefinidamente pelo ack**: um cliente travado impediria o processo de
  sair. O timeout fixo limita o pior caso.
- **Reconexão opt-in no SDK Go**: manteria o comportamento antigo, mas obrigaria
  todo mundo a descobrir a opção. O padrão agora é resiliente; quem quiser o
  comportamento antigo usa `SubscriptionOptions{Reconnect: false}`.
- **Buffer de publish durante a queda**: outro estado no cliente e sem caso de uso
  fechado. Continua no backlog.

## Consequências

- Shutdown pode levar até `DrainTimeout` a mais que o shutdown HTTP. O
  `TINYTUNNEL_SHUTDOWN_TIMEOUT_MS` existente continua valendo para o HTTP.
- Uma assinatura Go que antes falhava na primeira queda agora tenta reconectar; se
  o servidor foi desligado de vez, as tentativas falham até o contexto acabar ou o
  orçamento esgotar. O evento `reconnecting` mostra a causa.
- O close frame `going away` permite aos SDKs distinguirem um shutdown planejado
  de erro de rede nos eventos (`disconnected` com a causa). Os dois SDKs continuam
  reconectando até o orçamento acabar; `Close` do cliente encerra sem reconectar.
- `docs/API.md`, README e SDKs documentam o evento, os limites e a reconexão.
