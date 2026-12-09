# 0010 — Dedupe de publish por `msg_id` em memória

- Status: aceito
- Data: 2026-12-08
- Decisores: Thulio Xavier

## Contexto

O broker entrega at-least-once e sempre deixou claro que reenviar um publish grava
uma nova mensagem com um novo offset. Isso obriga todo consumidor a implementar
idempotência de negócio. O NATS JetStream resolve o caso mais comum — o produtor
reenviar depois de um timeout de rede — com `Nats-Msg-Id` e uma janela de
duplicados.

O `docs/REFERENCES.md` registrava isso como lacuna consciente: implementar exigia
um índice de ids com expiração. A pergunta desta decisão é onde esse índice vive e
qual garantia ele dá.

## Decisão

- **Campo opcional `msg_id`** no publish HTTP (`POST /v1/topics/{topic}/messages`)
  e em `PublishMessage` nos SDKs. Até 256 bytes UTF-8, sem caracteres de controle.
  Vazio continua significando "sem id".
- **Header reservado `x-msg-id`**: o broker grava o id no registro e o devolve em
  `Message.MsgID`/`msg_id`. O header nunca é aceito do cliente na entrada; enviá-lo
  em `headers` retorna `400`, e ele é omitido da lista de headers de saída.
- **Escopo `(tópico, msg_id)`**: o mesmo id em tópicos diferentes não colide. A
  entrada guarda o `PublishResult` original (`partition`/`offset`).
- **Janela configurável** em memória: `TINYTUNNEL_DEDUPE_WINDOW_MS` (flag
  `--dedupe-window`), padrão 2 min; `0` desliga. A janela é limpa por um FIFO de
  expiração no janitor, sem varredura da tabela inteira.
- **Concorrência serializada por id**: publishes simultâneos com o mesmo id são
  serializados por uma trava por chave (adquirida em ordem, para lote não
  deadlockar). Um deles grava; os outros recebem o local original.
- **Resposta idempotente**: repetir dentro da janela devolve `partition` e
  `offset` originais com `deduped: true`; a métrica `tinytunnel_deduped_total`
  conta as supressões. Nada novo é gravado.
- **Ciclo de vida**: apagar ou purgar um tópico limpa as entradas daquele tópico,
  e o restart zera a janela. O índice não vai para disco.

## Alternativas consideradas

- **Dedupe persistido no `logstore`**: sobreviveria ao restart, mas exige um índice
  em disco com expiração, compactação e recuperação própria — outro estado para
  reconciliar. A garantia continuaria longe de exactly-once (o ack de consumo
  segue separado do publish). Rejeitada nesta fase; não vale o custo.
- **Dedupe automático por `(chave, valor)`**: silenciaria reenvios legítimos de
  mensagens iguais (ex.: dois eventos com o mesmo payload) e não tem como saber a
  intenção do produtor. Rejeitada.
- **Dedupe por hash do corpo no servidor**: mesmo problema sem o controle
  explícito do cliente; rejeitada.

## Consequências

- A idempotência de publish é opt-in e temporária: dentro da janela e no mesmo
  processo. Depois do restart ou do fim da janela, o mesmo id grava de novo.
- A entrega continua at-least-once; dedupe de publish não substitui idempotência
  do consumidor.
- O header reservado reduz a liberdade dos headers de aplicação: `x-msg-id` deixa
  de ser um nome disponível para o cliente.
- `docs/API.md`, README, console e SDKs documentam o campo, `deduped` e a janela.
