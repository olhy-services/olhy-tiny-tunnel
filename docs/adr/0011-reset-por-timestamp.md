# 0011 — Reset de grupo por timestamp

- Status: aceito
- Data: 2026-12-08
- Decisores: Thulio Xavier

## Contexto

O `reset` do grupo já aceitava `earliest`, `latest` e um offset numérico. Faltava
o caso mais comum de reprocessamento: "volte para o que foi publicado a partir de
ontem 18h". Descobrir o offset equivalente exigia ler o log por fora e correr o
risco de o log girar entre a leitura e o reset.

O JetStream tem `DeliverPolicy: by_start_time` para o mesmo problema. O
`docs/REFERENCES.md` registrava a lacuna.

## Decisão

- **`POST /v1/topics/{topic}/groups/{group}/reset` aceita `timestamp`** (RFC3339)
  além de `offset`. O grupo assume o primeiro offset retido cuja mensagem foi
  publicada no instante ou depois dele.
- **Exatamente um alvo**: `offset` e `timestamp` juntos retornam `400`; nenhum
  deles também. `partition` continua opcional (ausente = todas).
- **Resolução no `logstore`**: `Log.OffsetForTimestamp` percorre os segmentos em
  ordem de offset e para no primeiro registro com `timestamp >= alvo`. Se todos
  os registros retidos forem mais antigos, devolve `NextOffset` (o fim); se o log
  estiver vazio, também. O reset não valida faixa como o offset numérico porque o
  valor já nasce dentro do log.
- **Timestamps fora de ordem**: como a busca é por offset, uma mensagem publicada
  com timestamp retroativo pode ser escolhida antes de outra mais nova na ordem
  do log. A semântica documentada é "primeiro registro, na ordem do log, com
  timestamp a partir do alvo".
- **SDKs e CLI**: `client.ResetOptions{Partition, Offset, Timestamp}` no Go,
  `ResetGroupOptions.timestamp` no Node e `tinytunnel groups reset
  --timestamp/--offset` na CLI. O console ganhou a opção "timestamp" no formulário
  de reset, enviando ISO-8601.

## Alternativas consideradas

- **Aceitar `offset` e `timestamp` e usar o maior**: ambíguo e esconde erro de
  quem chamou. Rejeitada.
- **Busca binária no índice esparso**: mais rápida em logs enormes, mas o índice
  guarda offset por segmento, não timestamp por registro; exigiria mudar o
  formato. A varredura sequencial cabe no caso de uso e roda uma vez por reset.
- **Reset por `by_start_sequence` explícito**: um offset numérico já cobre, sem
  campo novo.

## Consequências

- O reset passa a ter quatro alvos: `earliest`, `latest`, número e timestamp.
- A operação é auditada como `group.reset` com o timestamp em RFC3339Nano.
- A busca percorre o log retido; em um tópico muito grande o reset por timestamp é
  mais caro que o numérico. É uma operação administrativa, não de caminho quente.
- `docs/API.md`, README, console, SDK Go, SDK Node e CLI documentam o campo.
