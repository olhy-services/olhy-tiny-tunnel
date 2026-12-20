# Architecture Decision Records

Cada arquivo registra uma decisão que mudou o contrato do broker: contexto,
decisão, alternativas e consequência. Uma decisão sem ADR é uma decisão que a
próxima pessoa vai relitigar.

## Formato

```
# NNNN — Título

- Status: proposto | aceito | substituído por NNNN | descontinuado
- Data: AAAA-MM-DD
- Decisores: quem participou

## Contexto
## Decisão
## Alternativas consideradas
## Consequências
```

## Índice

| ADR | Decisão | Status |
|---|---|---|
| [0001](0001-log-append-only-segmentado.md) | Log append-only segmentado como motor de armazenamento | aceito |
| [0002](0002-entrega-at-least-once.md) | Entrega at-least-once com visibility timeout e DLQ | aceito |
| [0003](0003-http-json-e-websocket.md) | HTTP/JSON e WebSocket em vez de protocolo binário | aceito |
| [0004](0004-chaves-de-api-com-papeis.md) | Chaves de API com papéis e hash em repouso | aceito |
| [0005](0005-single-node-primeiro.md) | Single-node primeiro; cluster fora do escopo | aceito |
| [0006](0006-console-embutido-sem-build.md) | Console embutido sem etapa de build | aceito |
| [0007](0007-telemetria-amostrada-na-leitura.md) | Telemetria amostrada na leitura, sem goroutine | aceito |
| [0008](0008-controles-de-entrega-do-consumidor.md) | Extend, nack com atraso e limite em voo por consumidor | aceito |
| [0009](0009-um-modelo-topico-particao-grupo.md) | Um único modelo: tópico com partições e grupos, sem subjects/exchanges | aceito |
| [0010](0010-dedupe-por-msg-id-em-memoria.md) | Dedupe de publish por `msg_id` em memória, com janela configurável | aceito |
| [0011](0011-reset-por-timestamp.md) | Reset de grupo por timestamp, com exatamente um alvo | aceito |
| [0012](0012-drain-de-websocket-e-reconexao.md) | Drain de WebSocket no shutdown e reconexão automática no SDK Go | aceito |
| [0013](0013-disponibilidade-sem-cluster.md) | Disponibilidade sem cluster: trava do diretório, ativo/passivo, backup e réplica assíncrona | aceito |
| [0014](0014-foco-em-times-pequenos-e-medios.md) | Foco: o melhor broker de um nó para times pequenos e médios; escala tipo Netflix fica como futuro distante | aceito |

## Como propor

1. Abra uma issue descrevendo o problema e a decisão pretendida.
2. Escreva o ADR como `docs/adr/NNNN-titulo-curto.md`, com o próximo número livre.
3. Discuta no pull request. Se a decisão mudar, atualize o ADR no mesmo PR.
4. Ao substituir uma decisão antiga, marque a antiga como `substituído por NNNN`
   em vez de apagá-la.
