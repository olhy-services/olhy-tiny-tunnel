# Referências de estudo — NATS

Backlog de leitura comparativa. A ideia não é copiar o protocolo (somos um broker
nativo com tópicos/partições), mas comparar decisões nos pontos em que já
escrevemos código. Nada aqui foi lido ainda: os itens abaixo são perguntas a
responder, não conclusões.

## Repositórios prioritários

| Repositório | Onde olhar | Pergunta para o nosso código |
|---|---|---|
| [nats-io/nats-server](https://github.com/nats-io/nats-server) | armazenamento de fila/stream, ciclo de vida do servidor, opções e config | Como eles separam store, servidor e protocolo? O que fazem no boot que nós não fazemos (`internal/broker`, `internal/logstore`, `cmd`)? |
| [nats-io/nats.go](https://github.com/nats-io/nats.go) | reconexão, buffer de publicação, ack, drenagem | Nosso `pkg/client` precisa de reconexão? Como evitar perda silenciosa em queda de conexão? |
| [nats-io/natscli](https://github.com/nats-io/natscli) | UX de `pub`, `sub`, `stream`, saída tabular | Nossos comandos `produce`/`consume`/`topics` estão previsíveis? Como eles tratam erros? |
| [nats-io/nats-architecture-and-design](https://github.com/nats-io/nats-architecture-and-design) | ADRs | Formato de ADR que vale adotar em `docs/adr/`. |
| [nats-io/nats-streaming-server](https://github.com/nats-io/nats-streaming-server) | retenção, ack, reentrega, dead letter | Comparar semântica de grupo/ack/DLQ com `internal/broker/group.go`. Projeto descontinuado, mas os trade-offs estão documentados. |
| [nats-io/nats.ws](https://github.com/nats-io/nats.ws) | transporte WebSocket | Comparar framing, ping/pong e autenticação de navegador com `internal/api/ws.go`. |
| [nats-io/nats-top](https://github.com/nats-io/nats-top) / [nats-surveyor](https://github.com/nats-io/nats-surveyor) / [prometheus-nats-exporter](https://github.com/nats-io/prometheus-nats-exporter) | métricas e leitura operacional | Quais métricas eles expõem que fariam falta no nosso `/metrics`? |
| [nats-io/nats-docker](https://github.com/nats-io/nats-docker) / [nats-io/k8s](https://github.com/nats-io/k8s) | imagem, healthcheck, sinais | Comparar com nosso `Dockerfile` e shutdown gracioso. |
| [nats-io/nuid](https://github.com/nats-io/nuid) | geração de IDs | Nosso `consumer_id` é escolhido pelo cliente; vale gerar ID no servidor em algum fluxo? |

## O que não vamos copiar

- Protocolo de fio compatível com NATS: o nosso é HTTP/WebSocket com JSON.
- Modelo de subjects e roteamento por interesse: usamos tópicos com partições e
  grupos com offsets persistidos.
- Cluster/RAFT nesta fase: o broker é single-node; qualquer mudança aqui vira
  ADR antes de código.

## Como registrar o resultado

Cada leitura que mudar uma decisão nossa deve virar uma nota curta em
`docs/adr/` com: contexto, decisão, alternativas e consequência. Estudo sem
decisão não entra no código.
