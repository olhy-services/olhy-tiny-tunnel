# 0003 — HTTP/JSON e WebSocket em vez de protocolo binário

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

Brokers tradicionais definem protocolos binários próprios para reduzir overhead de
parsing e tamanho de frame. Isso melhora throughput, mas cria uma barreira: cada
linguagem precisa de um cliente maduro, e depurar exige ferramenta específica.

O público deste projeto valoriza previsibilidade e tempo de integração mais do que
o último percentual de throughput.

## Decisão

- A API de gerenciamento e o caminho de publish/consume são HTTP/JSON em `/v1`.
- Consumo contínuo usa WebSocket em `/v1/ws`, com comandos e eventos JSON.
- Binário é representado em base64 (`key_base64`, `value_base64`); UTF-8 usa os
  campos de texto.
- O console e o SDK Go usam a mesma API pública.
- Logs de acesso omitem a query string, porque o WebSocket aceita token por
  `?token=`.

## Alternativas consideradas

- **Protocolo binário próprio (estilo Kafka)**: melhor densidade, mas exige clientes
  por linguagem e ferramentas de debug. Fora do escopo.
- **gRPC**: contrato forte e streaming, mas adiciona protobuf, codegen e uma
  dependência grande para um broker que quer ser um binário simples.
- **MQTT/AMQP**: semântica e ecossistema diferentes do modelo de tópicos com
  offsets; compatibilidade seria uma promessa que não conseguiríamos cumprir.

## Consequências

- Positivo: qualquer linguagem com HTTP resolve o básico; `curl` depura.
- Positivo: um único contrato para console, CLI e SDK.
- Positivo: WebSocket cobre o caso de baixa latência sem polling agressivo.
- Negativo: JSON e base64 custam CPU e bytes; throughput fica abaixo de brokers
  binários.
- Negativo: long polling e WebSocket têm semânticas diferentes que precisam ser
  documentadas e testadas em conjunto.
