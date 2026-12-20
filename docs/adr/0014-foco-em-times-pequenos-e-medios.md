# 0014 — Foco: o melhor broker de um nó para times pequenos e médios

- Status: aceito
- Data: 2026-12-20
- Decisores: Thulio Xavier

## Contexto

Surgiu a pergunta "o que falta para o Tiny Tunnel ser usado por projetos do
tamanho da Netflix?". Nessa escala roda Kafka com milhares de brokers,
trilhões de eventos por dia e replicação entre regiões. Chegar lá não é uma
melhoria do que existe: é um produto diferente, com cluster, protocolo binário,
transações e anos de prova em produção. Isso contradiz a proposta do projeto
("um binário, uma pasta", [ADR 0005](0005-single-node-primeiro.md)).

Ao mesmo tempo, a maioria das empresas nunca vai precisar de Kafka e sofre para
operá-lo. O primeiro benchmark ([BENCHMARK.md](../BENCHMARK.md)) mostrou que um
nó modesto aguenta ~25 mil mensagens por segundo uma a uma e ~230 mil em lote,
bem acima do que esse público publica.

## Decisão

1. **Não perseguir escala Netflix.** O Tiny Tunnel assume o lugar de "o broker
   para times e produtos pequenos e médios" e quer ser o melhor ali.
2. **A ordem de prioridade é estabilidade, velocidade, resiliência e
   confiabilidade**, nesta ordem, antes de qualquer recurso novo. O que entra no
   foco atual está em [ROADMAP.md](../ROADMAP.md#foco-atual):
   - o caminho de disponibilidade sem cluster do [ADR 0013](0013-disponibilidade-sem-cluster.md)
     (trava do diretório, ativo/passivo, backup, réplica);
   - quotas e permissão por tópico;
   - compressão e lotes;
   - deduplicação persistente;
   - benchmark publicado e reproduzível que diga o teto real de um nó.
3. **O que só faz sentido em escala Netflix fica registrado como futuro
   distante** ([ROADMAP.md](../ROADMAP.md#futuro-distante--escala-tipo-netflix)),
   para não perder o rastro, mas não entra em planejamento.
4. **Compatibilidade com o protocolo do Kafka** (o caminho do Redpanda: quem cresce
   troca o broker sem trocar o código dos clientes) só volta à mesa com
   financiamento, time dedicado e objetivo comercial claro, e exige um ADR que
   substitua este.

## Alternativas consideradas

- **Cluster com consenso agora.** Descartado: anos de trabalho, muda o contrato de
  operação e compete com NATS JetStream e Kafka no terreno deles.
- **Compatibilidade com Kafka agora.** Descartado pelo mesmo motivo; o protocolo é
  grande e o ganho só aparece para quem já usa Kafka.
- **Não registrar o futuro distante.** Descartado: sem registro, a mesma pergunta
  volta e é relitigada do zero.

## Consequências

- Cada item novo é avaliado pela pergunta "isso deixa um nó mais estável, rápido,
  resiliente ou confiável para um time pequeno?". Se não, vai para o futuro
  distante.
- O README e a landing dizem com clareza onde o produto para e quando usar Kafka,
  NATS JetStream ou Redpanda.
- O benchmark é refeito a cada mudança no caminho de escrita, com o mesmo script.
