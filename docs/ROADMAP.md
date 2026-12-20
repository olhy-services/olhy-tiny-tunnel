# Roadmap — avanços planejados

Lista do que está planejado, em ordem. Nada aqui é promessa de data; cada item que
muda contrato passa por um ADR antes de virar código.

## Disponibilidade e durabilidade (sem cluster)

Decisão e motivos em [ADR 0013](adr/0013-disponibilidade-sem-cluster.md). O broker
continua single-node; cada degrau abaixo é útil sozinho.

| # | Avanço | O que resolve | Estado |
|---|---|---|---|
| 0 | Trava exclusiva do `--data-dir` (`flock` em `LOCK`) | dois processos corrompendo o mesmo log; pré-requisito dos demais | planejado |
| 1 | Ativo/passivo com volume compartilhado | tempo de volta após queda do processo ou da máquina | planejado |
| 2 | Backup contínuo de segmentos fechados para storage S3-compatível | perda do disco, backup sem parar o broker | planejado |
| 3 | Réplica assíncrona só de leitura, promoção manual | recuperação de desastre e leitura fora do líder | em estudo |
| — | Cluster com consenso (Raft) | failover automático sem perda | fora do escopo ([ADR 0005](adr/0005-single-node-primeiro.md)) |

### Critérios de pronto

- **0**: subir um segundo processo no mesmo diretório falha com mensagem clara;
  crash não deixa trava órfã; teste cobrindo os dois casos.
- **1**: guia de deploy com dois processos e volume compartilhado; teste de
  integração matando o ativo e medindo o tempo até o passivo responder `/healthz`.
- **2**: segmentos fechados copiados com verificação de CRC no destino; restore a
  partir do bucket documentado e testado; atraso máximo de cópia exposto em
  `/metrics`.
- **3**: seguidor acompanha o líder por HTTP; lag de replicação em `/metrics`;
  promoção manual documentada, com a perda possível da cauda dita explicitamente.

## Outros itens em discussão

- Mais testes de caos na recuperação de segmentos.
- Compactação de log por chave.
- Quotas por cliente ou por tópico.
