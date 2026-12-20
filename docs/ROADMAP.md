# Roadmap — avanços planejados

Lista do que está planejado, em ordem. Nada aqui é promessa de data; cada item que
muda contrato passa por um ADR antes de virar código.

O posicionamento está no [ADR 0014](adr/0014-foco-em-times-pequenos-e-medios.md):
o Tiny Tunnel quer ser **o melhor broker de um nó para times e produtos pequenos e
médios**, com prioridade para **estabilidade, velocidade, resiliência e
confiabilidade**. O que só faz sentido em escala de empresas gigantes está no fim
deste arquivo, como futuro distante.

## Foco atual

### Disponibilidade e durabilidade (sem cluster)

Decisão e motivos em [ADR 0013](adr/0013-disponibilidade-sem-cluster.md). O broker
continua single-node; cada degrau abaixo é útil sozinho.

| # | Avanço | O que resolve | Estado |
|---|---|---|---|
| 0 | Trava exclusiva do `--data-dir` (`flock` em `LOCK`) | dois processos corrompendo o mesmo log; pré-requisito dos demais | **feito** (2026-12-20) |
| 1 | Ativo/passivo com volume compartilhado | tempo de volta após queda do processo ou da máquina | próximo |
| 2 | Backup contínuo de segmentos fechados para storage S3-compatível | perda do disco, backup sem parar o broker | planejado |
| 3 | Réplica assíncrona só de leitura, promoção manual | recuperação de desastre e leitura fora do líder | em estudo |
| — | Cluster com consenso (Raft) | failover automático sem perda | fora do escopo ([ADR 0005](adr/0005-single-node-primeiro.md), [ADR 0014](adr/0014-foco-em-times-pequenos-e-medios.md)) |

#### Critérios de pronto

- **0** ✔: subir um segundo processo no mesmo diretório falha com
  `data directory is in use by another process` e o PID de quem segura a trava;
  `kill -9` não deixa trava órfã (o kernel solta o `flock`); teste
  `TestDataDirIsLockedWhileOpen`. Não vale para volumes de rede sem suporte a
  `flock` (alguns NFS).
- **1**: guia de deploy com dois processos e volume compartilhado; o passivo fica
  esperando a trava do passo 0; teste de integração matando o ativo e medindo o
  tempo até o passivo responder `/healthz`.
- **2**: segmentos fechados copiados com verificação de CRC no destino; restore a
  partir do bucket documentado e testado; atraso máximo de cópia exposto em
  `/metrics`.
- **3**: seguidor acompanha o líder por HTTP; lag de replicação em `/metrics`;
  promoção manual documentada, com a perda possível da cauda dita explicitamente.

### Velocidade

Números e método em [BENCHMARK.md](BENCHMARK.md), reproduzíveis com
`scripts/bench-local.sh`.

| Avanço | Estado |
|---|---|
| Benchmark publicado e reproduzível (uma a uma e em lote, `fsync` `interval` e `always`) | **feito** (2026-12-20) |
| *Group commit* no `fsync=always`: escritas simultâneas dividem o fsync, partições sincronizam em paralelo | **feito** (2026-12-20) — ~2,2 mil → ~5 a 10 mil msg/s |
| Pool de conexões no SDK Go e no CLI | **feito** (2026-12-20) — 16 publicadores: ~18 mil → ~24,5 mil msg/s |
| `bench -batch N` | **feito** (2026-12-20) |
| Compressão de lote (zstd) negociada por cabeçalho | planejado |
| Lote automático no SDK (juntar publicações por alguns ms, como o *linger* do Kafka) | planejado |
| Reduzir custo de HTTP/JSON por mensagem (o perfil mostra rede e parse dominando, log em disco ~9%) | em estudo |
| Benchmark em servidor dedicado, cliente em outra máquina | planejado |

### Resiliência e confiabilidade

| Avanço | Estado |
|---|---|
| Falha de fsync deixa a partição só leitura, publicações recebem `503 storage_failed` e `/healthz` responde 503 (antes o erro era descartado na rotação e no fsync periódico) | **feito** (2026-12-20) |
| Deduplicação persistente por `msg_id` (hoje só em memória, some no restart) | planejado |
| Mais testes de caos na recuperação de segmentos (cauda rasgada, disco cheio, fsync falhando) | planejado |
| Alerta de disco quase cheio antes de recusar escrita | planejado |

### Vários times no mesmo broker

| Avanço | Estado |
|---|---|
| Quotas por chave de API e por tópico (msg/s e bytes/s) | planejado |
| Permissão por tópico (hoje os papéis `read`, `write`, `admin` são globais) | planejado |

## Futuro distante — escala tipo Netflix

Registrado para não perder o rastro. **Não está em planejamento**
([ADR 0014](adr/0014-foco-em-times-pequenos-e-medios.md)): cada bloco abaixo é o
que separa um broker de um nó de um Kafka de milhares de nós.

1. **Escala horizontal**
   - Cluster com consenso (Raft) e partições espalhadas entre muitos nós.
   - Rebalanceamento automático e um controlador de metadados.
   - Hoje tudo vive em um processo.
2. **Desempenho bruto**
   - HTTP/JSON é ótimo para depurar, mas caro: o valor vai em base64 e cada
     mensagem é parseada.
   - Para milhões de mensagens por segundo falta protocolo binário, lotes grandes
     no produtor, compressão (zstd/lz4) e envio direto do disco para a rede
     (zero-copy).
3. **Durabilidade de verdade**
   - Confirmar a escrita só depois de N réplicas gravarem.
   - Réplicas em zonas e regiões diferentes.
   - Armazenamento em camadas: dado antigo vai para o S3 e o disco local guarda
     só o recente.
4. **Semântica**
   - Hoje o dedupe é só em memória e some no restart.
   - Falta idempotência persistente e transações (exactly-once).
   - Falta compactação de log por chave.
5. **Vários times dividindo o broker**
   - Quotas por cliente e por tópico.
   - Permissão por tópico: hoje os papéis são globais (read, write, admin).
   - mTLS/OIDC, registro de schemas e auditoria fina.
6. **Operação 24/7**
   - Atualização em rolagem sem derrubar nada.
   - Formato de disco versionado e migrável.
   - Lag por grupo com alertas e tracing.
   - Runbooks.
7. **Ecossistema**
   - Conectores (CDC de banco, sinks para data lake) e processamento de stream.
   - Clientes maduros em muitas linguagens: hoje são Go e Node.
8. **Prova**
   - Benchmarks publicados, testes de caos no estilo Jepsen e anos rodando em
     produção de alguém.
   - Empresa grande não adota broker sem histórico.

Alguns itens aparecem nos dois lugares (quotas, permissão por tópico, dedupe
persistente, compressão): na versão de um nó eles entram no foco atual; a versão
distribuída fica aqui.

### Caminho alternativo: compatível com o protocolo do Kafka

Foi o que o Redpanda fez: quem cresce troca o broker sem trocar o código dos
clientes. São anos de trabalho com time grande, e só vale com financiamento e
objetivo comercial claro. Exige um ADR que substitua o 0014.
