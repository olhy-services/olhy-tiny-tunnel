# 0013 — Disponibilidade sem cluster: um caminho incremental

- Status: aceito (passo 0 implementado em 2026-12-20; ver [ROADMAP](../ROADMAP.md))
- Data: 2026-12-20
- Decisores: Thulio Xavier

## Contexto

A [0005](0005-single-node-primeiro.md) manteve o broker single-node e deixou três
lacunas assumidas: indisponibilidade enquanto o nó está fora, perda de dados se o
disco morrer sem backup e teto de vazão de uma máquina só.

A pergunta "single-node ou cluster?" volta sempre que alguém pensa em produção.
Cluster com consenso (Raft ou similar) resolve as três lacunas de uma vez, mas
custa eleição de líder, membership, rebalanceamento, divergência de log e testes
de partição de rede — facilmente mais código do que o broker inteiro hoje — e
troca "um binário e um diretório" por "três nós e um quórum", que é justamente o
que o projeto existe para evitar.

Na prática as lacunas não têm o mesmo peso. Para o público do projeto (jobs,
eventos entre serviços do mesmo produto, fan-out de webhooks), a dor real é
**durabilidade** (não perder o disco) e **tempo de volta** (subir de novo rápido),
não failover em milissegundos.

Ao revisar o código para esta decisão, apareceu um risco concreto: **o diretório
de dados não tem trava de processo único**. Dois processos apontando para o mesmo
`--data-dir` escrevem nos mesmos segmentos e em `offsets.jsonl` sem saber um do
outro. Qualquer arranjo de redundância com volume compartilhado depende de fechar
isso antes.

## Decisão

Continuar single-node e atacar disponibilidade e durabilidade em degraus, cada um
útil sozinho e nenhum exigindo consenso:

0. **Trava exclusiva do diretório de dados** (pré-requisito). Ao abrir, o broker
   pega um lock exclusivo (`flock`) num arquivo `LOCK` dentro do `--data-dir` e
   recusa subir se outro processo já o tiver, com erro claro. O lock morre com o
   processo, então crash não deixa trava órfã.
1. **Ativo/passivo com volume compartilhado.** Um segundo processo fica em espera
   tentando o lock; quando o ativo cai, o passivo pega a trava, recupera os
   segmentos (o que a abertura já faz) e passa a responder. O `/healthz`, que já
   devolve 503 no drain, é o sinal para o balanceador. Funciona com volume de
   rede ou com o reagendamento de volume do orquestrador (Kubernetes,
   Nomad, Fly).
2. **Backup contínuo de segmentos fechados.** Segmentos que já rolaram são
   imutáveis; copiá-los para armazenamento de objetos compatível com S3 (com
   `.index` e um retrato de `offsets.jsonl`) dá durabilidade fora da máquina sem
   parar o broker. A restauração é o restore de hoje com o diretório remontado.
3. **Réplica assíncrona só de leitura.** Um seguidor puxa segmentos do líder por
   HTTP e pode servir leitura e recuperação de desastre. A promoção é manual e
   explícita; não há eleição. Aceita-se perder a cauda não replicada.
4. **Cluster com consenso continua fora do escopo.** Se um usuário real precisar
   de failover automático sem perda, a recomendação é NATS JetStream ou Kafka,
   como a página do projeto já diz. Reabrir isso exige um novo ADR que substitua
   a 0005.

## Alternativas consideradas

- **Raft embutido agora**: resolve tudo, mas domina o cronograma, multiplica a
  superfície de testes e acaba com a proposta de "um binário".
- **Só documentar "use snapshot de volume"**: barato, mas não protege contra dois
  processos no mesmo diretório nem dá backup sem parar o broker.
- **Replicação síncrona primário-secundário**: meio caminho que exige detecção de
  falha e reconciliação de log — a complexidade do consenso sem a correção dele.

## Consequências

- Positivo: cada degrau entrega valor sozinho e pode parar onde a necessidade
  parar; o modelo de dados e a API não mudam.
- Positivo: o degrau 0 corrige um risco que existe hoje, mesmo sem redundância.
- Negativo: failover no ativo/passivo leva o tempo de detectar a queda mais o de
  recuperar os segmentos (segundos, não milissegundos), e conexões WebSocket caem
  e reconectam (o SDK Go já reconecta).
- Negativo: no backup e na réplica assíncrona, a cauda ainda não copiada pode se
  perder; a janela precisa ser medida e documentada.
- Negativo: mensagens entregues e ainda sem ack voltam a ser entregues após o
  failover — coerente com at-least-once, mas o consumidor precisa ser idempotente.
