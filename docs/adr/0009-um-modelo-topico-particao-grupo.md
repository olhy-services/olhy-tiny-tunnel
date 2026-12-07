# 0009 — Um único modelo: tópicos com partições e grupos

- Status: aceito
- Data: 2026-12-06
- Decisores: Thulio Xavier

## Contexto

A pergunta que originou esta decisão foi se valia a pena o broker ter também o
modelo de **streams + subjects** (NATS JetStream) ou de **filas e exchanges**
(RabbitMQ), além do que já existe. O estudo em `docs/REFERENCES.md` compara os
dois projetos, mas comparar não é adotar.

Hoje o Tiny Tunnel tem um modelo só:

- **tópico** = stream durável, dividido em partições, com retenção por tempo e
  tamanho;
- **consumer group** = fan-out: cada grupo lê o stream inteiro, no seu ritmo;
- **membros do grupo** = fila: as partições são divididas entre os consumidores
  e cada mensagem é entregue a um membro por vez;
- **offset commitado** = posição do grupo, guardada no servidor.

Esse modelo já cobre os dois casos de uso reais:

| Necessidade | Como é feita | Equivalente em outro broker |
|---|---|---|
| Todos os serviços recebem o mesmo evento | um consumer group por serviço | fila fan-out / subject com várias subscriptions |
| Um serviço divide o trabalho entre réplicas | vários consumers no mesmo grupo | fila com vários consumidores / queue group |
| Reprocessar o passado | `reset` do grupo para `earliest` ou offset | replay de stream / reenfileirar mensagens |
| Roteamento por tipo de evento | o produtor publica no tópico certo | subject hierárquico / routing key + binding |

## Decisão

**Não adicionar um segundo modelo de roteamento.** Nada de `subject` com
wildcards, *exchange*, *binding*, *routing key* ou *queue* declarada à parte dos
tópicos e grupos.

O motivo é que esses modelos não acrescentam uma capacidade que já não exista;
eles trocam **onde a decisão de roteamento mora**:

- em subjects/exchanges, o roteamento é resolvido no broker, com uma linguagem de
  padrões e uma topologia que precisa ser declarada, versionada e inspecionada;
- no nosso modelo, o roteamento é uma escolha do produtor (qual tópico) e o
  fan-out é uma escolha do consumidor (qual grupo). O broker não guarda topologia
  além de tópicos e grupos — que já aparecem no console.

Adotar os dois modelos dobraria a superfície que precisa ser implementada,
testada, documentada e operada: mais comandos no WebSocket, mais tabelas no
console, mais semântica de entrega para explicar no SDK, mais estados de erro. E
o custo não vem com um caso de uso concreto: nenhuma aplicação do ecossistema
precisa de roteamento dinâmico que não possa ser resolvido publicando no tópico
correto.

Regras que decorrem da decisão:

1. **Um evento, um tópico.** Se um consumidor precisa de um subconjunto, ele
   filtra o que lê, ou o produtor publica em um tópico mais específico.
2. **Fan-out é grupo, não binding.** Para N serviços receberem o mesmo evento,
   crie N grupos no mesmo tópico.
3. **Fila é grupo com vários membros.** Não existe "fila" como objeto; existe
   consumer group com mais de um consumidor.
4. **Roteamento novo exige ADR.** Se aparecer um caso de uso que realmente não
   caiba em tópico + grupo (por exemplo, encadeamento declarativo de
   transformações), a decisão volta para uma ADR, com o caso de uso escrito.

## Alternativas consideradas

- **Subjects hierárquicos com wildcards (NATS).** Poderosos para roteamento
  dinâmico, mas exigem uma linguagem de padrões, resolução no broker e um
  inventário de subjects. Não temos assinatura por padrão em nenhum consumidor
  atual; o consumidor já escolhe o tópico pelo nome.
- **Exchanges, bindings e routing keys (RabbitMQ/AMQP).** Resolvem roteamento
  complexo entre filas, mas trazem um grafo de topologia mutável para operar e
  versionar. Para fan-out simples, um grupo por serviço faz o mesmo com um
  objeto a menos.
- **Os dois modelos ao mesmo tempo.** Maior custo de implementação e de
  explicação, com dois jeitos de fazer a mesma coisa e nenhuma migração
  necessária. Rejeitado por falta de caso de uso.

## Consequências

- O contrato continua pequeno: `topics`, `groups`, `messages`, `consume`,
  `ack`/`nack`/`extend`, `reset`. O SDK e o console não precisam de uma camada de
  topologia.
- O produtor carrega a responsabilidade de escolher o tópico; o consumidor
  carrega a de escolher o grupo. Não há roteamento implícito para depurar.
- Operações que em outro broker seriam "criar uma fila e ligar na exchange" aqui
  são "criar um grupo no tópico", o que já é feito na primeira leitura.
- Se um dia houver necessidade real de roteamento declarativo, ele entra como
  decisão nova e explícita, não como compatibilidade com outro protocolo.
