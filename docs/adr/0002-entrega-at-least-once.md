# 0002 — Entrega at-least-once com visibility timeout e DLQ

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

Consumidores falham no meio do processamento. Se o broker remover a mensagem no
momento da entrega, uma queda do consumidor perde trabalho. Se exigir confirmação
antes de qualquer entrega, não há como paralelizar.

Também é preciso um destino para mensagens que falham repetidamente, sem
transformar o tópico original em depósito de veneno.

## Decisão

A entrega é **at-least-once**:

- cada mensagem entregue fica in-flight até `ack` ou `nack`;
- sem confirmação dentro de `visibility_timeout`, volta para reentrega com
  tentativa incrementada;
- `nack` com `requeue=true` devolve para entrega; sem `requeue`, vai para a DLQ;
- ao atingir `max_attempts`, vai para `<topico>.dlq`;
- a DLQ é criada junto com todo tópico normal, tem uma partição, herda a retenção
  e é terminal (não gera `<topico>.dlq.dlq`);
- o offset comprometido avança apenas em sequência contígua confirmada.

## Alternativas consideradas

- **At-most-once** (entregar e remover): simples e sem duplicata, mas perde
  mensagens em qualquer falha. Inaceitável para filas de trabalho.
- **Exactly-once**: exigiria transações entre broker e consumidor, coordenação de
  commit e idempotência de efeitos externos. Complexidade desproporcional ao
  escopo single-node.
- **Ack individual por mensagem**: mais granular, porém aumenta o custo de
  protocolo e de armazenamento de estado. Optamos por ack por lote de offsets.

## Consequências

- Positivo: nenhuma mensagem é perdida por queda do consumidor antes do ack.
- Positivo: DLQ automática evita loop infinito de mensagem venenosa.
- Negativo: o consumidor precisa ser idempotente; duplicatas são esperadas.
- Negativo: mensagens in-flight ocupam estado em memória e podem ser reentregues
  em paralelo se o consumidor demorar mais que o timeout.
- Negativo: a DLQ cresce e não é limpa automaticamente; exige operação.
