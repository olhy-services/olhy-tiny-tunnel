# 0005 — Single-node primeiro; cluster fora do escopo

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

Replicação, liderança e failover são o que tornam Kafka e NATS adequados a cargas
críticas. Também são a maior fonte de complexidade: quórum, eleição, recuperação
de nó, divergência de log e testes de partição de rede.

O projeto nasceu para ser um broker que uma pessoa consegue operar inteiro. Tentar
entregar cluster cedo demais arrisca não entregar nem o básico bem feito.

## Decisão

- O broker é **single-node** nesta fase.
- Não há replicação, quórum, eleição ou failover automático.
- A durabilidade vem do log em disco + `fsync`, não de réplicas.
- Escala vertical e múltiplos brokers independentes (um por conjunto de tópicos)
  são as alternativas suportadas.
- Qualquer mudança para cluster exige um novo ADR **antes** de código.

## Alternativas consideradas

- **Raft embutido desde o início**: correto a longo prazo, mas dominaria o
  cronograma e a superfície de testes antes de o modelo de dados estabilizar.
- **Replicação primário-secundário simples**: mais fácil que Raft, mas ainda exige
  detecção de falha, promoção e reconciliação de log; meio caminho que engana.
- **Delegar replicação ao filesystem/volume**: possível em nuvem, mas não é uma
  garantia do produto e não resolve failover de processo.

## Consequências

- Positivo: escopo compreensível, sem estado distribuído para depurar.
- Positivo: deploy e backup são operações locais.
- Negativo: queda do nó significa indisponibilidade até reinício.
- Negativo: não há proteção contra perda do disco além de backup.
- Negativo: usuários que precisam de HA devem usar outro broker ou colocar o
  Tiny Tunnel atrás de uma camada de redundância externa.
