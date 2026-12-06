# 0007 — Telemetria amostrada na leitura, sem goroutine

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

O console precisa mostrar taxas recentes (publicação, consumo, bytes, HTTP),
latência p95 e espaço livre em disco. Duas abordagens óbvias existem:

1. uma goroutine com ticker que amostra os contadores em intervalo fixo e mantém
   a série em memória;
2. coletar tudo sob demanda, no momento em que alguém lê a telemetria.

A primeira produz uma série regular mesmo sem ninguém olhando, ao custo de um
ticker permanente, um lock disputado com o caminho de escrita e memória gasta com
histórico que talvez ninguém leia. A segunda tem custo proporcional ao uso do
console, mas precisa de uma regra clara de amostragem e de um estado vazio
honesto.

## Decisão

- O pacote `internal/telemetry` mantém um ring buffer de 180 amostras.
- Uma amostra só é registrada quando `GET /v1/telemetry` é lido e pelo menos 5 s
  se passaram desde a amostra anterior. Não existe ticker nem goroutine.
- Cada amostra guarda os contadores cumulativos; as taxas são derivadas da
  diferença entre amostras consecutivas.
- A latência HTTP usa um histograma fixo em milissegundos, alimentado pelo
  middleware de log. p50/p95/p99 são interpolados dentro do bucket e calculados
  sobre a janela retida; sem requisições, o valor é zero e o console mostra "—".
- Espaço em disco é lido com `statfs` na própria leitura (build tag `unix`; em
  outras plataformas a resposta marca `available=false`).
- Com menos de duas amostras não há taxa: o console mostra o estado de coleta em
  vez de preencher com zero.

## Alternativas consideradas

- **Ticker em background**: série sempre pronta, mas custo permanente e risco de
  amostrar durante picos de lock. Rejeitado para um broker que deve ficar ocioso
  sem trabalho extra.
- **Guardar histórico em disco**: permitiria gráficos longos, mas duplicaria o
  papel do Prometheus e criaria mais um formato para versionar.
- **Só expor Prometheus**: correto para operação de longo prazo, mas obriga o
  operador a montar stack de métricas para ver o básico no console.

## Consequências

- Positivo: broker ocioso não faz trabalho de telemetria.
- Positivo: o console mostra dados reais e declara quando ainda não há amostra.
- Positivo: sem goroutine nova, sem shutdown extra, sem vazamento de ticker.
- Negativo: a janela só avança quando alguém lê; um console fechado não acumula
  histórico para depois.
- Negativo: as taxas têm granularidade de 5 s e a primeira leitura sempre vem sem
  taxa.
- Negativo: p95 é aproximado por histograma de buckets fixos, não um quantil
  exato.
