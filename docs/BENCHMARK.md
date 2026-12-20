# Benchmark — teto de um nó

Medição de publicação com o próprio `tinytunnel bench`, em dois formatos:

- **uma mensagem por requisição** (`-batch 1`): o pior caso do protocolo
  HTTP/JSON, em que cada mensagem paga uma requisição inteira;
- **lotes de 100 mensagens** (`-batch 100`): o que um produtor de verdade faz
  quando tem volume, usando o `Publish` com várias mensagens do SDK.

Reproduzir: `scripts/bench-local.sh` (compila o binário, sobe um broker novo para
cada modo de `fsync`, cria um tópico de 4 partições, aquece e roda 3 vezes cada
configuração).

## Ambiente da medição de 2026-12-20

- Notebook Intel Core i5-10210U (4 núcleos / 8 threads), 12 GB de RAM, SSD NVMe,
  ext4.
- Go 1.22.2, Linux. Cliente e servidor **na mesma máquina** (loopback),
  disputando CPU entre si e com o que mais estava aberto no notebook.
- Tópico com 4 partições, mensagens sem chave (round-robin).
- Valores abaixo são a **mediana de 3 rodadas**. A variação entre rodadas foi
  grande nos casos limitados por disco (fsync, mensagens de 4 KiB em lote):
  leia esses como ordem de grandeza.

Trate como piso, não como teto: servidor dedicado e cliente em outra máquina dão
números maiores.

## Resultados

Latência é **por requisição** (com lote, cada requisição leva 100 mensagens).

### `fsync=interval` (padrão, fsync a cada 100 ms)

| Valor | Publicadores | Lote | msg/s | p50 | p99 |
|---|---|---|---|---|---|
| 256 B | 1 | 1 | 6.815 | 0,13 ms | 0,36 ms |
| 256 B | 16 | 1 | 24.520 | 0,48 ms | 2,37 ms |
| 256 B | 64 | 1 | 23.261 | 1,86 ms | 9,37 ms |
| 4 KiB | 16 | 1 | 11.523 (≈ 45 MiB/s) | 1,10 ms | 4,42 ms |
| 256 B | 16 | 100 | **233.989** | 6,10 ms | 15,59 ms |
| 4 KiB | 16 | 100 | 30.616 (≈ 120 MiB/s) | 41,69 ms | 491 ms |

### `fsync=always` (cada resposta só sai depois do fsync)

| Valor | Publicadores | Lote | msg/s | p50 | p99 |
|---|---|---|---|---|---|
| 256 B | 1 | 1 | 685 | 1,05 ms | 2,60 ms |
| 256 B | 16 | 1 | 5.220 | 2,87 ms | 4,71 ms |
| 256 B | 64 | 1 | 7.604 | 4,25 ms | 48,27 ms |
| 4 KiB | 16 | 1 | 3.449 | 3,50 ms | 44,32 ms |
| 256 B | 16 | 100 | **86.276** | 10,86 ms | 87,84 ms |
| 4 KiB | 16 | 100 | 24.859 (≈ 97 MiB/s) | 29,35 ms | 429 ms |

## O que mudou por causa desta medição

1. **Group commit no `fsync=always`.** Antes, cada publicação fazia o próprio
   fsync segurando a trava da partição, e a vazão parava em ~2.200 msg/s com 16
   ou 64 publicadores. Agora o fsync roda fora da trava e cobre todas as
   escritas que chegaram enquanto o anterior rodava; as partições tocadas por
   uma requisição são sincronizadas em paralelo. Medido só com essa mudança:
   ~4.900 msg/s com 16 publicadores e ~9.700 com 64 (2 a 4,5 vezes mais).
   Testes: `TestGroupCommitSharesFsyncsAndKeepsEveryRecord`.
2. **Falha de fsync não é mais ignorada.** A rotação de segmento e o fsync
   periódico do modo `interval` descartavam o erro. Agora a primeira falha deixa
   a partição só leitura até reiniciar (depois de um fsync com erro o kernel pode
   ter descartado páginas, e um fsync seguinte "com sucesso" não prova nada),
   publicações recebem 503 `storage_failed` e o `/healthz` responde 503 para o
   balanceador ou supervisor tirar o nó. Teste: `TestFsyncFailureStopsWrites`.
3. **Pool de conexões no SDK Go e no CLI.** O transporte padrão do `net/http`
   guarda só 2 conexões ociosas por host; com mais chamadores em paralelo, cada
   requisição extra abria e fechava uma conexão TCP. O cliente padrão do SDK
   agora guarda até 64 (`client.NewHTTPClient`), e o CLI usa o mesmo cliente:
   16 publicadores foram de ~18.000 para ~24.500 msg/s. Teste:
   `TestDefaultClientReusesConnectionsUnderConcurrency`.
4. **`bench -batch N`** para medir publicação em lote.

## Leitura

- **Lote é o que mais pesa.** Com 100 mensagens por requisição o custo de
  HTTP/JSON se divide por 100: ~234 mil msg/s contra ~25 mil uma a uma. Quem tem
  volume deve publicar em lote.
- **Uma mensagem por requisição** chega a ~25 mil msg/s com `fsync=interval`.
  O perfil de CPU mostra o tempo indo para rede (leitura/escrita de socket,
  parse de HTTP e de JSON), não para o log em disco (~9% do tempo).
- **`fsync=always`** custa caro como em qualquer broker: ~5 mil msg/s uma a uma
  e ~86 mil em lote. Mensagens grandes em lote ficam limitadas pela escrita em
  disco (~100–120 MiB/s neste SSD), com p99 alto.
- Até ~10 mil mensagens por segundo sobra folga num nó modesto em qualquer
  modo. Acima disso, publique em lote e meça no seu hardware.
