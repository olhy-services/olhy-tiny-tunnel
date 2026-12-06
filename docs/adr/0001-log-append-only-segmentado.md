# 0001 — Log append-only segmentado como motor de armazenamento

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

O broker precisa persistir mensagens por partição, sobreviver a reinícios e a
quedas no meio de uma escrita, e permitir leitura por offset sem varrer o arquivo
inteiro. Também precisa remover dados antigos sem parar a escrita.

Um único arquivo crescente por partição simplifica a escrita, mas torna retenção,
backup e recuperação caros. Um banco embutido (SQLite, BoltDB) resolveria
transações, porém adiciona um formato opaco e uma dependência que não queremos no
caminho crítico.

## Decisão

Cada partição é um diretório com segmentos imutáveis de tamanho limitado:

- segmento ativo recebe appends; ao atingir `segment_bytes`, um novo é aberto;
- cada registro tem cabeçalho fixo de 32 bytes (offset, timestamp em ms, tamanhos
  de chave, valor e headers, e CRC32-C);
- um índice esparso `.index` grava uma entrada a cada 4 KiB, mapeando offset para
  posição física;
- na abertura, o segmento é validado a partir da última entrada indexada; cauda
  parcial é truncada e o índice é ajustado;
- retenção remove segmentos inteiros por tempo ou por tamanho, nunca o ativo;
- `fsync` é configurável (`always`, `interval`, `never`).

## Alternativas consideradas

- **SQLite/BoltDB**: transações prontas, mas formato fechado, concorrência e
  vacuum com comportamento difícil de explicar, e uma dependência a mais.
- **Um arquivo por partição**: simples, mas retenção exigiria reescrita e a
  recuperação de cauda ficaria mais frágil.
- **Commit log com mmap**: bom throughput, mas o ciclo de vida de memória mapeada
  e o comportamento em disco cheio são armadilhas para um projeto pequeno.

## Consequências

- Positivo: retenção, backup e recuperação são operações de arquivo comuns.
- Positivo: o formato é auditável e testável sem serviço externo.
- Negativo: não há compactação por chave; retenção é apenas temporal/por tamanho.
- Negativo: qualquer evolução do formato exige migração e teste de recuperação.
- Negativo: escritas concorrentes na mesma partição serializam no lock do log.
