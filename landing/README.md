# Landing page do Olhy Tiny Tunnel

Site estático (Vite + React + TypeScript) para publicar a página de apresentação do
broker. Não faz parte do binário nem do console embutido em `internal/web`.

## Rodar localmente

```bash
cd landing
pnpm install
pnpm dev        # http://localhost:3010
```

## Build

```bash
pnpm build      # gera dist/
pnpm preview    # serve o dist localmente
pnpm lint       # tsc --noEmit
```

## Publicar

O projeto está configurado para Cloudflare Workers Assets (`wrangler.jsonc`) com o
nome `olhy-tiny-tunnel-lp`. O deploy usa `wrangler` e requer Node.js 22.19 ou mais
recente.

```bash
pnpm deploy:dry-run   # valida o build e o bundle sem publicar
pnpm deploy           # publica com wrangler
```

Para usar um domínio próprio, descomente e ajuste o bloco `routes` em
`wrangler.jsonc` antes do deploy. A fonte (Geist e Geist Mono) é empacotada pelo
`@fontsource-variable`, sem requisição a terceiros em runtime.

## O que é real e o que é simulação

- **Conteúdo factual**: arquitetura, pacotes, rotas, flags e trechos de API/SDK
  vêm do [README](../README.md), de [`docs/API.md`](../docs/API.md) e de
  [`docs/adr`](../docs/adr).
- **Simulador (`src/lab`)**: roda no navegador e replica as regras do broker —
  FNV-1a 32 para partição, assignment `partição % nº de membros`, ack/nack/extend
  com visibility timeout, dedupe por `msg_id` com janela de 2 min e o protocolo de
  drenagem WebSocket. Os dados são de exemplo e a interface marca isso como
  "simulação interativa · dados de exemplo".
- **Sessão de terminal do herói**: exemplo ilustrativo do CLI, marcado como tal.

## Estrutura

| Arquivo | Conteúdo |
|---|---|
| `src/App.tsx` | composição das seções e textos |
| `src/HeroTerminal.tsx` | animação de digitação da sessão de exemplo |
| `src/Armadillo.tsx` | ilustração do tatu-bola empurrando os envelopes |
| `src/BrokerLab.tsx` + `src/lab/` | simulador interativo em quatro modos |
| `src/ApiExplorer.tsx` | exemplos reais de requisição/resposta |
| `src/SdkTabs.tsx` | exemplos de Go, Node.js e CLI |
| `src/ArchitectureDiagram.tsx` | diagrama das camadas e pacotes |
