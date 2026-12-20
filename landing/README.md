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

O site publicado fica em **https://tiny-tunnel.olhy.com.br** (rota `custom_domain`
em `wrangler.jsonc`). O deploy contínuo é o Workers Builds da Cloudflare ligado a
este repositório: diretório raiz `landing`, build `pnpm build`, deploy
`npx wrangler deploy`, a cada push no `main`. A fonte (Geist e Geist Mono) é empacotada pelo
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
- **Cenas em pixel art (`src/pixel`)**: a página é uma escavação. O herói é a
  superfície à noite, a faixa logo abaixo mostra as três partições como túneis
  (o tatu empurra mensagens em `p0`, os consumidores acendem a cada ack) e cada
  seção é uma fase mais funda — toca, camadas, rocha, aquífero, cristais, mina —
  até a saída ao nascer do sol. São ilustração, não dados: os contadores só
  marcam o ritmo da animação. Com `prefers-reduced-motion` cada cena vira um
  quadro parado; fora da tela ou com a aba oculta, o desenho pausa.

## Estrutura

| Arquivo | Conteúdo |
|---|---|
| `src/App.tsx` | composição das seções e textos |
| `src/HeroTerminal.tsx` | animação de digitação da sessão de exemplo |
| `src/ui/` | `Code` e o destacador (`highlight.ts`) usados em todos os blocos de código: shell com prompt `$` não selecionável, Go, TypeScript e respostas HTTP/JSON |
| `src/pixel/` | pixel art em canvas: motor (`engine.ts`, `PixelCanvas.tsx`), sprites do tatu-bola e dos envelopes, cenas e o medidor de fase do header |
| `src/BrokerLab.tsx` + `src/lab/` | simulador interativo em quatro modos |
| `src/ApiExplorer.tsx` | exemplos reais de requisição/resposta |
| `src/SdkTabs.tsx` | exemplos de Go, Node.js e CLI |
| `src/ArchitectureDiagram.tsx` | diagrama das camadas e pacotes |
