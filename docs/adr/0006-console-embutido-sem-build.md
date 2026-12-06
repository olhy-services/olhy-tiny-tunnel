# 0006 — Console embutido sem etapa de build

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

Um broker sem interface obriga o operador a instalar uma ferramenta separada só
para criar um tópico ou olhar o lag. Ao mesmo tempo, um console React/Vite adiciona
Node, lockfile, bundler e um segundo artefato para versionar e publicar.

O requisito é: o binário do broker já entrega o console, sem depender de nada em
tempo de execução.

## Decisão

- O console vive em `internal/web/dist` e é embutido com `go:embed`.
- HTML, CSS e JavaScript puro, sem framework, sem bundler e sem CDN.
- O console consome a mesma API pública `/v1`; não existe endpoint privilegiado.
- Atualização é por polling curto (3–5 s). Sem SSE e sem WebSocket no painel.
- O token fica em `localStorage` (`tt.token`); respostas `401` levam à tela de login.
- Dados sempre vêm da API; quando não há amostra, o console mostra estado vazio em
  vez de número fictício.
- Design usa tokens em CSS, uma cor de destaque, tipografia legível e contraste
  adequado. Sem gradiente, glow ou emoji decorativo.

## Alternativas consideradas

- **SPA React com build**: melhor ergonomia para telas complexas, mas cria um
  pipeline Node e um artefato extra que precisa ser gerado antes de compilar o Go.
- **Servir um console separado**: permitiria evolução independente, mas quebra a
  promessa de "um binário".
- **TUI no terminal**: ótima para operadores experientes, ruim para descoberta e
  para ações com formulário.
- **Grafana/ferramenta externa**: resolve métricas, não resolve criação de tópico,
  leitura de mensagens e gestão de chaves.

## Consequências

- Positivo: `go build` produz o broker e o console juntos.
- Positivo: nada para instalar no servidor ou no cliente.
- Positivo: a API pública é exercitada pelo console, o que revela lacunas cedo.
- Negativo: telas ricas exigem mais código manual do que com framework.
- Negativo: polling contínuo gera requisições mesmo ocioso; o intervalo é curto o
  bastante para operação e longo o bastante para não dominar o tráfego.
- Negativo: sem componentização formal, disciplina de CSS é necessária para não
  virar uma folha de estilo sem padrão.
