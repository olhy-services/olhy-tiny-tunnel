# Contribuindo

Obrigado pelo interesse. Este documento descreve o fluxo de contribuição, os
padrões de código e o que esperar da revisão.

## Antes de começar

- Leia o [README](README.md) e a [referência da API](docs/API.md).
- Para mudanças de arquitetura, abra uma issue ou discussion **antes** do código.
  Decisões que alteram o contrato (protocolo, formato em disco, semântica de
  entrega, autenticação) precisam de um ADR em `docs/adr/`.
- Para bugs, inclua versão/commit, configuração, passos de reprodução e o
  comportamento esperado.

## Ambiente

Requisitos: Go 1.22+ e, opcionalmente, Docker.

```bash
git clone https://github.com/olhy-services/olhy-tiny-tunnel.git
cd olhy-tiny-tunnel
make build
make test
```

## Fluxo

1. Faça um fork e crie um branch a partir de `main`:
   `feat/descricao-curta`, `fix/descricao-curta` ou `docs/descricao-curta`.
2. Escreva o código e os testes na mesma mudança.
3. Rode `make lint`, `make test` e `make test-race`.
4. Abra o pull request usando o template, explicando o problema, a solução e o
   que foi testado.
5. Responda à revisão. Mantenha o branch atualizado com `main`.

Commits seguem [Conventional Commits](https://www.conventionalcommits.org/):
`feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `build:`, `ci:`, `chore:`.
Assunto no imperativo e curto; corpo quando o "porquê" não é óbvio.

## Padrões de código

- **Go idiomático**: `gofmt`, nomes curtos, erros com contexto (`fmt.Errorf` com
  `%w`), interfaces pequenas e no ponto de uso.
- **Sem dependências novas** sem discussão prévia. Hoje o único requisito externo
  é `github.com/gorilla/websocket`.
- **Erros**: envolva com `%w` e deixe o chamador decidir. Não logue e retorne o
  mesmo erro no mesmo nível.
- **Concorrência**: documente a ordem de locks ao introduzir um novo. O broker
  usa `broker map → topic → log` e `group → topic(DLQ) → log`; mudanças nessa
  ordem precisam de justificativa.
- **Compatibilidade de dados**: o logstore é o coração do projeto. Mudanças no
  formato de registro, índice ou recuperação exigem teste de migração/recovery e
  um ADR.
- **Segurança**: valide toda entrada externa, nunca interpole dados em caminho de
  arquivo sem validação, compare segredos em tempo constante e não coloque token
  em log.
- **Console**: HTML/CSS/JS puro, sem build step e sem dependência de CDN. Siga os
  tokens existentes em `internal/web/dist/styles.css`, mantenha contraste e
  estados de foco visíveis, e não introduza dados fictícios.
- **Testes**: prefira testes de integração no nível da API, como os existentes em
  `internal/api/api_test.go`, quando o comportamento cruza broker e HTTP. Testes
  unitários são bem-vindos para lógica pura.

## Checklist do pull request

- [ ] O comportamento novo tem teste que falha sem a mudança.
- [ ] `make lint` passa (gofmt + go vet).
- [ ] `make test` e `make test-race` passam.
- [ ] A documentação foi atualizada (`README`, `docs/API.md` ou ADR).
- [ ] Não há segredo, token real, `.env` ou dado de cliente no diff.
- [ ] O console, se alterado, foi testado em tela estreita e com teclado.

## Revisão

A revisão olha primeiro para correção (incluindo concorrência e recuperação de
dados), depois segurança, depois legibilidade. Comentários de estilo não bloqueiam
o merge quando o restante está correto.

## Código de conduta

Ao participar, você concorda com o [Código de Conduta](CODE_OF_CONDUCT.md).

## Licença

Toda contribuição é licenciada sob MIT, conforme o [LICENSE](LICENSE). Ao abrir um
pull request você confirma que tem o direito de contribuir com o código enviado.
