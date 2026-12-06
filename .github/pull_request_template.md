## O que muda

<!-- Descreva a mudança em uma ou duas frases. -->

## Por quê

<!-- Qual problema isso resolve? Link para a issue, se houver. -->

Closes #

## Como testar

<!-- Passos para reproduzir/validar, comandos e resultado esperado. -->

```bash
make test
```

## Checklist

- [ ] O comportamento novo tem teste que falha sem a mudança.
- [ ] `make lint` passa (gofmt + go vet).
- [ ] `make test` e `make test-race` passam.
- [ ] A documentação foi atualizada (README, `docs/API.md` ou ADR).
- [ ] Não há segredo, token real, `.env` ou dado de cliente no diff.
- [ ] Se o console mudou, foi testado em tela estreita e com teclado.
- [ ] Se o formato em disco ou o protocolo mudou, há um ADR em `docs/adr/`.

## Notas para revisão

<!-- Riscos, decisões de trade-off, o que ficou fora do escopo. -->
