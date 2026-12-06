# 0004 — Chaves de API com papéis e hash em repouso

- Status: aceito
- Data: 2026-12-05
- Decisores: Thulio Xavier

## Contexto

O broker expõe operações destrutivas (apagar tópico, resetar grupo, criar chave).
Precisa de autenticação desde cedo, mas sem obrigar o operador a montar um provedor
de identidade para subir uma instância local.

Senhas, OAuth e mTLS são opções, mas cada uma adiciona um componente externo ou
uma cerimônia de configuração que atrapalha o primeiro uso.

## Decisão

- Autenticação por **chave de API** em `Authorization: Bearer` ou `X-API-Key`.
- Papéis lineares: `read` < `write` < `admin`.
- Chaves de ambiente via `TINYTUNNEL_API_KEYS=token:role,...`.
- Chaves dinâmicas criadas pela API, com 32 bytes aleatórios, prefixo `tt_`,
  persistidas apenas como SHA-256 em `api-keys.json` (modo `0600`).
- Token em texto puro é exibido uma única vez na criação.
- Comparação em tempo constante para tokens e hashes.
- Sem chaves configuradas, a autenticação é desligada e o broker roda aberto,
  com warning no log.
- Falhas de autenticação são limitadas por IP.

## Alternativas consideradas

- **Sem autenticação**: reduziria escopo, mas o console e as operações destrutivas
  ficariam expostos sem nenhuma barreira.
- **OIDC/OAuth2**: padrão para times grandes, exige provedor, descoberta e fluxo de
  navegador. Pode virar ADR futura.
- **mTLS**: forte, mas operacionalmente pesado para o primeiro uso e para clientes
  que só querem publicar uma mensagem.
- **JWT assinado**: permitiria claims ricos, mas exigiria gestão de chave de
  assinatura e revogação; chave opaca com lookup é mais simples e revogável.

## Consequências

- Positivo: integração em uma linha; revogação imediata de chave dinâmica.
- Positivo: vazamento de `api-keys.json` não entrega tokens em texto puro.
- Negativo: sem rotação automática, expiração ou escopo por tópico.
- Negativo: rodar aberto por padrão é um risco se o operador ignorar o warning.
  A documentação e o log tratam isso explicitamente.
- Negativo: chave de ambiente não é revogável pela API, só reiniciando o processo.
