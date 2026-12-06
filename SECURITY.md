# Security Policy

## Versões suportadas

O projeto está em desenvolvimento inicial e ainda não publicou uma versão
estável. Enquanto isso, apenas a branch `main` recebe correções.

| Versão | Suporte |
|---|---|
| `main` | sim |
| `0.x` pré-release | melhor esforço |
| branches antigas e tags de arquivo | não |

## Como reportar uma vulnerabilidade

Não abra issue pública para vulnerabilidades. Use o canal privado do GitHub:

1. Acesse a aba **Security** do repositório.
2. Clique em **Report a vulnerability**.
3. Descreva o problema, o impacto e, se possível, um passo a passo de reprodução.

Alternativa: envie e-mail para `security@olhy.com.br` com o assunto
`olhy-tiny-tunnel: vulnerabilidade`.

Inclua, quando possível:

- versão ou commit afetado;
- configuração relevante (autenticação ligada/desligada, TLS, proxy);
- requisição ou sequência mínima que reproduz o problema;
- impacto observado (vazamento, negação de serviço, execução, etc.).

Você recebe uma confirmação de recebimento. O prazo de correção depende da
gravidade e da disponibilidade da equipe; não há SLA público enquanto o projeto
não tiver versão estável.

## Escopo

Estão no escopo:

- bypass de autenticação ou de papel (`read`/`write`/`admin`);
- leitura ou escrita fora do diretório de dados;
- execução de código, injeção e corrupção de memória;
- negação de serviço por entrada malformada;
- exposição de token, hash ou segredo em logs, console ou API.

Não estão no escopo:

- broker rodando aberto porque `TINYTUNNEL_API_KEYS` não foi configurado
  (comportamento documentado e avisado no log);
- ausência de recursos que o projeto declara não ter (cluster, TLS mútuo,
  exactly-once, quotas);
- ataques que dependem de acesso físico ao servidor ou ao diretório de dados.

## Boas práticas de implantação

- Configure `TINYTUNNEL_API_KEYS` (ou crie chaves `admin` pelo console) antes de
  expor a porta.
- Use TLS (`TINYTUNNEL_TLS_CERT`/`TINYTUNNEL_TLS_KEY`) ou termine TLS em um proxy
  confiável.
- Só ative `TINYTUNNEL_TRUSTED_PROXY` atrás de um proxy que você controla.
- Restrinja `TINYTUNNEL_CORS_ORIGINS` ao necessário.
- Rode o processo com um usuário sem privilégios e um `--data-dir` dedicado.
- Faça backup do diretório de dados e monitore o espaço em disco.
