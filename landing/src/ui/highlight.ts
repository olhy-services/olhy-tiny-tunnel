// Small lexer for the snippets on the page: shell, Go, TypeScript and raw
// HTTP/JSON/Prometheus responses. It colours, it does not parse.

export type Lang = "shell" | "go" | "ts" | "http";

export type TokenKind =
  | "plain"
  | "comment"
  | "string"
  | "key"
  | "number"
  | "keyword"
  | "flag"
  | "var"
  | "bin"
  | "status"
  | "fn"
  | "punct"
  | "url";

export type Token = { kind: TokenKind; text: string };

type Rule = { kind: TokenKind; re: RegExp; when?: (prev: string) => boolean };

const atWordStart = (prev: string) => prev === "" || /\s/.test(prev);

const KEYWORDS: Record<Lang, RegExp | null> = {
  go: /(?:func|return|if|else|for|range|defer|var|const|type|struct|nil|true|false|continue|break|err|ctx|go|import|package)\b/y,
  ts: /(?:const|let|await|async|import|from|new|return|if|for|of|true|false|null|function|try|catch|throw)\b/y,
  shell: null,
  http: null,
};

const BINS = /(?:curl|git|cd|make|docker|go|pnpm|npm|tinytunnel|\.\/bin\/tinytunnel)(?=\s|$)/y;

function rulesFor(lang: Lang): Rule[] {
  const comment =
    lang === "go" || lang === "ts"
      ? { kind: "comment" as const, re: /\/\/[^\n]*/y }
      : { kind: "comment" as const, re: /#[^\n]*/y, when: atWordStart };
  const rules: Rule[] = [
    comment,
    { kind: "status", re: /HTTP\/1\.1 \d{3}[^\n]*/y },
    { kind: "string", re: lang === "shell" ? /'[^']*'|"(?:[^"\\]|\\.)*"/y : /"(?:[^"\\\n]|\\.)*"|`[^`]*`|'(?:[^'\\\n]|\\.)*'/y },
    { kind: "url", re: /https?:\/\/[^\s'"`]+/y },
    { kind: "var", re: /\$[A-Za-z_][\w]*|[A-Z][A-Z0-9_]{2,}(?==)/y },
    { kind: "flag", re: /--?[a-zA-Z][\w-]*/y, when: atWordStart },
    { kind: "number", re: /\d+(?:\.\d+)?(?![\w-])/y, when: (prev) => !/[\w.$-]/.test(prev) },
  ];
  const keywords = KEYWORDS[lang];
  if (keywords) rules.push({ kind: "keyword", re: keywords, when: (prev) => !/[\w.]/.test(prev) });
  if (lang === "shell") rules.push({ kind: "bin", re: BINS, when: (prev) => prev === "" || prev === "\n" || prev === "|" || prev === " " });
  if (lang === "go" || lang === "ts") rules.push({ kind: "fn", re: /[A-Za-z_]\w*(?=\()/y });
  if (lang === "http") rules.push({ kind: "fn", re: /^[a-z_][\w]*(?= \d)/my });
  return rules;
}

export function tokenize(source: string, lang: Lang): Token[] {
  const rules = rulesFor(lang);
  const out: Token[] = [];
  let plain = "";
  let i = 0;
  const flush = () => {
    if (plain) out.push({ kind: "plain", text: plain });
    plain = "";
  };
  while (i < source.length) {
    const prev = i > 0 ? source[i - 1] : "";
    let matched = false;
    for (const rule of rules) {
      if (rule.when && !rule.when(prev)) continue;
      rule.re.lastIndex = i;
      const m = rule.re.exec(source);
      if (!m || m[0].length === 0) continue;
      flush();
      let kind = rule.kind;
      // A JSON/Go key is a string followed by a colon.
      if (kind === "string" && /^\s*:/.test(source.slice(i + m[0].length, i + m[0].length + 4))) kind = "key";
      out.push({ kind, text: m[0] });
      i += m[0].length;
      matched = true;
      break;
    }
    if (!matched) {
      plain += source[i];
      i += 1;
    }
  }
  flush();
  return out;
}

/** Lines that start a shell command get a prompt; continuations and output do not. */
export function isCommandLine(line: string, previous: string | undefined): boolean {
  if (previous !== undefined && /\\\s*$/.test(previous)) return false;
  return /^(?:[A-Z][A-Z0-9_]*=\S+\s+)*(?:curl|git|cd|make|docker|go|pnpm|npm|tinytunnel|\.\/bin\/tinytunnel)\b/.test(line);
}
