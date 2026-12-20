import { Fragment, useMemo } from "react";
import { isCommandLine, tokenize, type Lang } from "./highlight";

type Props = {
  source: string;
  lang: Lang;
};

/**
 * Highlighted code. In shell snippets every command line gets a "$" prompt that
 * is not selectable, so copying by hand gives clean commands.
 */
export default function Code({ source, lang }: Props) {
  const lines = useMemo(() => {
    const raw = source.split("\n");
    return raw.map((line, i) => ({
      prompt: lang === "shell" && isCommandLine(line, raw[i - 1]),
      tokens: tokenize(line, lang),
    }));
  }, [source, lang]);

  return (
    <code className="hl">
      {lines.map((line, i) => (
        <Fragment key={i}>
          <span className={line.prompt ? "hl-line hl-cmd" : "hl-line"}>
            {line.prompt ? (
              <span className="hl-prompt" aria-hidden="true">
                $
              </span>
            ) : null}
            {line.tokens.map((token, k) =>
              token.kind === "plain" ? (
                <Fragment key={k}>{token.text}</Fragment>
              ) : (
                <span key={k} className={`hl-${token.kind}`}>
                  {token.text}
                </span>
              ),
            )}
          </span>
          {i < lines.length - 1 ? "\n" : null}
        </Fragment>
      ))}
    </code>
  );
}
