import { Fragment, useEffect, useState } from "react";
import { tokenize } from "./ui/highlight";

type Line = {
  kind: "cmd" | "out" | "ok";
  text: string;
};

// Real CLI output: see cmd/tinytunnel (topics.go, produce.go, consume.go).
// "pedido-42" hashes (FNV-1a 32) to partition 0 of 3.
const SCRIPT: Line[] = [
  { kind: "cmd", text: "./bin/tinytunnel serve" },
  { kind: "out", text: 'level=INFO msg="tinytunnel listening" addr=[::]:8080 console=http://localhost:8080' },
  { kind: "cmd", text: "tinytunnel topics create pedidos --partitions 3" },
  { kind: "ok", text: "created pedidos with 3 partitions" },
  { kind: "cmd", text: "tinytunnel produce pedidos '{\"id\":42}' --key pedido-42" },
  { kind: "ok", text: "partition=0 offset=0" },
  { kind: "cmd", text: "tinytunnel consume pedidos --group billing --once" },
  { kind: "out", text: '0\t0\tpedido-42\t{"id":42}' },
];

const TYPE_MS = 22;
const LINE_PAUSE_MS = 320;
const LOOP_PAUSE_MS = 5200;

function usePrefersReducedMotion() {
  const [reduced, setReduced] = useState(false);
  useEffect(() => {
    const mq = window.matchMedia("(prefers-reduced-motion: reduce)");
    const update = () => setReduced(mq.matches);
    update();
    mq.addEventListener("change", update);
    return () => mq.removeEventListener("change", update);
  }, []);
  return reduced;
}

/** key=value output: keys dimmed, values bright. */
function OutText({ text }: { text: string }) {
  const parts = text.split(/(\b[a-z]+=)/);
  return (
    <>
      {parts.map((part, i) =>
        /^[a-z]+=$/.test(part) ? (
          <span key={i} className="hl-comment">
            {part}
          </span>
        ) : (
          <Fragment key={i}>{part}</Fragment>
        ),
      )}
    </>
  );
}

function CmdText({ text }: { text: string }) {
  return (
    <>
      {tokenize(text, "shell").map((token, i) =>
        token.kind === "plain" ? (
          <Fragment key={i}>{token.text}</Fragment>
        ) : (
          <span key={i} className={`hl-${token.kind}`}>
            {token.text}
          </span>
        ),
      )}
    </>
  );
}

export default function HeroTerminal() {
  const reduced = usePrefersReducedMotion();
  const [line, setLine] = useState(0);
  const [chars, setChars] = useState(0);

  useEffect(() => {
    if (reduced) return;
    const current = SCRIPT[line];
    let id: number;
    if (!current) {
      id = window.setTimeout(() => {
        setLine(0);
        setChars(0);
      }, LOOP_PAUSE_MS);
    } else if (current.kind === "cmd" && chars < current.text.length) {
      id = window.setTimeout(() => setChars((c) => c + 1), TYPE_MS);
    } else {
      id = window.setTimeout(() => {
        setLine((l) => l + 1);
        setChars(0);
      }, LINE_PAUSE_MS);
    }
    return () => window.clearTimeout(id);
  }, [line, chars, reduced]);

  const shown = reduced ? SCRIPT.length : line;

  return (
    <div className="hero-term panel">
      <div className="win-bar">
        <span className="win-title">tinytunnel · sessão de exemplo</span>
        <span className="win-meta">bash</span>
      </div>
      <div className="term-body" aria-hidden="true">
        <pre className="term-pre">
          {SCRIPT.map((entry, i) => {
            // Lines not reached yet stay in the layout, invisible, so the
            // window has its final height from the first frame.
            const state = i < shown ? "done" : i === shown ? "typing" : "hidden";
            const text = state === "typing" && entry.kind === "cmd" ? entry.text.slice(0, chars) : entry.text;
            const visible = state !== "hidden" && !(state === "typing" && entry.kind !== "cmd");
            return (
              <span key={i} className={`term-line term-${entry.kind}${visible ? "" : " is-hidden"}`}>
                {entry.kind === "cmd" ? <span className="hl-prompt">$</span> : null}
                {entry.kind === "cmd" ? <CmdText text={text} /> : entry.kind === "ok" ? text : <OutText text={text} />}
                {state === "typing" && entry.kind === "cmd" ? <span className="term-caret" /> : null}
              </span>
            );
          })}
        </pre>
      </div>
      <div className="term-foot">
        <span className="term-status">
          <span className="live-dot" aria-hidden="true" />
          broker em execução
        </span>
        <span className="term-api">HTTP/JSON :8080</span>
      </div>
      <p className="sr-only">
        Sessão de exemplo: subir o broker, criar o tópico pedidos com 3 partições, publicar uma
        mensagem com a chave pedido-42, que cai na partição 0, e consumir pelo grupo billing.
      </p>
    </div>
  );
}
