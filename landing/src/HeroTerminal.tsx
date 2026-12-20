import { useEffect, useRef, useState } from "react";

type Line = {
  kind: "cmd" | "out" | "ok";
  text: string;
};

const SCRIPT: Line[] = [
  { kind: "cmd", text: "./bin/tinytunnel serve" },
  {
    kind: "out",
    text: 'level=INFO msg="tinytunnel listening" addr=[::]:8080 console=http://localhost:8080 fsync=interval',
  },
  { kind: "cmd", text: "tinytunnel topics create pedidos --partitions 3" },
  { kind: "ok", text: "created pedidos with 3 partitions" },
  { kind: "cmd", text: 'tinytunnel produce pedidos \'{"id":42,"status":"criado"}\' --key pedido-42' },
  { kind: "ok", text: "partition=0 offset=0" },
  { kind: "cmd", text: "tinytunnel consume pedidos --group billing --once" },
  { kind: "out", text: '0\t0\tpedido-42\t{"id":42,"status":"criado"}' },
];

const TYPE_MS = 16;
const LINE_PAUSE_MS = 240;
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

export default function HeroTerminal() {
  const reduced = usePrefersReducedMotion();
  const [line, setLine] = useState(0);
  const [chars, setChars] = useState(0);
  const timer = useRef<number | null>(null);

  useEffect(() => {
    if (reduced) return;
    const current = SCRIPT[line];
    if (!current) {
      timer.current = window.setTimeout(() => {
        setLine(0);
        setChars(0);
      }, LOOP_PAUSE_MS);
      return () => {
        if (timer.current) window.clearTimeout(timer.current);
      };
    }
    if (current.kind === "cmd") {
      if (chars < current.text.length) {
        timer.current = window.setTimeout(() => setChars((c) => c + 1), TYPE_MS);
      } else {
        timer.current = window.setTimeout(() => {
          setLine((l) => l + 1);
          setChars(0);
        }, LINE_PAUSE_MS);
      }
    } else {
      timer.current = window.setTimeout(() => {
        setLine((l) => l + 1);
        setChars(0);
      }, LINE_PAUSE_MS);
    }
    return () => {
      if (timer.current) window.clearTimeout(timer.current);
    };
  }, [line, chars, reduced]);

  const visible = reduced
    ? SCRIPT
    : SCRIPT.slice(0, line).concat(
        SCRIPT[line]
          ? [
              {
                ...SCRIPT[line],
                text:
                  SCRIPT[line].kind === "cmd"
                    ? SCRIPT[line].text.slice(0, chars)
                    : SCRIPT[line].text,
              },
            ]
          : [],
      );

  const typing = !reduced && line < SCRIPT.length && SCRIPT[line]?.kind === "cmd" && chars < (SCRIPT[line]?.text.length ?? 0);

  return (
    <div className="hero-term panel">
      <div className="term-bar">
        <span className="term-dots" aria-hidden="true">
          <span />
          <span />
          <span />
        </span>
        <span className="term-title">sessão local · exemplo ilustrativo</span>
      </div>
      <div className="term-body" aria-hidden={!reduced}>
        <pre className="term-pre">
          <code>
            {visible.map((entry, i) => (
              <span key={i} className={`term-line term-${entry.kind}`}>
                {entry.kind === "cmd" ? <span className="term-prompt">$ </span> : null}
                {entry.text}
                {i === visible.length - 1 && typing ? <span className="term-caret">▌</span> : null}
                {!typing && i === visible.length - 1 && visible.length < SCRIPT.length ? null : null}
                {"\n"}
              </span>
            ))}
            {!reduced && line < SCRIPT.length && SCRIPT[line]?.kind !== "cmd" ? (
              <span className="term-caret">▌</span>
            ) : null}
          </code>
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
        mensagem com a chave pedido-42 e consumir pelo grupo billing.
      </p>
    </div>
  );
}
