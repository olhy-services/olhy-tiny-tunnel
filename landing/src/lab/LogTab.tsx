import { useCallback, useEffect, useRef, useState } from "react";
import { PARTITIONS, hex32, fnv1a32, partitionForKey, TOPIC } from "./shared";

type SimMessage = {
  partition: number;
  offset: number;
  key: string;
  value: string;
};

const PRESET_KEYS = [
  "pedido-43",
  "pagamento-9",
  "webhook-abc",
  "pedido-44",
  "pagamento-10",
  "webhook-def",
  "pedido-45",
  "pagamento-11",
];

type PublishResponse = {
  partition: number;
  offset: number;
  hash: number;
  key: string;
};

export default function LogTab() {
  const [lanes, setLanes] = useState<SimMessage[][]>([[], [], []]);
  const lanesRef = useRef<SimMessage[][]>([[], [], []]);
  const [keyInput, setKeyInput] = useState("pedido-42");
  const [auto, setAuto] = useState(false);
  const [response, setResponse] = useState<PublishResponse | null>(null);
  const autoIndex = useRef(0);
  const seq = useRef(0);

  const publish = useCallback((rawKey: string) => {
    const key = rawKey.trim();
    if (!key) return;
    const partition = partitionForKey(key, PARTITIONS);
    const hash = fnv1a32(key);
    const current = lanesRef.current;
    const offset = current[partition].length;
    const next = current.map((lane, p) =>
      p === partition
        ? [...lane, { partition, offset, key, value: JSON.stringify({ seq: ++seq.current }) }]
        : lane,
    );
    lanesRef.current = next;
    setLanes(next);
    setResponse({ partition, offset, hash, key });
  }, []);

  useEffect(() => {
    if (!auto) return;
    const id = window.setInterval(() => {
      const key = PRESET_KEYS[autoIndex.current % PRESET_KEYS.length];
      autoIndex.current += 1;
      publish(key);
    }, 1400);
    return () => window.clearInterval(id);
  }, [auto, publish]);

  useEffect(() => {
    const reduce = window.matchMedia("(prefers-reduced-motion: reduce)");
    if (reduce.matches) setAuto(false);
  }, []);

  return (
    <div className="lab-log">
      <div className="lab-controls panel">
        <div className="lab-controls-head">
          <span className="lab-panel-title">Publicar em {TOPIC}</span>
          <span className="mono-tag">POST /v1/topics/{TOPIC}/messages</span>
        </div>
        <div className="lab-form-row">
          <label className="lab-field">
            <span>chave</span>
            <input
              value={keyInput}
              onChange={(e) => setKeyInput(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") publish(keyInput);
              }}
              spellCheck={false}
              autoComplete="off"
              aria-label="Chave da mensagem"
            />
          </label>
          <button type="button" className="btn btn-primary btn-sm" onClick={() => publish(keyInput)}>
            Publicar
          </button>
          <button
            type="button"
            className="btn btn-ghost btn-sm"
            onClick={() => setAuto((v) => !v)}
            aria-pressed={auto}
          >
            {auto ? "Parar fluxo" : "Fluxo contínuo"}
          </button>
        </div>
        <div className="lab-formula" aria-live="polite">
          {response ? (
            <>
              <div className="formula-line">
                <span className="formula-var">fnv1a32</span>(<span className="formula-str">"{response.key}"</span>) ={" "}
                <span className="formula-num">{hex32(response.hash)}</span>
              </div>
              <div className="formula-line">
                <span className="formula-num">{hex32(response.hash)}</span> % {PARTITIONS} ={" "}
                <span className="formula-hit">partição {response.partition}</span>
              </div>
              <pre className="lab-json">
                <code>
                  {JSON.stringify(
                    { published: [{ partition: response.partition, offset: response.offset, deduped: false }] },
                    null,
                    2,
                  )}
                </code>
              </pre>
            </>
          ) : (
            <p className="lab-hint">
              A partição sai do hash FNV-1a 32 da chave, módulo o número de partições. Sem chave,
              o broker usa round-robin.
            </p>
          )}
        </div>
      </div>

      <div className="lab-lanes" aria-live="polite">
        {lanes.map((lane, p) => (
          <div key={p} className="lane panel">
            <div className="lane-head">
              <span className="lane-id">p{p}</span>
              <span className="lane-count">
                {lane.length} registro{lane.length === 1 ? "" : "s"}
              </span>
              <span className="lane-next">próximo offset: {lane.length}</span>
            </div>
            <div className="lane-body">
              {lane.length === 0 ? (
                <div className="lane-empty">log vazio</div>
              ) : (
                lane.slice(-5).map((msg) => (
                  <div key={`${p}-${msg.offset}`} className="lane-msg">
                    <span className="lane-off">offset {String(msg.offset).padStart(3, "0")}</span>
                    <span className="lane-key">{msg.key}</span>
                    <span className="lane-val">{msg.value}</span>
                  </div>
                ))
              )}
              {lane.length > 5 ? (
                <div className="lane-more">+ {lane.length - 5} registros anteriores no segmento</div>
              ) : null}
            </div>
          </div>
        ))}
      </div>

      <div className="lab-foot">
        <span className="lab-foot-item">segmento ativo gravado com CRC32-C</span>
        <span className="lab-foot-item">fsync por intervalo (padrão 100 ms)</span>
        <span className="lab-foot-item lab-foot-right">simulação · algoritmo real do broker</span>
      </div>
    </div>
  );
}
