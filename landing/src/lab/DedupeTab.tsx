import { useCallback, useEffect, useRef, useState } from "react";
import { PARTITIONS, formatSeconds, partitionForKey, TOPIC } from "./shared";

const WINDOW_MS = 120_000;

type DedupeEntry = {
  msgId: string;
  partition: number;
  offset: number;
  expiresAt: number;
  hits: number;
};

type StoredMsg = {
  partition: number;
  offset: number;
  key: string;
  msgId?: string;
  value: string;
};

type LastResult = {
  published: Array<{ partition: number; offset: number; deduped: boolean }>;
};

export default function DedupeTab() {
  const [msgId, setMsgId] = useState("pedido-42-criado");
  const [keyInput, setKeyInput] = useState("pedido-42");
  const [entries, setEntries] = useState<DedupeEntry[]>([]);
  const [stored, setStored] = useState<StoredMsg[]>([]);
  const [dedupedTotal, setDedupedTotal] = useState(0);
  const [writtenTotal, setWrittenTotal] = useState(0);
  const [result, setResult] = useState<LastResult | null>(null);
  const [now, setNow] = useState(() => Date.now());
  const entriesRef = useRef<DedupeEntry[]>([]);
  const storedRef = useRef<StoredMsg[]>([]);
  const offsetsRef = useRef<number[]>([0, 0, 0]);
  const seq = useRef(0);

  const commitEntries = useCallback((next: DedupeEntry[]) => {
    entriesRef.current = next;
    setEntries(next);
  }, []);

  const publish = useCallback(() => {
    const key = keyInput.trim() || "sem-chave";
    const id = msgId.trim();
    const t = Date.now();
    setNow(t);

    // Limpa entradas expiradas antes de decidir.
    const live = entriesRef.current.filter((e) => e.expiresAt > t);
    const existing = id ? live.find((e) => e.msgId === id) : undefined;

    if (existing) {
      const nextEntries = live.map((e) =>
        e.msgId === id ? { ...e, hits: e.hits + 1, expiresAt: e.expiresAt } : e,
      );
      commitEntries(nextEntries);
      setDedupedTotal((v) => v + 1);
      setResult({
        published: [{ partition: existing.partition, offset: existing.offset, deduped: true }],
      });
      return;
    }

    const partition = partitionForKey(key, PARTITIONS);
    const offset = offsetsRef.current[partition];
    offsetsRef.current = offsetsRef.current.map((v, p) => (p === partition ? v + 1 : v));
    seq.current += 1;
    const value = JSON.stringify({ seq: seq.current });
    const msg: StoredMsg = { partition, offset, key, msgId: id || undefined, value };
    storedRef.current = [...storedRef.current, msg];
    setStored(storedRef.current);
    setWrittenTotal((v) => v + 1);

    if (id) {
      commitEntries([...live, { msgId: id, partition, offset, expiresAt: t + WINDOW_MS, hits: 0 }]);
    } else {
      commitEntries(live);
    }
    setResult({
      published: [{ partition, offset, deduped: false }],
    });
  }, [commitEntries, keyInput, msgId]);

  useEffect(() => {
    if (entries.length === 0) return;
    const id = window.setInterval(() => {
      const t = Date.now();
      setNow(t);
      const live = entriesRef.current.filter((e) => e.expiresAt > t);
      if (live.length !== entriesRef.current.length) commitEntries(live);
    }, 500);
    return () => window.clearInterval(id);
  }, [entries.length, commitEntries]);

  function restart() {
    offsetsRef.current = [0, 0, 0];
    seq.current = 0;
    commitEntries([]);
    storedRef.current = [];
    setStored([]);
    setDedupedTotal(0);
    setWrittenTotal(0);
    setResult(null);
    setNow(Date.now());
  }

  return (
    <div className="lab-dedupe">
      <div className="dedupe-grid">
        <div className="lab-controls panel">
          <div className="lab-controls-head">
            <span className="lab-panel-title">Publicar com msg_id em {TOPIC}</span>
            <span className="mono-tag">janela 2 min · em memória</span>
          </div>
          <div className="dedupe-form">
            <label className="lab-field">
              <span>msg_id (opcional)</span>
              <input
                value={msgId}
                onChange={(e) => setMsgId(e.target.value)}
                placeholder="vazio = sem idempotência"
                spellCheck={false}
                autoComplete="off"
              />
            </label>
            <label className="lab-field">
              <span>chave</span>
              <input
                value={keyInput}
                onChange={(e) => setKeyInput(e.target.value)}
                spellCheck={false}
                autoComplete="off"
              />
            </label>
            <div className="dedupe-actions">
              <button type="button" className="btn btn-primary btn-sm" onClick={publish}>
                Publicar
              </button>
              <button type="button" className="btn btn-ghost btn-sm" onClick={restart}>
                Reiniciar broker
              </button>
            </div>
          </div>
          <p className="lab-hint">
            Clique em <strong>Publicar</strong> duas vezes com o mesmo <code className="inline">msg_id</code>: a
            primeira grava, a segunda devolve o offset original com <code className="inline">deduped: true</code>.
            Apague o <code className="inline">msg_id</code> para ver que sem ele toda publicação grava de novo.
          </p>
          {result ? (
            <div className="dedupe-result" aria-live="polite">
              <div className="dedupe-result-head">
                <span className="lab-panel-title">resposta 201</span>
                {result.published[0]?.deduped ? (
                  <span className="badge badge-warn">deduped: true</span>
                ) : (
                  <span className="badge badge-ok">deduped: false</span>
                )}
              </div>
              <pre className="lab-json">
                <code>{JSON.stringify({ published: result.published }, null, 2)}</code>
              </pre>
            </div>
          ) : null}
        </div>

        <div className="dedupe-side">
          <div className="dedupe-metrics">
            <div className="metric-tile panel">
              <span className="metric-label">deduped_total</span>
              <span className="metric-value">{dedupedTotal}</span>
              <span className="metric-note">duplicatas suprimidas</span>
            </div>
            <div className="metric-tile panel">
              <span className="metric-label">gravadas</span>
              <span className="metric-value">{writtenTotal}</span>
              <span className="metric-note">registros no log</span>
            </div>
            <div className="metric-tile panel">
              <span className="metric-label">janela</span>
              <span className="metric-value metric-value-sm">120 s</span>
              <span className="metric-note">reinicia no restart</span>
            </div>
          </div>

          <div className="dedupe-table panel">
            <div className="dedupe-table-head">
              <span className="lab-panel-title">cache de msg_id</span>
              <span className="mono-tag">{entries.length} ativo{entries.length === 1 ? "" : "s"}</span>
            </div>
            {entries.length === 0 ? (
              <p className="lane-empty">nenhum msg_id na janela</p>
            ) : (
              <div className="dedupe-rows">
                {entries.map((entry) => {
                  const remaining = Math.max(0, entry.expiresAt - now);
                  const pct = Math.max(0, Math.min(100, (remaining / WINDOW_MS) * 100));
                  return (
                    <div key={entry.msgId} className="dedupe-row">
                      <div className="dedupe-row-main">
                        <span className="dedupe-id">{entry.msgId}</span>
                        <span className="dedupe-loc">
                          p{entry.partition}/o{entry.offset}
                        </span>
                        <span className="dedupe-hits">{entry.hits} dup.</span>
                      </div>
                      <div className="dedupe-bar" aria-hidden="true">
                        <span style={{ width: `${pct}%` }} />
                      </div>
                      <span className="dedupe-ttl">expira em {formatSeconds(remaining)}</span>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>
      </div>

      <div className="dedupe-log panel">
        <div className="dedupe-table-head">
          <span className="lab-panel-title">log gravado</span>
          <span className="mono-tag">{stored.length} registro{stored.length === 1 ? "" : "s"}</span>
        </div>
        {stored.length === 0 ? (
          <p className="lane-empty">publique algo para ver o log por partição</p>
        ) : (
          <div className="dedupe-log-rows">
            {[...stored].reverse().slice(0, 6).map((m) => (
              <div key={`${m.partition}-${m.offset}`} className="dedupe-log-row">
                <span className="lane-off">p{m.partition} · o{m.offset}</span>
                <span className="lane-key">{m.key}</span>
                <span className="lane-val">{m.value}</span>
                <span className="dedupe-log-id">{m.msgId ?? "sem msg_id"}</span>
              </div>
            ))}
          </div>
        )}
      </div>

      <div className="lab-foot">
        <span className="lab-foot-item">escopo do dedupe: (tópico, msg_id) · header reservado x-msg-id</span>
        <span className="lab-foot-item lab-foot-right">simulação · regras reais do broker</span>
      </div>
    </div>
  );
}
