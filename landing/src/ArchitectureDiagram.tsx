const COLUMNS = [
  {
    title: "Clientes",
    pkg: "cmd/tinytunnel · pkg/client · sdk/nodejs",
    items: ["curl / qualquer HTTP", "CLI tinytunnel", "SDK Go (HTTP + WS)", "SDK Node.js/TypeScript"],
  },
  {
    title: "Superfície",
    pkg: "internal/api",
    items: ["rotas /v1 HTTP/JSON", "WebSocket /v1/ws", "auth · CORS · headers", "envelopes de erro", "handlers e validação"],
  },
  {
    title: "Núcleo",
    pkg: "internal/broker",
    items: ["tópicos e partições", "consumer groups e offsets", "ack · nack · extend", "DLQ por tópico", "dedupe por msg_id", "métricas"],
  },
  {
    title: "Armazenamento",
    pkg: "internal/logstore",
    items: ["log append-only por partição", "segmentos .log + .index", "CRC32-C e recuperação", "retenção por tempo/tamanho", "offsets.jsonl"],
  },
];

export default function ArchitectureDiagram() {
  return (
    <figure className="arch" aria-label="Arquitetura em camadas: clientes falam com a superfície HTTP e WebSocket em internal/api, que usa o núcleo em internal/broker e o armazenamento em internal/logstore">
      <div className="arch-flow">
        {COLUMNS.map((col, i) => (
          <div key={col.title} className="arch-cell-wrap">
            <div className="arch-cell panel">
              <span className="arch-step">0{i + 1}</span>
              <h3 className="arch-title">{col.title}</h3>
              <span className="arch-pkg">{col.pkg}</span>
              <ul className="arch-list">
                {col.items.map((item) => (
                  <li key={item}>{item}</li>
                ))}
              </ul>
            </div>
            {i < COLUMNS.length - 1 ? (
              <span className="arch-arrow" aria-hidden="true">
                <svg viewBox="0 0 28 12" width="28" height="12" fill="none">
                  <path d="M0 6h24M19 1l6 5-6 5" stroke="currentColor" strokeWidth="1.3" strokeLinecap="round" strokeLinejoin="round" />
                </svg>
              </span>
            ) : null}
          </div>
        ))}
      </div>

      <div className="arch-cross panel">
        <span className="arch-cross-label">atravessam todas as camadas</span>
        <div className="arch-cross-items">
          <span><code>internal/auth</code> chaves de API e papéis</span>
          <span><code>internal/audit</code> diário de ações administrativas</span>
          <span><code>internal/telemetry</code> taxas, latência e disco</span>
          <span><code>internal/web</code> console embutido via go:embed</span>
        </div>
      </div>
    </figure>
  );
}
