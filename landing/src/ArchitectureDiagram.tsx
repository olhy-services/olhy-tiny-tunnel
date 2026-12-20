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
              <span className="arch-step">camada 0{i + 1}</span>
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
                <svg viewBox="0 0 7 5" width="28" height="20" shapeRendering="crispEdges">
                  <path d="M0 2h5v1H0zM3 0h1v1H3zM4 1h1v1H4zM5 2h1v1H5zM4 3h1v1H4zM3 4h1v1H3z" fill="currentColor" />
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
