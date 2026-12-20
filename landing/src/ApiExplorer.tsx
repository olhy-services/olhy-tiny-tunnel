import { useMemo, useRef, useState, type KeyboardEvent } from "react";
import CopyButton from "./CopyButton";
import Code from "./ui/Code";

type Endpoint = {
  id: string;
  label: string;
  method: string;
  path: string;
  auth: string;
  request: string;
  response: string;
  notes: string[];
};

const ENDPOINTS: Endpoint[] = [
  {
    id: "publish",
    label: "Publicar",
    method: "POST",
    path: "/v1/topics/pedidos/messages",
    auth: "write",
    request: `curl -X POST http://127.0.0.1:8080/v1/topics/pedidos/messages \\
  -H "Authorization: Bearer $TINYTUNNEL_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{
    "messages": [{
      "msg_id": "pedido-42-criado",
      "key": "pedido-42",
      "value": "{\\"id\\":42,\\"status\\":\\"criado\\"}",
      "headers": [{ "key": "source", "value": "erp" }]
    }]
  }'`,
    response: `HTTP/1.1 201 Created

{
  "published": [
    { "partition": 0, "offset": 0, "deduped": false }
  ]
}`,
    notes: [
      "Lote de 1 a max_batch (padrão 1000). A partição sai da chave (FNV-1a 32), do índice explícito ou de round-robin.",
      "Repetir o mesmo msg_id no mesmo tópico dentro da janela devolve partition/offset originais com deduped: true.",
      "O msg_id é gravado no header reservado x-msg-id; enviá-lo manualmente em headers retorna 400.",
    ],
  },
  {
    id: "consume",
    label: "Consumir",
    method: "POST",
    path: "/v1/topics/pedidos/consume",
    auth: "read",
    request: `curl -X POST http://127.0.0.1:8080/v1/topics/pedidos/consume \\
  -H "Authorization: Bearer $TINYTUNNEL_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{
    "group": "billing",
    "consumer": "worker-1",
    "max_messages": 10,
    "max_wait_ms": 5000
  }'`,
    response: `HTTP/1.1 200 OK

{
  "messages": [
    {
      "topic": "pedidos",
      "partition": 0,
      "offset": 0,
      "timestamp": "2026-12-05T22:00:00Z",
      "key": "pedido-42",
      "value": "{\\"id\\":42,\\"status\\":\\"criado\\"}",
      "headers": [
        { "key": "source", "value": "erp" },
        { "key": "x-msg-id", "value": "pedido-42-criado" }
      ],
      "attempts": 1
    }
  ],
  "partitions": [0, 2],
  "lag": 0
}`,
    notes: [
      "O grupo nasce no primeiro consume. Com 2 consumidores, worker-1 fica com as partições 0 e 2 (partição % 2).",
      "max_wait_ms faz long polling: sem mensagens, a chamada segura até o prazo e responde com lista vazia.",
      "As mensagens ficam in-flight até ack, nack, extend ou o visibility timeout.",
    ],
  },
  {
    id: "ack",
    label: "Confirmar",
    method: "POST",
    path: "/v1/topics/pedidos/groups/billing/ack",
    auth: "read",
    request: `curl -X POST http://127.0.0.1:8080/v1/topics/pedidos/groups/billing/ack \\
  -H "Authorization: Bearer $TINYTUNNEL_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{ "partition": 0, "offsets": [0] }'`,
    response: `HTTP/1.1 200 OK

{
  "partition": 0,
  "committed_offset": 1
}`,
    notes: [
      "committed_offset é o maior offset contíguo confirmado da partição.",
      "nack com requeue: true e delay_ms adia a reentrega; requeue: false manda direto para pedidos.dlq.",
      "extend renova o visibility timeout sem confirmar, para trabalho que demora.",
    ],
  },
  {
    id: "reset",
    label: "Reset por timestamp",
    method: "POST",
    path: "/v1/topics/pedidos/groups/billing/reset",
    auth: "admin",
    request: `curl -X POST http://127.0.0.1:8080/v1/topics/pedidos/groups/billing/reset \\
  -H "Authorization: Bearer $TINYTUNNEL_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{
    "partition": 1,
    "timestamp": "2026-12-05T22:00:00Z"
  }'`,
    response: `HTTP/1.1 200 OK

{
  "name": "billing",
  "topic": "pedidos",
  "members": [],
  "partitions": [
    {
      "partition": 1,
      "committed_offset": 18,
      "delivered_offset": 18,
      "next_offset": 18,
      "inflight": 0,
      "lag": 0
    }
  ],
  "total_lag": 0,
  "inflight": 0,
  "pending_redeliveries": 0
}`,
    notes: [
      "Envie exatamente um de offset (earliest, latest ou N) ou timestamp (RFC3339). Os dois juntos — ou nenhum — retornam 400.",
      "Com timestamp, o grupo assume o primeiro offset gravado a partir daquele horário; se não houver mensagem depois dele, vai para o fim do log.",
      "Sem partition, o reset vale para todas as partições do tópico.",
    ],
  },
  {
    id: "ws",
    label: "WebSocket",
    method: "GET",
    path: "/v1/ws",
    auth: "read",
    request: `# cliente conecta (token também aceito via ?token=)
GET /v1/ws  Upgrade: websocket

→ {"type":"subscribe","topic":"pedidos","group":"billing","consumer":"worker-1","max_messages":10,"wait_ms":5000}`,
    response: `← {"type":"subscribed","topic":"pedidos","group":"billing"}
← {"type":"messages","topic":"pedidos","partitions":[0,2],"lag":3,
   "messages":[{"partition":0,"offset":17,"key":"pedido-42",
                "value":"{\\"id\\":42}","attempts":1}]}
→ {"type":"ack","topic":"pedidos","group":"billing","partition":0,"offsets":[17]}
← {"type":"ack","partition":0,"committed_offset":18}

# no shutdown, antes de fechar:
← {"type":"draining","drain_timeout_ms":5000}`,
    notes: [
      "O servidor manda ping de controle a cada 30 s; sem atividade por 90 s, fecha a conexão.",
      "Durante a drenagem a sessão para de buscar lotes novos, mas continua aceitando ack, nack e extend do que já entregou.",
      "Os SDKs Go e Node.js reconectam sozinhos com backoff e retomam do offset commitado.",
    ],
  },
  {
    id: "ops",
    label: "Operação",
    method: "GET",
    path: "/healthz · /metrics",
    auth: "público · read",
    request: `curl -i http://127.0.0.1:8080/healthz

# durante a drenagem do shutdown
HTTP/1.1 503 Service Unavailable
{"status":"draining","ready":false}`,
    response: `curl -s http://127.0.0.1:8080/metrics \\
  -H "Authorization: Bearer $TINYTUNNEL_TOKEN"

tinytunnel_published_total 120
tinytunnel_consumed_total 100
tinytunnel_deduped_total 3
tinytunnel_ws_connections 2
tinytunnel_stored_bytes 40960`,
    notes: [
      "/healthz é público e devolve 503 quando o processo entra em drenagem, para o load balancer tirar a instância da rota.",
      "/metrics fala o formato Prometheus, com contadores, gauges de WebSocket e histograma de latência HTTP.",
      "Sem chaves configuradas o broker sobe aberto; em produção, TINYTUNNEL_API_KEYS liga os papéis read, write e admin.",
    ],
  },
];

export default function ApiExplorer() {
  const [activeId, setActiveId] = useState("publish");
  const active = ENDPOINTS.find((e) => e.id === activeId) ?? ENDPOINTS[0];
  const refs = useRef<Array<HTMLButtonElement | null>>([]);

  const methodClass = useMemo(() => {
    if (active.method === "POST") return "method-post";
    return "method-get";
  }, [active.method]);

  function onKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (event.key !== "ArrowRight" && event.key !== "ArrowLeft") return;
    event.preventDefault();
    const index = ENDPOINTS.findIndex((e) => e.id === activeId);
    const next = event.key === "ArrowRight" ? (index + 1) % ENDPOINTS.length : (index - 1 + ENDPOINTS.length) % ENDPOINTS.length;
    const entry = ENDPOINTS[next];
    if (!entry) return;
    setActiveId(entry.id);
    refs.current[next]?.focus();
  }

  return (
    <div className="api panel">
      <div className="api-tabs" role="tablist" aria-label="Endpoints da API" onKeyDown={onKeyDown}>
        {ENDPOINTS.map((endpoint, index) => {
          const selected = endpoint.id === activeId;
          return (
            <button
              key={endpoint.id}
              ref={(el) => {
                refs.current[index] = el;
              }}
              type="button"
              role="tab"
              aria-selected={selected}
              tabIndex={selected ? 0 : -1}
              className={`api-tab ${selected ? "api-tab-on" : ""}`}
              onClick={() => setActiveId(endpoint.id)}
            >
              {endpoint.label}
            </button>
          );
        })}
      </div>

      <div className="api-head">
        <span className={`method-badge ${methodClass}`}>{active.method}</span>
        <code className="api-path">{active.path}</code>
        <span className="mono-tag">papel: {active.auth}</span>
      </div>

      <div className="api-body">
        <div className="api-col">
          <div className="api-col-head">
            <span>requisição</span>
            <CopyButton text={active.request} label={`Copiar requisição de ${active.label}`} />
          </div>
          <pre className="api-pre">
            <Code source={active.request} lang="shell" />
          </pre>
        </div>
        <div className="api-col">
          <div className="api-col-head">
            <span>resposta</span>
            <CopyButton text={active.response} label={`Copiar resposta de ${active.label}`} />
          </div>
          <pre className="api-pre">
            <Code source={active.response} lang="http" />
          </pre>
        </div>
      </div>

      <ul className="api-notes">
        {active.notes.map((note) => (
          <li key={note}>{note}</li>
        ))}
      </ul>
    </div>
  );
}
