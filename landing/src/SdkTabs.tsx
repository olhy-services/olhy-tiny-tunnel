import { useRef, useState, type KeyboardEvent } from "react";
import CopyButton from "./CopyButton";
import Code from "./ui/Code";
import type { Lang as CodeLang } from "./ui/highlight";

type Lang = "go" | "node" | "cli";

const LANGS: Array<{ id: Lang; label: string; file: string; code: string; notes: string[] }> = [
  {
    id: "go",
    label: "Go",
    file: "main.go · pkg/client",
    code: `c, err := client.NewFromEnv() // lê TINYTUNNEL_URL e TINYTUNNEL_TOKEN
if err != nil {
	return err
}

// Publicação idempotente dentro da janela de dedupe.
res, err := c.Publish(ctx, "pedidos", client.PublishMessage{
	MsgID: "pedido-42-criado",
	Key:   []byte("pedido-42"),
	Value: []byte(\`{"id":42,"status":"criado"}\`),
})
if err != nil {
	return err
}
// res[0] → {Partition: 0, Offset: 0, Deduped: false}

// WebSocket com reconexão automática por padrão (500 ms → 10 s).
opts := client.DefaultSubscriptionOptions()
opts.OnEvent = func(ev client.SubscriptionEvent) {
	log.Printf("ws: %s (tentativa %d)", ev.Type, ev.Attempt)
}
sub, err := c.SubscribeWithOptions(ctx, client.ConsumeRequest{
	Topic: "pedidos", Group: "billing", Consumer: "worker-1",
	MaxMessages: 10, MaxWait: 5 * time.Second,
}, opts)
if err != nil {
	return err
}
defer sub.Close()

for {
	msgs, lag, err := sub.Next(ctx)
	if err != nil {
		return err // ErrSubscriptionClosed, contexto cancelado...
	}
	for _, m := range msgs {
		if err := process(m); err != nil {
			_ = sub.NackWithDelay("pedidos", "billing", m.Partition, 5*time.Second, true, m.Offset)
			continue
		}
		_ = sub.Ack("pedidos", "billing", m.Partition, m.Offset)
	}
	_ = lag
}`,
    notes: [
      "Subscribe reconecta sozinho e retoma do offset commitado no servidor.",
      "Eventos do ciclo de vida: connected, subscribed, disconnected, reconnecting, draining, error, closed.",
      "Draining() indica que o broker avisou o shutdown; o prazo para ack chega em DrainTimeout.",
      "CLI e SDK compartilham o mesmo pacote pkg/client.",
    ],
  },
  {
    id: "node",
    label: "Node.js",
    file: "worker.ts · @olhy-services/tinytunnel",
    code: `import { Client } from "@olhy-services/tinytunnel";

const client = new Client({
  address: "http://127.0.0.1:8080",
  token: process.env.TINYTUNNEL_TOKEN,
});

// Mesmo msg_id duas vezes: a segunda devolve deduped: true.
const [published] = await client.publish("pedidos", {
  msgId: "pedido-42-criado",
  key: "pedido-42",
  value: JSON.stringify({ id: 42, status: "criado" }),
  headers: { source: "erp" },
});

const sub = await client.subscribe({
  topic: "pedidos",
  group: "billing",
  consumer: "worker-1",
  maxMessages: 10,
  maxWaitMs: 5000,
  onEvent: (event) => console.log(event.type),
});

for await (const message of sub.messages()) {
  try {
    await handle(message);
    sub.ack(message);
  } catch {
    sub.nack(message, { requeue: true, delayMs: 5000 });
  }
}`,
    notes: [
      "Zero dependências de runtime: usa fetch e WebSocket nativos do Node 22.",
      "Respostas são validadas antes de chegar à API; divergência vira TinyTunnelError, não campo undefined.",
      "Reconexão com backoff exponencial configurável (reconnect, reconnectDelayMs, maxReconnectAttempts).",
      "ack/nack/extend agrupam por partição e são enviados na hora.",
    ],
  },
  {
    id: "cli",
    label: "CLI",
    file: "terminal · binário tinytunnel",
    code: `export TINYTUNNEL_URL=http://127.0.0.1:8080
export TINYTUNNEL_TOKEN=admin-local

tinytunnel serve                          # sobe o broker + console em :8080
tinytunnel health                         # GET /healthz

tinytunnel topics create pedidos --partitions 3
tinytunnel produce pedidos '{"id":42,"status":"criado"}' --key pedido-42
tinytunnel consume pedidos --group billing --once
tinytunnel groups reset pedidos billing --timestamp 2026-12-05T22:00:00Z
tinytunnel bench pedidos                  # vazão e latência de publicação

tinytunnel keys create ci --role write    # chave dinâmica (hash SHA-256)`,
    notes: [
      "O mesmo binário é servidor, cliente remoto e ferramenta de medição.",
      "consume aceita --ws para usar WebSocket, --once para um lote e --no-ack para deixar o visibility timeout agir.",
      "groups reset exige exatamente um alvo: --offset earliest|latest|N ou --timestamp RFC3339.",
      "Chaves e auditoria também ficam no console embutido.",
    ],
  },
];

const CODE_LANG: Record<Lang, CodeLang> = { go: "go", node: "ts", cli: "shell" };

export default function SdkTabs() {
  const [lang, setLang] = useState<Lang>("go");
  const active = LANGS.find((l) => l.id === lang) ?? LANGS[0];
  const refs = useRef<Array<HTMLButtonElement | null>>([]);

  function onKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (event.key !== "ArrowRight" && event.key !== "ArrowLeft") return;
    event.preventDefault();
    const index = LANGS.findIndex((l) => l.id === lang);
    const nextIndex = event.key === "ArrowRight" ? (index + 1) % LANGS.length : (index - 1 + LANGS.length) % LANGS.length;
    const next = LANGS[nextIndex];
    if (!next) return;
    setLang(next.id);
    refs.current[nextIndex]?.focus();
  }

  return (
    <div className="sdk-grid">
      <div className="sdk-code panel">
        <div className="sdk-tabs" role="tablist" aria-label="Exemplos de SDK" onKeyDown={onKeyDown}>
          {LANGS.map((item, i) => {
            const selected = item.id === lang;
            return (
              <button
                key={item.id}
                ref={(el) => {
                  refs.current[i] = el;
                }}
                type="button"
                role="tab"
                aria-selected={selected}
                tabIndex={selected ? 0 : -1}
                className={`sdk-tab ${selected ? "sdk-tab-on" : ""}`}
                onClick={() => setLang(item.id)}
              >
                {item.label}
              </button>
            );
          })}
          <span className="sdk-file">{active.file}</span>
          <CopyButton text={active.code} label={`Copiar exemplo de ${active.label}`} />
        </div>
        <pre className="sdk-pre">
          <Code source={active.code} lang={CODE_LANG[active.id]} />
        </pre>
      </div>
      <div className="sdk-notes-panel panel">
        <div className="win-bar">
          <span className="win-title">o que saber · {active.label}</span>
        </div>
        <ul className="sdk-notes">
          {active.notes.map((note) => (
            <li key={note}>{note}</li>
          ))}
        </ul>
      </div>
    </div>
  );
}
