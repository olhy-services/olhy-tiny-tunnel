import { useRef, useState, type KeyboardEvent } from "react";
import DedupeTab from "./lab/DedupeTab";
import DrainTab from "./lab/DrainTab";
import GroupTab from "./lab/GroupTab";
import LogTab from "./lab/LogTab";

type TabId = "log" | "grupo" | "dedupe" | "drain";

const TABS: Array<{ id: TabId; label: string; hint: string; desc: string }> = [
  {
    id: "log",
    label: "Log append-only",
    hint: "partição",
    desc: "Cada chave cai em uma partição pelo hash FNV-1a 32. Cada partição tem o próprio log e offsets monotônicos — a unidade de paralelismo do broker.",
  },
  {
    id: "grupo",
    label: "Consumer group",
    hint: "ack / nack",
    desc: "Os consumidores de um grupo dividem as partições (partição % nº de membros). O offset fica no servidor: ack confirma, nack devolve com atraso e o visibility timeout reentrega.",
  },
  {
    id: "dedupe",
    label: "Idempotência",
    hint: "msg_id",
    desc: "Publicar com msg_id é idempotente dentro da janela configurável: a repetição devolve o offset original com deduped: true e incrementa deduped_total.",
  },
  {
    id: "drain",
    label: "Shutdown com drain",
    hint: "WebSocket",
    desc: "No SIGTERM o servidor para de aceitar novas conexões, avisa draining nas sessões ativas e espera o ack do que já entregou antes de fechar — ou o drain_timeout_ms.",
  },
];

export default function BrokerLab() {
  const [tab, setTab] = useState<TabId>("log");
  const tabRefs = useRef<Array<HTMLButtonElement | null>>([]);
  const active = TABS.find((t) => t.id === tab) ?? TABS[0];

  function onKeyDown(event: KeyboardEvent<HTMLDivElement>) {
    if (event.key !== "ArrowRight" && event.key !== "ArrowLeft" && event.key !== "Home" && event.key !== "End") return;
    event.preventDefault();
    const index = TABS.findIndex((t) => t.id === tab);
    let nextIndex = index;
    if (event.key === "ArrowRight") nextIndex = (index + 1) % TABS.length;
    if (event.key === "ArrowLeft") nextIndex = (index - 1 + TABS.length) % TABS.length;
    if (event.key === "Home") nextIndex = 0;
    if (event.key === "End") nextIndex = TABS.length - 1;
    const nextTab = TABS[nextIndex];
    if (!nextTab) return;
    setTab(nextTab.id);
    tabRefs.current[nextIndex]?.focus();
  }

  return (
    <div className="lab">
      <div className="lab-tabs-wrap">
        <div className="lab-tabs" role="tablist" aria-label="Modos da simulação do broker" onKeyDown={onKeyDown}>
          {TABS.map((item, index) => {
            const selected = item.id === tab;
            return (
              <button
                key={item.id}
                ref={(el) => {
                  tabRefs.current[index] = el;
                }}
                type="button"
                role="tab"
                id={`lab-tab-${item.id}`}
                aria-selected={selected}
                aria-controls={`lab-panel-${item.id}`}
                tabIndex={selected ? 0 : -1}
                className={`lab-tab ${selected ? "lab-tab-on" : ""}`}
                onClick={() => setTab(item.id)}
              >
                <span className="lab-tab-label">{item.label}</span>
                <span className="lab-tab-hint">{item.hint}</span>
              </button>
            );
          })}
        </div>
      </div>

      <div
        className="lab-stage"
        role="tabpanel"
        id={`lab-panel-${tab}`}
        aria-labelledby={`lab-tab-${tab}`}
        tabIndex={0}
      >
        <div className="lab-desc">
          <p>{active.desc}</p>
          <span className="sim-badge">
            <span className="sim-dot" aria-hidden="true" />
            simulação interativa · dados de exemplo
          </span>
        </div>
        {tab === "log" ? <LogTab /> : null}
        {tab === "grupo" ? <GroupTab /> : null}
        {tab === "dedupe" ? <DedupeTab /> : null}
        {tab === "drain" ? <DrainTab /> : null}
      </div>
    </div>
  );
}
