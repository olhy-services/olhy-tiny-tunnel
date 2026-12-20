import { useEffect, useMemo, useState } from "react";
import { formatSeconds } from "./shared";

const GROUP = "billing";
const MAX_ATTEMPTS = 3;
const VISIBILITY_BASE_MS = 5000;
const VISIBILITY_CAP_MS = 30000;
const MAX_INFLIGHT_PER_PARTITION = 2;

type Msg = { offset: number; key: string };
type Delayed = { offset: number; at: number; attempts: number };
type Inflight = {
  partition: number;
  offset: number;
  consumer: string;
  attempts: number;
  dueAt: number;
  totalMs: number;
};
type PartitionState = {
  msgs: Msg[];
  committed: number;
  next: number;
  delayed: Delayed[];
  acked: number[];
  dlq: number[];
};
type EventTone = "ok" | "warn" | "bad" | "info";
type EventItem = { id: number; step: number; text: string; tone: EventTone };
type Sim = {
  partitions: PartitionState[];
  inflight: Inflight[];
  members: string[];
  events: EventItem[];
  step: number;
  nextEventId: number;
};

function visibilityFor(attempts: number): number {
  return Math.min(VISIBILITY_BASE_MS * 2 ** Math.max(0, attempts - 1), VISIBILITY_CAP_MS);
}

function initialSim(): Sim {
  return {
    partitions: [
      { msgs: [{ offset: 0, key: "pedido-18" }, { offset: 1, key: "pedido-42" }], committed: 0, next: 0, delayed: [], acked: [], dlq: [] },
      { msgs: [{ offset: 0, key: "pagamento-07" }, { offset: 1, key: "pagamento-11" }], committed: 0, next: 0, delayed: [], acked: [], dlq: [] },
      { msgs: [{ offset: 0, key: "webhook-a" }], committed: 0, next: 0, delayed: [], acked: [], dlq: [] },
    ],
    inflight: [],
    members: ["worker-1", "worker-2"],
    events: [
      { id: 1, step: 0, text: "grupo billing criado com 2 consumidores · 3 partições", tone: "info" },
    ],
    step: 0,
    nextEventId: 2,
  };
}

function pushEvent(sim: Sim, text: string, tone: EventTone, step: number): Sim {
  const event: EventItem = { id: sim.nextEventId, step, text, tone };
  return { ...sim, step, nextEventId: sim.nextEventId + 1, events: [...sim.events, event].slice(-9) };
}

function assignmentFor(members: string[], partitions: number): Map<string, number[]> {
  const sorted = [...members].sort();
  const map = new Map<string, number[]>();
  sorted.forEach((id) => map.set(id, []));
  for (let p = 0; p < partitions; p++) {
    const owner = sorted[p % sorted.length];
    if (owner) map.get(owner)?.push(p);
  }
  return map;
}

function expireDue(sim: Sim, now: number): Sim {
  const due = sim.inflight.filter((f) => f.dueAt <= now);
  if (due.length === 0) return sim;
  let next = sim;
  let step = sim.step;
  for (const item of due) {
    step += 1;
    next = { ...next, inflight: next.inflight.filter((f) => !(f.partition === item.partition && f.offset === item.offset)) };
    if (item.attempts >= MAX_ATTEMPTS) {
      next = {
        ...next,
        partitions: next.partitions.map((part, p) => (p === item.partition ? { ...part, dlq: [...part.dlq, item.offset] } : part)),
      };
      next = pushEvent(next, `visibility expirou p${item.partition}/o${item.offset} · tentativas esgotadas → ${"pedidos"}.dlq`, "bad", step);
    } else {
      next = {
        ...next,
        partitions: next.partitions.map((part, p) =>
          p === item.partition
            ? { ...part, delayed: [...part.delayed, { offset: item.offset, at: now + 700, attempts: item.attempts + 1 }] }
            : part,
        ),
      };
      next = pushEvent(next, `visibility expirou p${item.partition}/o${item.offset} · volta para entrega (tentativa ${item.attempts + 1})`, "warn", step);
    }
  }
  return { ...next, step };
}

function deliverBatch(sim: Sim, now: number): Sim {
  const assignment = assignmentFor(sim.members, sim.partitions.length);
  let next: Sim = { ...sim, partitions: sim.partitions.map((p) => ({ ...p, delayed: [...p.delayed] })) };
  let step = sim.step;
  const added: Inflight[] = [];

  for (const consumer of [...sim.members].sort()) {
    const owned = assignment.get(consumer) ?? [];
    for (const p of owned) {
      const part = next.partitions[p];
      if (!part) continue;
      const inflightHere = next.inflight.filter((f) => f.partition === p).length + added.filter((f) => f.partition === p).length;
      let slots = MAX_INFLIGHT_PER_PARTITION - inflightHere;
      if (slots <= 0) continue;

      const ready = part.delayed.filter((d) => d.at <= now).sort((a, b) => a.offset - b.offset);
      for (const item of ready) {
        if (slots <= 0) break;
        const busy = next.inflight.some((f) => f.partition === p && f.offset === item.offset) || added.some((f) => f.partition === p && f.offset === item.offset);
        if (busy) continue;
        const ms = visibilityFor(item.attempts);
        added.push({ partition: p, offset: item.offset, consumer, attempts: item.attempts, dueAt: now + ms, totalMs: ms });
        next = {
          ...next,
          partitions: next.partitions.map((px, idx) => (idx === p ? { ...px, delayed: px.delayed.filter((d) => d.offset !== item.offset) } : px)),
        };
        slots -= 1;
      }

      let cursor = part.next;
      while (cursor < part.msgs.length && slots > 0) {
        const offset = cursor;
        cursor += 1;
        const skipped =
          part.acked.includes(offset) ||
          part.dlq.includes(offset) ||
          part.delayed.some((d) => d.offset === offset) ||
          next.inflight.some((f) => f.partition === p && f.offset === offset) ||
          added.some((f) => f.partition === p && f.offset === offset);
        if (skipped) continue;
        const ms = visibilityFor(1);
        added.push({ partition: p, offset, consumer, attempts: 1, dueAt: now + ms, totalMs: ms });
        slots -= 1;
      }
      if (cursor !== part.next) {
        next = { ...next, partitions: next.partitions.map((px, idx) => (idx === p ? { ...px, next: cursor } : px)) };
      }
    }
  }

  if (added.length === 0) {
    const hasDelayed = next.partitions.some((p) => p.delayed.length > 0);
    step += 1;
    return pushEvent({ ...next, step }, hasDelayed ? "nada elegível agora · reentrega agendada aguardando atraso" : "nada para entregar · lag zerado", "info", step);
  }

  step += 1;
  const summary = added.map((f) => `${f.consumer}: p${f.partition}/o${f.offset}`).join(", ");
  next = { ...next, inflight: [...next.inflight, ...added] };
  return pushEvent(next, `lote entregue → ${summary}`, "ok", step);
}

function ackMessage(sim: Sim, partition: number, offset: number): Sim {
  const item = sim.inflight.find((f) => f.partition === partition && f.offset === offset);
  if (!item) return sim;
  const step = sim.step + 1;
  let committed = 0;
  const partitions = sim.partitions.map((part, p) => {
    if (p !== partition) return part;
    const acked = [...part.acked, offset];
    let c = part.committed;
    while (acked.includes(c)) c += 1;
    committed = c;
    return { ...part, acked: acked.filter((o) => o >= c), committed: c };
  });
  let next: Sim = {
    ...sim,
    step,
    partitions,
    inflight: sim.inflight.filter((f) => !(f.partition === partition && f.offset === offset)),
  };
  next = pushEvent(next, `ack p${partition}/o${offset} por ${item.consumer} → committed_offset=${committed}`, "ok", step);
  return next;
}

function nackMessage(sim: Sim, partition: number, offset: number, now: number): Sim {
  const item = sim.inflight.find((f) => f.partition === partition && f.offset === offset);
  if (!item) return sim;
  const step = sim.step + 1;
  let next: Sim = {
    ...sim,
    step,
    inflight: sim.inflight.filter((f) => !(f.partition === partition && f.offset === offset)),
  };
  if (item.attempts >= MAX_ATTEMPTS) {
    next = {
      ...next,
      partitions: next.partitions.map((p, idx) => (idx === partition ? { ...p, dlq: [...p.dlq, offset] } : p)),
    };
    next = pushEvent(next, `nack p${partition}/o${offset} · tentativas esgotadas → pedidos.dlq`, "bad", step);
  } else {
    next = {
      ...next,
      partitions: next.partitions.map((p, idx) =>
        idx === partition
          ? { ...p, delayed: [...p.delayed, { offset, at: now + 900, attempts: item.attempts + 1 }] }
          : p,
      ),
    };
    next = pushEvent(next, `nack p${partition}/o${offset} (requeue) · reentrega em 900 ms com tentativa ${item.attempts + 1}`, "warn", step);
  }
  return next;
}

function extendMessage(sim: Sim, partition: number, offset: number, now: number): Sim {
  const item = sim.inflight.find((f) => f.partition === partition && f.offset === offset);
  if (!item) return sim;
  const step = sim.step + 1;
  const ms = visibilityFor(item.attempts);
  let next: Sim = {
    ...sim,
    step,
    inflight: sim.inflight.map((f) =>
      f.partition === partition && f.offset === offset ? { ...f, dueAt: now + ms, totalMs: ms } : f,
    ),
  };
  next = pushEvent(next, `extend p${partition}/o${offset} · visibility renovada por ${formatSeconds(ms)} sem confirmar`, "info", step);
  return next;
}

function toggleConsumer(sim: Sim, id: string, now: number): Sim {
  const exists = sim.members.includes(id);
  const step = sim.step + 1;
  let next: Sim;
  if (exists) {
    const orphaned = sim.inflight.filter((f) => f.consumer === id);
    next = {
      ...sim,
      step,
      members: sim.members.filter((m) => m !== id),
      inflight: sim.inflight.filter((f) => f.consumer !== id),
      partitions: sim.partitions.map((p, idx) => ({
        ...p,
        delayed: [
          ...p.delayed,
          ...orphaned
            .filter((f) => f.partition === idx)
            .map((f) => ({ offset: f.offset, at: now, attempts: f.attempts })),
        ],
      })),
    };
    next = pushEvent(next, `${id} saiu do grupo · partições reatribuídas`, "warn", step);
  } else {
    next = { ...sim, step, members: [...sim.members, id] };
    next = pushEvent(next, `${id} entrou no grupo · assignment recalculado por partição % nº de membros`, "ok", step);
  }
  return next;
}

export default function GroupTab() {
  const [sim, setSim] = useState<Sim>(initialSim);
  const [now, setNow] = useState(() => Date.now());
  const hasInflight = sim.inflight.length > 0;

  useEffect(() => {
    if (!hasInflight) return;
    setNow(Date.now());
    const id = window.setInterval(() => setNow(Date.now()), 200);
    return () => window.clearInterval(id);
  }, [hasInflight]);

  useEffect(() => {
    if (!hasInflight) return;
    setSim((prev) => expireDue(prev, Date.now()));
  }, [now, hasInflight]);

  const assignment = useMemo(() => assignmentFor(sim.members, sim.partitions.length), [sim.members, sim.partitions.length]);

  function partitionOwner(p: number): string {
    for (const [consumer, parts] of assignment) {
      if (parts.includes(p)) return consumer;
    }
    return "—";
  }

  return (
    <div className="lab-group">
      <div className="group-bar panel">
        <div className="group-bar-info">
          <span className="lab-panel-title">grupo {GROUP}</span>
          <span className="mono-tag">{sim.members.length} consumidores · 3 partições</span>
        </div>
        <div className="group-bar-members">
          {["worker-1", "worker-2", "worker-3"].map((id) => {
            const active = sim.members.includes(id);
            const parts = assignment.get(id) ?? [];
            return (
              <button
                key={id}
                type="button"
                className={`member-chip ${active ? "member-on" : ""}`}
                onClick={() => {
                  const t = Date.now();
                  setNow(t);
                  setSim((prev) => toggleConsumer(prev, id, t));
                }}
                aria-pressed={active}
                title={active ? "Remover consumidor do grupo" : "Adicionar consumidor ao grupo"}
              >
                <span className="member-dot" aria-hidden="true" />
                <span>{id}</span>
                <span className="member-parts">{active ? (parts.length ? parts.map((p) => `p${p}`).join(" ") : "sem partição") : "entrar"}</span>
              </button>
            );
          })}
        </div>
        <div className="group-bar-actions">
          <button
            type="button"
            className="btn btn-primary btn-sm"
            onClick={() => {
              const t = Date.now();
              setNow(t);
              setSim((prev) => deliverBatch(prev, t));
            }}
          >
            Entregar lote
          </button>
          <button
            type="button"
            className="btn btn-ghost btn-sm"
            onClick={() => {
              const reset = initialSim();
              setSim(reset);
              setNow(Date.now());
            }}
          >
            Reiniciar
          </button>
        </div>
      </div>

      <div className="group-lanes">
        {sim.partitions.map((part, p) => {
          const owner = partitionOwner(p);
          const inflightHere = sim.inflight.filter((f) => f.partition === p);
          return (
            <div key={p} className="glane panel">
              <div className="glane-head">
                <span className="lane-id">p{p}</span>
                <span className="glane-owner">{owner}</span>
                <span className="glane-commit">
                  committed <strong>{part.committed}</strong>
                </span>
              </div>
              <div className="glane-body">
                {part.msgs.map((msg) => {
                  const flight = inflightHere.find((f) => f.offset === msg.offset);
                  const delayed = part.delayed.find((d) => d.offset === msg.offset);
                  const acked = part.acked.includes(msg.offset);
                  const inDlq = part.dlq.includes(msg.offset);
                  const committed = msg.offset < part.committed;
                  let state = "na fila";
                  let cls = "gmsg-pending";
                  if (inDlq) {
                    state = "dlq";
                    cls = "gmsg-bad";
                  } else if (committed) {
                    state = "commitado";
                    cls = "gmsg-committed";
                  } else if (flight) {
                    state = `em voo · ${flight.consumer} · tentativa ${flight.attempts}`;
                    cls = "gmsg-flight";
                  } else if (delayed) {
                    state = `reentrega em ${formatSeconds(Math.max(0, delayed.at - now))} · tentativa ${delayed.attempts}`;
                    cls = "gmsg-delayed";
                  } else if (acked) {
                    state = "ack ok · aguardando offset anterior";
                    cls = "gmsg-acked";
                  } else if (msg.offset >= part.next) {
                    state = "não entregue";
                    cls = "gmsg-pending";
                  } else {
                    state = "redistribuindo";
                    cls = "gmsg-delayed";
                  }
                  return (
                    <div key={msg.offset} className={`gmsg ${cls}`}>
                      <div className="gmsg-main">
                        <span className="gmsg-off">o{msg.offset}</span>
                        <span className="gmsg-key">{msg.key}</span>
                        <span className="gmsg-state">{state}</span>
                      </div>
                      {flight ? (
                        <>
                          <div className="gmsg-timer" aria-hidden="true">
                            <span
                              className="gmsg-timer-fill"
                              style={{ width: `${Math.max(0, Math.min(100, ((flight.dueAt - now) / flight.totalMs) * 100))}%` }}
                            />
                          </div>
                          <div className="gmsg-actions">
                            <button
                              type="button"
                              className="btn btn-tiny btn-primary"
                              onClick={() => {
                                const t = Date.now();
                                setNow(t);
                                setSim((prev) => ackMessage(prev, p, msg.offset));
                              }}
                            >
                              Ack
                            </button>
                            <button
                              type="button"
                              className="btn btn-tiny btn-ghost"
                              onClick={() => {
                                const t = Date.now();
                                setNow(t);
                                setSim((prev) => nackMessage(prev, p, msg.offset, t));
                              }}
                            >
                              Nack
                            </button>
                            <button
                              type="button"
                              className="btn btn-tiny btn-ghost"
                              onClick={() => {
                                const t = Date.now();
                                setNow(t);
                                setSim((prev) => extendMessage(prev, p, msg.offset, t));
                              }}
                            >
                              Extend
                            </button>
                          </div>
                        </>
                      ) : null}
                    </div>
                  );
                })}
              </div>
            </div>
          );
        })}
      </div>

      <div className="group-events panel">
        <div className="group-events-head">
          <span className="lab-panel-title">eventos do grupo</span>
          <span className="mono-tag">max_attempts = {MAX_ATTEMPTS} · visibility base {formatSeconds(VISIBILITY_BASE_MS)}</span>
        </div>
        <ol className="event-list" aria-live="polite">
          {[...sim.events].reverse().map((ev) => (
            <li key={ev.id} className={`event-item event-${ev.tone}`}>
              <span className="event-step">#{ev.step}</span>
              <span className="event-text">{ev.text}</span>
            </li>
          ))}
        </ol>
      </div>

      <div className="lab-foot">
        <span className="lab-foot-item">assignment: partição % nº de membros, membros ordenados por ID</span>
        <span className="lab-foot-item lab-foot-right">simulação interativa · regras reais do broker</span>
      </div>
    </div>
  );
}
