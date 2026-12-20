import { useEffect, useState } from "react";
import { formatSeconds } from "./shared";

const DRAIN_TIMEOUT_MS = 5000;
const TOPIC = "pedidos";
const GROUP = "billing";

type PendingAck = { partition: number; offset: number };
type SessionStatus = "active" | "draining" | "closed";
type Session = { id: string; pending: PendingAck[]; status: SessionStatus };
type Phase = "running" | "draining" | "closed";
type Frame = { id: number; dir: "sys" | "client" | "server"; text: string; tone: "ok" | "warn" | "bad" | "info" };

type Sim = {
  phase: Phase;
  sessions: Session[];
  frames: Frame[];
  nextFrameId: number;
  deadline: number | null;
  newConn: "idle" | "rejected";
};

function frame(sim: Sim, dir: Frame["dir"], text: string, tone: Frame["tone"]): Sim {
  return {
    ...sim,
    nextFrameId: sim.nextFrameId + 1,
    frames: [...sim.frames, { id: sim.nextFrameId, dir, text, tone }].slice(-14),
  };
}

function initialSim(): Sim {
  return {
    phase: "running",
    sessions: [
      {
        id: "worker-1",
        pending: [
          { partition: 0, offset: 41 },
          { partition: 0, offset: 42 },
        ],
        status: "active",
      },
      { id: "worker-2", pending: [], status: "active" },
    ],
    frames: [
      { id: 1, dir: "sys", text: "GET /healthz → 200 {\"status\":\"ok\",\"ready\":true}", tone: "ok" },
      { id: 2, dir: "server", text: "worker-1 recebeu lote: p0/o41, p0/o42 — aguardando ack", tone: "info" },
      { id: 3, dir: "server", text: "worker-2 conectado · sem mensagens em voo", tone: "info" },
    ],
    nextFrameId: 4,
    deadline: null,
    newConn: "idle",
  };
}

function startDrain(sim: Sim, now: number): Sim {
  if (sim.phase !== "running") return sim;
  let next: Sim = {
    ...sim,
    phase: "draining",
    deadline: now + DRAIN_TIMEOUT_MS,
    newConn: "rejected",
  };
  next = frame(next, "sys", "SIGTERM recebido · broker marca draining e para de aceitar tráfego novo", "warn");
  next = frame(next, "sys", 'GET /healthz → 503 {"status":"draining","ready":false}', "warn");
  next = frame(
    next,
    "sys",
    'GET /v1/ws (nova conexão) → 503 {"error":{"code":"draining","message":"server is draining"}}',
    "bad",
  );
  for (const session of next.sessions) {
    next = frame(next, "server", `${session.id}: {"type":"draining","drain_timeout_ms":${DRAIN_TIMEOUT_MS}}`, "warn");
  }
  next = {
    ...next,
    sessions: next.sessions.map((s) =>
      s.pending.length === 0 ? { ...s, status: "closed" as SessionStatus } : { ...s, status: "draining" as SessionStatus },
    ),
  };
  const closedNow = next.sessions.filter((s) => s.status === "closed");
  for (const s of closedNow) {
    next = frame(next, "sys", `${s.id}: sem ack pendente → conexão fechada`, "ok");
  }
  next = frame(next, "sys", "sessões restantes param de buscar lotes e seguem aceitando ack / nack / extend", "info");
  return finalizeIfDone(next);
}

function finalizeIfDone(sim: Sim): Sim {
  if (sim.phase !== "draining") return sim;
  const open = sim.sessions.some((s) => s.status === "draining");
  if (open) return sim;
  const next = frame({ ...sim, phase: "closed" as Phase, deadline: sim.deadline }, "sys", "sem ack pendente · WaitDrained concluído → processo encerra", "ok");
  return next;
}

function ackOne(sim: Sim, sessionId: string, partition: number, offset: number): Sim {
  const session = sim.sessions.find((s) => s.id === sessionId);
  if (!session || session.status === "closed") return sim;
  const has = session.pending.some((p) => p.partition === partition && p.offset === offset);
  if (!has) return sim;
  let next = frame(
    sim,
    "client",
    `${sessionId}: {"type":"ack","topic":"${TOPIC}","group":"${GROUP}","partition":${partition},"offsets":[${offset}]}`,
    "info",
  );
  next = frame(next, "server", `{"type":"ack","partition":${partition},"committed_offset":${offset + 1}}`, "ok");
  let closed = false;
  const sessions = next.sessions.map((s) => {
    if (s.id !== sessionId) return s;
    const pending = s.pending.filter((p) => !(p.partition === partition && p.offset === offset));
    if (pending.length === 0) closed = true;
    return { ...s, pending, status: pending.length === 0 ? ("closed" as SessionStatus) : s.status };
  });
  next = { ...next, sessions };
  if (closed) {
    next = frame(next, "sys", `${sessionId}: ack pendente zerado → conexão fechada`, "ok");
  }
  return finalizeIfDone(next);
}

function ackAll(sim: Sim, sessionId: string): Sim {
  const session = sim.sessions.find((s) => s.id === sessionId);
  if (!session || session.status === "closed" || session.pending.length === 0) return sim;
  let next = sim;
  for (const p of session.pending) {
    next = ackOne(next, sessionId, p.partition, p.offset);
  }
  return next;
}

function expireDrain(sim: Sim, now: number): Sim {
  if (sim.phase !== "draining" || sim.deadline === null || now < sim.deadline) return sim;
  let next = frame(sim, "sys", `drain_timeout_ms (${DRAIN_TIMEOUT_MS} ms) expirou · conexões restantes fechadas à força`, "bad");
  next = {
    ...next,
    phase: "closed",
    sessions: next.sessions.map((s) => (s.status === "closed" ? s : { ...s, status: "closed" as SessionStatus })),
  };
  next = frame(next, "sys", "WaitDrained concluído → processo encerra", "ok");
  return next;
}

function healthLabel(sim: Sim): { code: string; label: string; cls: string } {
  if (sim.phase === "running") return { code: "200", label: "ok · ready: true", cls: "badge-ok" };
  if (sim.phase === "draining") return { code: "503", label: "draining · ready: false", cls: "badge-warn" };
  return { code: "000", label: "processo encerrado", cls: "badge-bad" };
}

export default function DrainTab() {
  const [sim, setSim] = useState<Sim>(initialSim);
  const [now, setNow] = useState(() => Date.now());

  useEffect(() => {
    if (sim.phase !== "draining") return;
    const id = window.setInterval(() => {
      const t = Date.now();
      setNow(t);
      setSim((prev) => expireDrain(prev, t));
    }, 100);
    return () => window.clearInterval(id);
  }, [sim.phase]);

  const remaining = sim.deadline ? Math.max(0, sim.deadline - now) : DRAIN_TIMEOUT_MS;
  const pct = sim.phase === "draining" ? Math.max(0, Math.min(100, (remaining / DRAIN_TIMEOUT_MS) * 100)) : 0;
  const health = healthLabel(sim);

  return (
    <div className="lab-drain">
      <div className="drain-top panel">
        <div className="drain-health">
          <span className="lab-panel-title">GET /healthz</span>
          <span className={`badge ${health.cls}`}>{health.code}</span>
          <span className="drain-health-label">{health.label}</span>
        </div>
        <div className="drain-timer">
          {sim.phase === "draining" ? (
            <>
              <span className="drain-timer-label">drain_timeout_ms · restante</span>
              <span className="drain-timer-value">{formatSeconds(remaining)}</span>
              <div className="drain-bar" aria-hidden="true">
                <span style={{ width: `${pct}%` }} />
              </div>
            </>
          ) : (
            <span className="drain-timer-label">
              {sim.phase === "running" ? "running · nenhum shutdown em andamento" : "processo encerrado"}
            </span>
          )}
        </div>
        <div className="drain-actions">
          <button
            type="button"
            className="btn btn-primary btn-sm"
            disabled={sim.phase !== "running"}
            onClick={() => {
              const t = Date.now();
              setNow(t);
              setSim((prev) => startDrain(prev, t));
            }}
          >
            Enviar SIGTERM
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

      <div className="drain-grid">
        <div className="drain-sessions">
          {sim.sessions.map((session) => {
            const statusLabel =
              session.status === "active" ? "ativa" : session.status === "draining" ? "draining · aguardando ack" : "fechada";
            const statusCls =
              session.status === "active" ? "badge-ok" : session.status === "draining" ? "badge-warn" : "badge-neutral";
            return (
              <div key={session.id} className="drain-session panel">
                <div className="drain-session-head">
                  <span className="lane-id">ws</span>
                  <span className="drain-session-id">{session.id}</span>
                  <span className={`badge ${statusCls}`}>{statusLabel}</span>
                </div>
                <div className="drain-session-body">
                  {session.pending.length === 0 ? (
                    <p className="drain-session-note">
                      {session.status === "closed"
                        ? "conexão fechada sem pendências"
                        : "nenhuma mensagem em voo · sem ack pendente"}
                    </p>
                  ) : (
                    <>
                      <p className="drain-session-note">
                        mensagens já entregues aguardando ack — o servidor não busca lotes novos, mas ainda
                        aceita <code className="inline">ack</code>, <code className="inline">nack</code> e{" "}
                        <code className="inline">extend</code>:
                      </p>
                      <div className="drain-pending">
                        {session.pending.map((p) => (
                          <div key={`${p.partition}-${p.offset}`} className="drain-pending-row">
                            <span className="lane-off">p{p.partition} · o{p.offset}</span>
                            <button
                              type="button"
                              className="btn btn-tiny btn-primary"
                              disabled={sim.phase !== "draining"}
                              onClick={() => {
                                const t = Date.now();
                                setNow(t);
                                setSim((prev) => ackOne(prev, session.id, p.partition, p.offset));
                              }}
                            >
                              Ack
                            </button>
                          </div>
                        ))}
                      </div>
                      <button
                        type="button"
                        className="btn btn-ghost btn-sm"
                        disabled={sim.phase !== "draining" || session.status !== "draining"}
                        onClick={() => {
                          const t = Date.now();
                          setNow(t);
                          setSim((prev) => ackAll(prev, session.id));
                        }}
                      >
                        Ack em todas as pendências
                      </button>
                    </>
                  )}
                  {session.status === "active" ? (
                    <p className="drain-session-hint">Aguardando SIGTERM para receber o evento draining.</p>
                  ) : null}
                </div>
              </div>
            );
          })}
        </div>

        <div className="drain-frames panel">
          <div className="drain-frames-head">
            <span className="lab-panel-title">frames do shutdown</span>
            <span className="mono-tag">TINYTUNNEL_DRAIN_TIMEOUT_MS = {DRAIN_TIMEOUT_MS}</span>
          </div>
          <div className="frame-list" aria-live="polite">
            {[...sim.frames].reverse().map((f) => (
              <div key={f.id} className={`frame-row frame-${f.tone}`}>
                <span className="frame-dir" aria-hidden="true">
                  {f.dir === "client" ? "→" : f.dir === "server" ? "←" : "·"}
                </span>
                <span className="frame-text">{f.text}</span>
              </div>
            ))}
          </div>
        </div>
      </div>

      <div className="lab-foot">
        <span className="lab-foot-item">servidor recusa novas conexões /v1/ws com 503 draining</span>
        <span className="lab-foot-item lab-foot-right">simulação interativa · protocolo real do broker</span>
      </div>
    </div>
  );
}
