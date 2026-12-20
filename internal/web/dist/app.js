(function () {
  "use strict";

  // Older builds persisted the API key in localStorage; drop it so only the
  // per-tab sessionStorage copy remains.
  try { localStorage.removeItem("tt.token"); } catch (e) {}

  const $ = (sel, root) => (root || document).querySelector(sel);
  const $$ = (sel, root) => Array.from((root || document).querySelectorAll(sel));

  const state = {
    token: sessionStorage.getItem("tt.token") || "",
    server: null,
    view: null,
    lastRefresh: 0,
    loadSeq: 0,
    messages: [],
    msgCursor: null,
    draining: false,
  };

  const view = $("#view");
  const modal = $("#modal");
  const login = $("#login");
  const app = $("#app");

  /* ---------- formatting ---------- */

  const fmtInt = (n) => new Intl.NumberFormat("pt-BR").format(Number(n || 0));
  const fmtDate = (v) => {
    if (!v) return "—";
    const d = new Date(v);
    if (isNaN(d.getTime()) || d.getUTCFullYear() <= 1) return "—";
    return d.toLocaleString("pt-BR");
  };
  const fmtBytes = (n) => {
    n = Number(n || 0);
    if (n < 1024) return n + " B";
    const units = ["KiB", "MiB", "GiB", "TiB"];
    let v = n / 1024;
    let i = 0;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i++;
    }
    return v.toLocaleString("pt-BR", { maximumFractionDigits: v >= 100 ? 0 : 1 }) + " " + units[i];
  };
  const fmtDuration = (seconds) => {
    seconds = Math.max(0, Math.floor(Number(seconds || 0)));
    const d = Math.floor(seconds / 86400);
    const h = Math.floor((seconds % 86400) / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    const s = seconds % 60;
    if (d > 0) return d + "d " + h + "h";
    if (h > 0) return h + "h " + m + "m";
    if (m > 0) return m + "m " + s + "s";
    return s + "s";
  };
  const fmtMs = (ms) => {
    ms = Number(ms || 0);
    if (ms === 0) return "—";
    if (ms % 86400000 === 0) return ms / 86400000 + " d";
    if (ms % 3600000 === 0) return ms / 3600000 + " h";
    if (ms % 60000 === 0) return ms / 60000 + " min";
    if (ms % 1000 === 0) return ms / 1000 + " s";
    return ms + " ms";
  };
  const fmtTime = (v) => {
    const d = new Date(v);
    if (isNaN(d.getTime())) return "—";
    return d.toLocaleTimeString("pt-BR");
  };
  const fmtRate = (v) => Number(v || 0).toLocaleString("pt-BR", { maximumFractionDigits: Math.abs(Number(v || 0)) >= 100 ? 0 : 1 });
  const fmtLatency = (ms) => {
    ms = Number(ms || 0);
    if (!ms) return "—";
    return ms.toLocaleString("pt-BR", { maximumFractionDigits: ms < 10 ? 2 : 1 }) + " ms";
  };
  const fmtWindow = (seconds) => {
    seconds = Number(seconds || 0);
    if (seconds >= 60) return Math.round(seconds / 60) + " min";
    return seconds + " s";
  };

  function esc(value) {
    return String(value === null || value === undefined ? "" : value).replace(/[&<>"']/g, (c) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    }[c]));
  }

  function preview(msg) {
    if (msg.value_base64) return "<span class=\"muted\">base64 · " + fmtBytes(Math.ceil(msg.value_base64.length * 0.75)) + "</span>";
    const v = msg.value || "";
    if (v === "") return "<span class=\"muted\">vazio</span>";
    return esc(v.length > 120 ? v.slice(0, 120) + "…" : v);
  }

  function parseHash() {
    const raw = location.hash.replace(/^#\/?/, "");
    const parts = raw.split("/").filter(Boolean).map((p) => {
      try { return decodeURIComponent(p); } catch (e) { return p; }
    });
    return { name: parts[0] || "overview", parts: parts.slice(1) };
  }

  /* ---------- HTTP ---------- */

  class ApiError extends Error {
    constructor(code, message, status) {
      super(message);
      this.code = code;
      this.status = status;
    }
  }

  async function api(path, options) {
    const opts = Object.assign({}, options || {});
    const headers = Object.assign({}, opts.headers || {});
    if (opts.body !== undefined && !headers["Content-Type"]) headers["Content-Type"] = "application/json";
    if (state.token) headers["Authorization"] = "Bearer " + state.token;
    let res;
    try {
      res = await fetch(path, Object.assign({}, opts, { headers }));
    } catch (err) {
      setConn(false);
      throw new ApiError("network", "Não foi possível falar com o broker.", 0);
    }
    if (res.status === 401) {
      setConn(false);
      showLogin("Chave de API inválida ou ausente.");
      throw new ApiError("unauthorized", "Chave de API inválida ou ausente.", 401);
    }
    setConn(true);
    if (res.status === 204) return null;
    let data = null;
    try { data = await res.json(); } catch (e) { data = null; }
    if (!res.ok) {
      const err = (data && data.error) || {};
      throw new ApiError(err.code || "error", err.message || "Falha na requisição (" + res.status + ").", res.status);
    }
    return data;
  }

  function setConn(ok) {
    const el = $("#conn-state");
    if (!el) return;
    el.classList.toggle("ok", !!ok && !state.draining);
    el.classList.toggle("bad", !ok);
    el.classList.toggle("draining", !!ok && state.draining);
    $(".conn-label", el).textContent = ok ? (state.draining ? "em drenagem" : "conectado") : "sem conexão";
  }

  // /healthz is public and answers 503 while the broker drains WebSocket
  // consumers, so the indicator can warn before a request fails.
  async function checkHealth() {
    let draining = false;
    try {
      const res = await fetch("/healthz", { headers: { Accept: "application/json" } });
      const body = res.ok || res.status === 503 ? await res.json() : null;
      draining = !!(body && body.status === "draining");
    } catch (err) {
      return;
    }
    if (draining !== state.draining) {
      state.draining = draining;
      setConn(true);
    }
  }

  /* ---------- notifications ---------- */

  function toast(message, kind) {
    const el = document.createElement("div");
    el.className = "toast " + (kind || "ok");
    el.setAttribute("role", kind === "bad" ? "alert" : "status");
    el.textContent = message;
    $("#toasts").appendChild(el);
    setTimeout(() => el.remove(), 5000);
  }

  /* ---------- dialogs ---------- */

  function closeDialog() {
    if (modal.open) modal.close();
    modal.innerHTML = "";
  }

  function openDialog(opts) {
    const id = "dlg-" + Math.random().toString(36).slice(2);
    const cancel = opts.cancelLabel === null
      ? ""
      : '<button type="button" class="btn ghost" data-close>' + esc(opts.cancelLabel || "Cancelar") + "</button>";
    modal.innerHTML = [
      '<form method="dialog" id="' + id + '">',
      '<div class="modal-head"><h2>' + esc(opts.title) + '</h2>',
      '<button type="button" class="btn ghost small" data-close>Fechar</button></div>',
      '<div class="modal-body">' + (opts.body || "") + '<p class="form-error" data-error hidden></p></div>',
      '<div class="modal-foot">' + cancel,
      '<button class="btn ' + (opts.danger ? "danger" : "primary") + '" type="submit">' + esc(opts.submitLabel || "Confirmar") + "</button></div>",
      "</form>",
    ].join("");
    modal.showModal();

    const form = $("#" + id, modal);
    const errEl = $("[data-error]", modal);
    const submit = $('button[type="submit"]', form);

    $$("[data-close]", modal).forEach((b) => b.addEventListener("click", closeDialog));
    modal.addEventListener("click", (e) => { if (e.target === modal) closeDialog(); }, { once: true });

    form.addEventListener("submit", async (e) => {
      if (opts.onSubmit) {
        e.preventDefault();
        errEl.hidden = true;
        submit.disabled = true;
        try {
          await opts.onSubmit(new FormData(form), form);
          closeDialog();
        } catch (err) {
          errEl.textContent = err.message || String(err);
          errEl.hidden = false;
          submit.disabled = false;
        }
      }
    });

    const first = $("input:not([type=hidden]), select, textarea", form);
    if (first) first.focus();
  }

  function confirmDialog(title, message, confirmLabel, danger) {
    return new Promise((resolve) => {
      openDialog({
        title: title,
        body: '<p class="small">' + message + "</p>",
        submitLabel: confirmLabel,
        danger: danger,
        onSubmit: () => resolve(true),
      });
      modal.addEventListener("close", () => resolve(false), { once: true });
    });
  }

  function copyText(text) {
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(
        () => toast("Copiado."),
        () => toast("Selecione e copie manualmente.", "warn")
      );
    } else {
      toast("Selecione e copie manualmente.", "warn");
    }
  }

  /* ---------- header ---------- */

  function setHeader(title, sub) {
    $("#page-title").textContent = title;
    $("#page-sub").textContent = sub || "";
  }

  function markRefresh() {
    state.lastRefresh = Date.now();
    $("#refresh-note").textContent = "atualizado " + fmtTime(state.lastRefresh);
  }

  function markNav(name) {
    const group = name === "topic" ? "topics" : name === "group" ? "groups" : name;
    $$("#nav a").forEach((a) => a.classList.toggle("active", a.dataset.nav === group));
  }

  /* ---------- tiny view helpers ---------- */

  function stat(label, value, foot) {
    return '<div class="stat"><div class="label">' + esc(label) + '</div><div class="value">' + esc(value) +
      "</div>" + (foot ? '<div class="foot">' + esc(foot) + "</div>" : "") + "</div>";
  }

  function empty(title, hint) {
    return '<div class="empty"><strong>' + esc(title) + "</strong>" + esc(hint || "") + "</div>";
  }

  function errorPanel(err, retry) {
    view.innerHTML = '<div class="panel"><div class="panel-body"><p class="form-error">' + esc(err.message || err) +
      '</p><p class="hint" style="margin-top:6px">Verifique se o broker está no ar e se a chave tem a permissão necessária.</p>' +
      '<div class="actions" style="margin-top:12px"><button class="btn" id="retry">Tentar de novo</button></div></div></div>';
    const b = $("#retry");
    if (b) b.addEventListener("click", retry);
  }

  /* ---------- overview ---------- */

  async function renderOverview() {
    const [data, tel] = await Promise.all([
      api("/v1/server"),
      api("/v1/telemetry").catch((err) => {
        if (err.status === 401) throw err;
        return null;
      }),
    ]);
    state.server = data;
    const m = data.metrics || {};
    setHeader("Visão geral", "Broker " + data.version + " · " + data.data_dir);

    view.innerHTML = [
      '<div class="grid-stats">',
      stat("Tópicos", fmtInt(data.topics), fmtInt(data.partitions) + " partições"),
      stat("Grupos", fmtInt(data.groups), "consumidores registrados"),
      stat("Mensagens retidas", fmtInt(data.messages), fmtBytes(data.bytes)),
      stat("Publicadas", fmtInt(m.published_total), fmtBytes(m.published_bytes_total)),
      stat("Consumidas", fmtInt(m.consumed_total), fmtInt(m.acked_total) + " confirmadas"),
      stat("Uptime", fmtDuration(data.uptime_seconds), "desde " + fmtDate(data.started_at)),
      "</div>",

      activityPanel(tel),

      '<div class="panel"><div class="panel-head"><h2>Saúde do broker</h2><span class="meta">' +
      (data.auth_enabled ? "autenticação ativa" : "acesso aberto — configure TINYTUNNEL_API_KEYS") + "</span></div>" +
      '<div class="panel-body flush"><div class="table-wrap"><table><thead><tr><th>Métrica</th><th class="num">Total</th><th>Observação</th></tr></thead><tbody>',
      counterRow("Publicadas", m.published_total, "mensagens aceitas"),
      counterRow("Duplicatas suprimidas", m.deduped_total, "msg_id repetido dentro da janela de deduplicação"),
      counterRow("Consumidas", m.consumed_total, "entregues a consumidores"),
      counterRow("Confirmadas (ack)", m.acked_total, "processadas e confirmadas"),
      counterRow("Reentregues", m.redelivered_total, "tempo de visibilidade ou nack"),
      counterRow("Dead letter", m.dlq_total, "movidas para <tópico>.dlq"),
      counterRow("Descartadas", m.dropped_total, "sem tópico de dead letter"),
      counterRow("Erros de publicação", m.publish_errors_total, "requisições rejeitadas ou falhas de escrita"),
      counterRow("Erros de consumo", m.consume_errors_total, "grupos inválidos ou falhas de leitura"),
      counterRow("Requisições HTTP", m.http_requests_total, "inclui o console"),
      counterRow("WebSocket aberto", m.ws_connections_total, "consumidores desde o início"),
      counterRow("WebSocket lento", m.ws_slow_consumers_total, "derrubados por não acompanhar"),
      "</tbody></table></div></div></div>",

      '<div class="panel"><div class="panel-head"><h2>Limites em vigor</h2><span class="meta">somente leitura</span></div>' +
      '<div class="panel-body"><dl class="kv">' +
      kv("Mensagem máxima", fmtBytes(data.limits.max_message_bytes)) +
      kv("Lote máximo", fmtInt(data.limits.max_batch) + " mensagens") +
      kv("Em voo por consumidor", data.limits.max_ack_pending ? fmtInt(data.limits.max_ack_pending) + " mensagens" : "sem limite") +
      kv("Tempo de visibilidade", fmtMs(data.limits.visibility_timeout_ms)) +
      kv("Tentativas por mensagem", fmtInt(data.limits.max_attempts)) +
      kv("Sessão de consumidor", fmtMs(data.limits.session_timeout_ms)) +
      kv("Janela de deduplicação", data.limits.dedupe_window_ms ? fmtMs(data.limits.dedupe_window_ms) : "desativada") +
      kv("Espera de drenagem (WebSocket)", fmtMs(data.limits.drain_timeout_ms)) +
      kv("Partições padrão", fmtInt(data.limits.default_partitions)) +
      kv("Retenção padrão", fmtMs(data.limits.default_retention_ms)) +
      kv("Criação automática de tópico", data.limits.auto_create_topics ? "sim" : "não") +
      kv("fsync", data.limits.fsync) +
      "</dl></div></div>",
    ].join("");
    markRefresh();
  }

  function counterRow(label, value, note) {
    return "<tr><td>" + esc(label) + '</td><td class="num">' + fmtInt(value) + "</td><td class=\"muted\">" + esc(note) + "</td></tr>";
  }

  function kv(label, value) {
    return "<dt>" + esc(label) + "</dt><dd>" + esc(value) + "</dd>";
  }

  function sparkline(values, label) {
    if (!values || values.length < 2) return "";
    const w = 220;
    const h = 44;
    const max = Math.max.apply(null, values.concat([0.000001]));
    const step = w / (values.length - 1);
    const points = values.map((v, i) => {
      const x = i * step;
      const y = h - 3 - (Math.max(0, v) / max) * (h - 6);
      return x.toFixed(1) + "," + y.toFixed(1);
    }).join(" ");
    return '<svg class="spark" viewBox="0 0 ' + w + " " + h + '" preserveAspectRatio="none" role="img" aria-label="' +
      esc(label) + '"><polyline points="' + points + '"/></svg>';
  }

  function activityPanel(tel) {
    const head = '<div class="panel-head"><h2>Atividade</h2><span class="meta">' +
      (tel
        ? "amostra a cada " + fmtWindow(tel.interval_seconds) + " · janela de " + fmtWindow(tel.window_seconds)
        : "telemetria indisponível") +
      "</span></div>";
    if (!tel) {
      return '<div class="panel">' + head + '<div class="panel-body">' +
        empty("Sem dados de telemetria", "O endpoint /v1/telemetry não respondeu.") + "</div></div>";
    }

    const samples = tel.samples || [];
    const rates = tel.rates || {};
    const http = tel.http || {};
    const disk = tel.disk || {};
    const enough = samples.length >= 2;
    const rate = (v) => (enough ? fmtRate(v) + "/s" : "—");
    const series = (key) => samples.map((s) => Number(s[key] || 0));

    const stats = [
      stat("Publicação", rate(rates.published_per_second), enough ? "mensagens/s" : "aguardando segunda amostra"),
      stat("Consumo", rate(rates.consumed_per_second), enough ? "mensagens/s" : "aguardando segunda amostra"),
      stat("Tráfego", enough ? fmtBytes(rates.bytes_per_second) + "/s" : "—", "bytes publicados/s"),
      stat("HTTP", rate(rates.http_per_second), "requisições/s"),
      stat("Latência p95", fmtLatency(http.p95_ms),
        "p50 " + fmtLatency(http.p50_ms) + " · p99 " + fmtLatency(http.p99_ms)),
    ].join("");

    const charts = enough
      ? '<div class="spark-grid">' +
        '<div class="spark-cell"><div class="spark-label">Publicação/s</div>' +
        sparkline(series("published_per_second"), "Publicação por segundo") + "</div>" +
        '<div class="spark-cell"><div class="spark-label">Consumo/s</div>' +
        sparkline(series("consumed_per_second"), "Consumo por segundo") + "</div>" +
        '<div class="spark-cell"><div class="spark-label">HTTP/s</div>' +
        sparkline(series("http_per_second"), "Requisições HTTP por segundo") + "</div>" +
        "</div>"
      : '<p class="hint" style="margin-top:12px">A primeira amostra foi registrada. As taxas e as séries aparecem a partir da próxima leitura (a cada ' +
        fmtWindow(tel.interval_seconds) + "), sem dados inventados.</p>";

    let diskHtml;
    if (disk.available) {
      const used = Math.max(0, Math.min(100, Number(disk.used_percent) || 0));
      const tone = used >= 95 ? " bad" : used >= 85 ? " warn" : "";
      diskHtml = '<div class="disk-row"><div><div class="spark-label">Disco de dados</div>' +
        '<div class="small muted">' + fmtBytes(disk.free_bytes) + " livres de " + fmtBytes(disk.total_bytes) + "</div></div>" +
        '<div class="meter' + tone + '" role="img" aria-label="' + esc(used.toFixed(0)) + '% do disco em uso">' +
        '<span style="width:' + used.toFixed(1) + '%"></span></div></div>';
    } else {
      diskHtml = '<p class="hint" style="margin-top:12px">Espaço em disco não está disponível nesta plataforma.</p>';
    }

    return '<div class="panel">' + head + '<div class="panel-body">' +
      '<div class="grid-stats">' + stats + "</div>" + charts + diskHtml +
      "</div></div>";
  }

  /* ---------- topics ---------- */

  function topicRow(t) {
    const isDLQ = (t.meta.name || "").endsWith(".dlq");
    const name = encodeURIComponent(t.meta.name);
    return [
      "<tr>",
      '<td><a href="#/topic/' + name + '">' + esc(t.meta.name) + "</a>" +
      (isDLQ ? ' <span class="chip plain">DLQ</span>' : "") + "</td>",
      '<td class="num">' + fmtInt(t.meta.partitions) + "</td>",
      '<td class="num">' + fmtInt(t.messages) + "</td>",
      '<td class="num">' + fmtBytes(t.bytes) + "</td>",
      '<td class="num">' + (t.meta.retention_ms ? fmtMs(t.meta.retention_ms) : "ilimitada") + "</td>",
      '<td class="num">' + fmtInt(t.groups) + "</td>",
      '<td class="actions">' +
      '<a class="btn small ghost" href="#/topic/' + name + '">Abrir</a>' +
      '<button class="btn small" type="button" data-action="purge-topic" data-topic="' + esc(t.meta.name) + '">Limpar</button>' +
      '<button class="btn small danger" type="button" data-action="delete-topic" data-topic="' + esc(t.meta.name) + '">Excluir</button>' +
      "</td></tr>",
    ].join("");
  }

  function topicsTable(topics) {
    if (!topics.length) return empty("Nenhum tópico ainda", "Crie um tópico ou publique na primeira mensagem se a criação automática estiver ativa.");
    return '<div class="table-wrap"><table><thead><tr><th>Tópico</th><th class="num">Partições</th><th class="num">Mensagens</th>' +
      '<th class="num">Bytes</th><th class="num">Retenção</th><th class="num">Grupos</th><th>Ações</th></tr></thead><tbody>' +
      topics.map(topicRow).join("") + "</tbody></table></div>";
  }

  async function renderTopics(silent) {
    const data = await api("/v1/topics");
    const topics = data.topics || [];
    setHeader("Tópicos", fmtInt(topics.length) + " tópicos no broker");

    if (!silent) {
      view.innerHTML = [
        '<div class="panel"><div class="panel-head">',
        '<div class="inline-form"><label class="field" style="min-width:220px"><span>&nbsp;</span>',
        '<input id="topic-filter" type="search" placeholder="Filtrar por nome" autocomplete="off"></label></div>',
        '<div class="actions"><button class="btn primary" type="button" id="new-topic">Novo tópico</button></div>',
        "</div>",
        '<div id="topics-table" class="panel-body flush"></div></div>',
      ].join("");
      $("#new-topic").addEventListener("click", createTopicDialog);
      $("#topic-filter").addEventListener("input", () => {
        const q = $("#topic-filter").value.trim().toLowerCase();
        const filtered = topics.filter((t) => t.meta.name.toLowerCase().includes(q));
        $("#topics-table").innerHTML = topicsTable(filtered);
      });
    }
    const filterEl = $("#topic-filter");
    const q = filterEl ? filterEl.value.trim().toLowerCase() : "";
    const filtered = q ? topics.filter((t) => t.meta.name.toLowerCase().includes(q)) : topics;
    const holder = $("#topics-table") || view;
    holder.innerHTML = topicsTable(filtered);
    markRefresh();
  }

  function createTopicDialog() {
    openDialog({
      title: "Novo tópico",
      body: [
        '<label class="field"><span>Nome</span>',
        '<input name="name" required maxlength="180" pattern="[a-zA-Z0-9][a-zA-Z0-9._-]*" placeholder="pedidos" autocomplete="off">',
        '<span class="hint">Letras, números, ponto, hífen e sublinhado. Não use o prefixo reservado __.</span></label>',
        '<div class="row">',
        '<label class="field narrow"><span>Partições</span><input name="partitions" type="number" min="1" max="1024" placeholder="padrão"> </label>',
        '<label class="field"><span>Retenção (ms)</span><input name="retention_ms" type="number" min="0" placeholder="padrão do broker"> </label>',
        '<label class="field"><span>Retenção (bytes)</span><input name="retention_bytes" type="number" min="0" placeholder="sem limite"> </label>',
        "</div>",
        '<p class="hint">Cada tópico recebe também um tópico de dead letter com o sufixo <code>.dlq</code>.</p>',
      ].join(""),
      submitLabel: "Criar tópico",
      onSubmit: async (fd) => {
        const payload = { name: String(fd.get("name") || "").trim() };
        const partitions = String(fd.get("partitions") || "").trim();
        const retentionMs = String(fd.get("retention_ms") || "").trim();
        const retentionBytes = String(fd.get("retention_bytes") || "").trim();
        if (partitions) payload.partitions = Number(partitions);
        if (retentionMs) payload.retention_ms = Number(retentionMs);
        if (retentionBytes) payload.retention_bytes = Number(retentionBytes);
        await api("/v1/topics", { method: "POST", body: JSON.stringify(payload) });
        toast("Tópico " + payload.name + " criado.");
        location.hash = "#/topic/" + encodeURIComponent(payload.name);
      },
    });
  }

  /** Attaches topic row actions (purge/delete) for a rendered container. */
  function bindTopicActions() {
    view.addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-action]");
      if (!btn) return;
      const topic = btn.dataset.topic;
      if (!topic) return;
      try {
        if (btn.dataset.action === "purge-topic") {
          const ok = await confirmDialog("Limpar tópico", "Todas as mensagens de <code>" + esc(topic) +
            "</code> serão removidas. Os offsets continuam avançando e os grupos não são alterados.", "Limpar mensagens", true);
          if (!ok) return;
          await api("/v1/topics/" + encodeURIComponent(topic) + "/purge", { method: "POST" });
          toast("Mensagens de " + topic + " removidas.");
        } else if (btn.dataset.action === "delete-topic") {
          const ok = await confirmDialog("Excluir tópico", "O tópico <code>" + esc(topic) +
            "</code>, suas mensagens, grupos e o tópico de dead letter serão apagados do disco. Esta ação não pode ser desfeita.",
            "Excluir tópico", true);
          if (!ok) return;
          await api("/v1/topics/" + encodeURIComponent(topic), { method: "DELETE" });
          toast("Tópico " + topic + " excluído.");
          if (parseHash().name === "topic") location.hash = "#/topics";
        }
        route(true);
      } catch (err) {
        toast(err.message, "bad");
      }
    });
  }

  /* ---------- topic detail ---------- */

  async function renderTopic(name) {
    const enc = encodeURIComponent(name);
    const data = await api("/v1/topics/" + enc);
    const groups = await api("/v1/topics/" + enc + "/groups");
    state.topic = data;
    const isDLQ = name.endsWith(".dlq");
    setHeader(name, isDLQ ? "tópico de dead letter" : "tópico · " + fmtInt(data.meta.partitions) + " partições");

    const parts = (data.partitions || []).map((p) => [
      "<tr>",
      '<td class="num">' + p.partition + "</td>",
      '<td class="num">' + fmtInt(p.oldest_offset) + "</td>",
      '<td class="num">' + fmtInt(p.next_offset) + "</td>",
      '<td class="num">' + fmtInt(p.messages) + "</td>",
      '<td class="num">' + fmtBytes(p.bytes) + "</td>",
      '<td class="num">' + fmtInt(p.segments) + "</td>",
      "</tr>",
    ].join(""));

    const partitionOptions = (data.partitions || []).map((p) =>
      '<option value="' + p.partition + '">Partição ' + p.partition + " · " + fmtInt(p.messages) + " msgs</option>").join("");

    const groupRows = (groups.groups || []).map((g) => [
      "<tr>",
      '<td><a href="#/group/' + enc + "/" + encodeURIComponent(g.name) + '">' + esc(g.name) + "</a></td>",
      '<td class="num">' + fmtInt(g.members.length) + "</td>",
      '<td class="num">' + fmtInt(g.total_lag) + "</td>",
      '<td class="num">' + fmtInt(g.inflight) + "</td>",
      '<td class="num">' + fmtInt(g.pending_redeliveries) + "</td>",
      "</tr>",
    ].join("")) || "";

    view.innerHTML = [
      '<div class="grid-stats">',
      stat("Mensagens", fmtInt(data.messages), fmtBytes(data.bytes)),
      stat("Partições", fmtInt(data.meta.partitions), fmtInt(data.meta.segment_bytes) + " B/segmento"),
      stat("Grupos", fmtInt(data.groups), "consumindo este tópico"),
      stat("Retenção", data.meta.retention_ms ? fmtMs(data.meta.retention_ms) : "ilimitada",
        data.meta.retention_bytes ? "ou " + fmtBytes(data.meta.retention_bytes) : "sem limite de bytes"),
      "</div>",

      '<div class="panel"><div class="panel-head"><h2>Partições</h2><span class="meta">logs append-only com índice esparso</span></div>' +
      '<div class="panel-body flush">' + (parts ? '<div class="table-wrap"><table><thead><tr><th class="num">Partição</th><th class="num">Mais antigo</th>' +
        '<th class="num">Próximo</th><th class="num">Mensagens</th><th class="num">Bytes</th><th class="num">Segmentos</th></tr></thead>' +
        "<tbody>" + parts + "</tbody></table></div>" : empty("Sem partições", "")) + "</div></div>",

      '<div class="panel"><div class="panel-head"><div class="inline-form">' +
      '<label class="field"><span>Partição</span><select id="msg-partition">' + partitionOptions + "</select></label>" +
      '<label class="field narrow"><span>Offset</span><input id="msg-offset" value="earliest" autocomplete="off"></label>' +
      '<label class="field narrow"><span>Limite</span><input id="msg-limit" type="number" min="1" max="200" value="25"></label>' +
      '<button class="btn" type="button" id="msg-load">Carregar</button>' +
      "</div>" +
      '<div class="actions"><button class="btn primary" type="button" id="msg-publish">Publicar</button></div></div>' +
      '<div id="msg-table" class="panel-body flush">' + empty("Carregando mensagens", "") + "</div>" +
      '<div class="panel-body" style="padding-top:0"><div class="actions"><button class="btn small" type="button" id="msg-more" hidden>Carregar mais</button></div></div></div>',

      '<div class="panel"><div class="panel-head"><h2>Grupos de consumidores</h2><span class="meta">lag e entregas em voo</span></div>' +
      '<div class="panel-body flush">' + (groupRows ? '<div class="table-wrap"><table><thead><tr><th>Grupo</th><th class="num">Membros</th>' +
        '<th class="num">Lag</th><th class="num">Em voo</th><th class="num">Reentregas</th></tr></thead><tbody>' + groupRows +
        "</tbody></table></div>" : empty("Nenhum grupo ainda", "Consumidores criam o grupo na primeira leitura.")) + "</div></div>",

      '<div class="panel"><div class="panel-head"><h2>Configuração</h2><span class="meta">aplicada imediatamente a todas as partições</span></div>' +
      '<div class="panel-body"><form id="retention-form" class="row">' +
      '<label class="field"><span>Retenção por tempo (ms)</span><input name="retention_ms" type="number" min="0" value="' + data.meta.retention_ms + '"></label>' +
      '<label class="field"><span>Retenção por tamanho (bytes)</span><input name="retention_bytes" type="number" min="0" value="' + data.meta.retention_bytes + '"></label>' +
      '<button class="btn" type="submit">Salvar</button></form>' +
      '<hr class="divider"><div class="actions" style="margin-top:10px">' +
      '<button class="btn" type="button" data-action="purge-current">Limpar mensagens</button>' +
      '<button class="btn danger" type="button" data-action="delete-current">Excluir tópico</button></div></div></div>',
    ].join("");

    $("#msg-publish").addEventListener("click", () => publishDialog(name));
    $("#msg-load").addEventListener("click", () => loadMessages(name, true));
    $("#msg-more").addEventListener("click", () => loadMessages(name, false));
    $("#msg-partition").addEventListener("change", () => loadMessages(name, true));
    $("#msg-offset").addEventListener("keydown", (e) => { if (e.key === "Enter") loadMessages(name, true); });
    $("#retention-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      try {
        await api("/v1/topics/" + enc, {
          method: "PATCH",
          body: JSON.stringify({
            retention_ms: Number(new FormData(e.target).get("retention_ms")),
            retention_bytes: Number(new FormData(e.target).get("retention_bytes")),
          }),
        });
        toast("Retenção atualizada.");
        route(true);
      } catch (err) { toast(err.message, "bad"); }
    });
    view.addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-action]");
      if (!btn) return;
      try {
        if (btn.dataset.action === "purge-current") {
          const ok = await confirmDialog("Limpar tópico", "Todas as mensagens de <code>" + esc(name) +
            "</code> serão removidas. Os offsets continuam avançando.", "Limpar mensagens", true);
          if (!ok) return;
          await api("/v1/topics/" + enc + "/purge", { method: "POST" });
          toast("Mensagens removidas.");
        } else if (btn.dataset.action === "delete-current") {
          const ok = await confirmDialog("Excluir tópico", "O tópico <code>" + esc(name) +
            "</code> e o dead letter serão apagados. Ação irreversível.", "Excluir tópico", true);
          if (!ok) return;
          await api("/v1/topics/" + enc, { method: "DELETE" });
          toast("Tópico excluído.");
          location.hash = "#/topics";
          return;
        }
        route(true);
      } catch (err) { toast(err.message, "bad"); }
    });
    view.addEventListener("click", (e) => {
      const row = e.target.closest("tr[data-msg-index]");
      if (!row) return;
      const msg = state.messages[Number(row.dataset.msgIndex)];
      if (msg) showMessage(msg);
    });

    // Initial load of the first partition.
    if (data.partitions && data.partitions.length) {
      const first = data.partitions[0];
      $("#msg-offset").value = first.messages > 0 ? String(first.oldest_offset) : "latest";
      await loadMessages(name, true);
    }
    markRefresh();
  }

  async function loadMessages(topic, reset) {
    const partition = Number($("#msg-partition").value);
    const offset = reset ? ($("#msg-offset").value.trim() || "earliest") : String(state.msgCursor);
    const limit = Math.min(200, Math.max(1, Number($("#msg-limit").value) || 25));
    const enc = encodeURIComponent(topic);
    try {
      const data = await api("/v1/topics/" + enc + "/messages?partition=" + partition +
        "&offset=" + encodeURIComponent(offset) + "&limit=" + limit);
      const msgs = data.messages || [];
      if (reset) {
        state.messages = msgs;
      } else {
        state.messages = state.messages.concat(msgs);
      }
      state.msgCursor = data.next_offset;
      const startIndex = reset ? 0 : state.messages.length - msgs.length;
      const rows = msgs.map((m, i) => [
        "<tr data-msg-index=\"" + (startIndex + i) + "\" style=\"cursor:pointer\" title=\"Abrir mensagem\">",
        '<td class="num">' + fmtInt(m.offset) + "</td>",
        '<td class="nowrap muted">' + esc(fmtDate(m.timestamp)) + "</td>",
        '<td class="preview">' + (m.msg_id ? esc(m.msg_id) : '<span class="muted">—</span>') + "</td>",
        '<td class="preview">' + (m.key_base64 ? '<span class="muted">base64</span>' : esc(m.key || "—")) + "</td>",
        '<td class="preview">' + preview(m) + "</td>",
        '<td class="num">' + fmtInt((m.headers || []).length) + "</td>",
        '<td class="num">' + fmtInt(m.attempts || 0) + "</td>",
        "</tr>",
      ].join(""));
      $("#msg-table").innerHTML = msgs.length
        ? '<div class="table-wrap"><table><thead><tr><th class="num">Offset</th><th>Horário</th><th>msg_id</th><th>Chave</th><th>Valor</th>' +
          '<th class="num">Headers</th><th class="num">Tentativas</th></tr></thead><tbody>' + rows.join("") + "</tbody></table></div>"
        : empty("Nenhuma mensagem neste intervalo", "Ajuste o offset ou publique uma mensagem.");
      $("#msg-more").hidden = msgs.length < limit;
      $("#msg-offset").value = String(state.msgCursor);
    } catch (err) {
      $("#msg-table").innerHTML = '<div class="empty"><strong>Falha ao ler mensagens</strong>' + esc(err.message) + "</div>";
    }
  }

  function showMessage(m) {
    const payload = {
      topic: m.topic,
      partition: m.partition,
      offset: m.offset,
      timestamp: m.timestamp,
      // Undefined properties are omitted by JSON.stringify.
      msg_id: m.msg_id || undefined,
      key: m.key_base64 ? { base64: m.key_base64 } : (m.key || null),
      value: m.value_base64 ? { base64: m.value_base64 } : (m.value || null),
      headers: m.headers || [],
      attempts: m.attempts || 0,
    };
    openDialog({
      title: "Mensagem · partição " + m.partition + " · offset " + m.offset,
      body: "<pre>" + esc(JSON.stringify(payload, null, 2)) + "</pre>",
      submitLabel: "Fechar",
      cancelLabel: null,
    });
  }

  function publishDialog(topic) {
    const parts = (state.topic && state.topic.partitions) || [];
    const options = '<option value="">automática</option>' + parts.map((p) =>
      '<option value="' + p.partition + '">Partição ' + p.partition + "</option>").join("");
    openDialog({
      title: "Publicar em " + topic,
      body: [
        '<div class="row"><label class="field narrow"><span>Partição</span><select name="partition">' + options + "</select></label>" +
        '<label class="field"><span>Chave (opcional)</span><input name="key" autocomplete="off" placeholder="chave de particionamento"></label></div>',
        '<label class="field"><span>msg_id (opcional)</span><input name="msg_id" autocomplete="off" maxlength="256" placeholder="idempotência dentro da janela de deduplicação"></label>',
        '<label class="field"><span>Valor</span><textarea name="value" rows="6" placeholder="conteúdo da mensagem"></textarea></label>',
        '<p class="hint">Com chave, o particionamento é por hash; sem chave, round-robin. Sem partição explícita o broker decide. ' +
        "Com <code>msg_id</code>, reenviar a mesma mensagem dentro da janela devolve o offset original em vez de gravar de novo.</p>",
      ].join(""),
      submitLabel: "Publicar",
      onSubmit: async (fd) => {
        const msg = { value: String(fd.get("value") || "") };
        const key = String(fd.get("key") || "");
        const msgId = String(fd.get("msg_id") || "");
        const partition = String(fd.get("partition") || "").trim();
        if (key) msg.key = key;
        if (msgId) msg.msg_id = msgId;
        if (partition !== "") msg.partition = Number(partition);
        const res = await api("/v1/topics/" + encodeURIComponent(topic) + "/messages", {
          method: "POST",
          body: JSON.stringify({ messages: [msg] }),
        });
        const first = (res.published || [])[0];
        if (first && first.deduped) {
          toast("Duplicata suprimida: o msg_id já estava na partição " + first.partition + ", offset " + first.offset + ".", "warn");
        } else {
          toast(first ? "Publicada na partição " + first.partition + ", offset " + first.offset + "." : "Mensagem publicada.");
        }
        route(true);
      },
    });
  }

  /* ---------- groups ---------- */

  async function renderGroups() {
    const data = await api("/v1/groups");
    const groups = data.groups || [];
    setHeader("Grupos", fmtInt(groups.length) + " grupos de consumidores");
    const rows = groups.map((g) => [
      "<tr>",
      '<td><a href="#/group/' + encodeURIComponent(g.topic) + "/" + encodeURIComponent(g.name) + '">' + esc(g.name) + "</a></td>",
      '<td><a href="#/topic/' + encodeURIComponent(g.topic) + '">' + esc(g.topic) + "</a></td>",
      '<td class="num">' + fmtInt(g.members.length) + "</td>",
      '<td class="num">' + fmtInt(g.total_lag) + "</td>",
      '<td class="num">' + fmtInt(g.inflight) + "</td>",
      '<td class="num">' + fmtInt(g.pending_redeliveries) + "</td>",
      "</tr>",
    ].join(""));
    view.innerHTML = '<div class="panel"><div class="panel-head"><h2>Consumidores registrados</h2>' +
      '<span class="meta">offsets persistidos em disco</span></div><div class="panel-body flush">' +
      (rows.length ? '<div class="table-wrap"><table><thead><tr><th>Grupo</th><th>Tópico</th><th class="num">Membros</th>' +
        '<th class="num">Lag</th><th class="num">Em voo</th><th class="num">Reentregas</th></tr></thead><tbody>' +
        rows.join("") + "</tbody></table></div>" : empty("Nenhum grupo ainda", "Grupos aparecem quando um consumidor faz a primeira leitura.")) +
      "</div></div>";
    markRefresh();
  }

  async function renderGroup(topic, name) {
    const enc = encodeURIComponent(topic);
    const g = await api("/v1/topics/" + enc + "/groups/" + encodeURIComponent(name));
    setHeader("Grupo " + name, "tópico " + topic);
    const members = (g.members || []).map((m) =>
      '<span class="chip plain">' + esc(m.id) + " · " + esc(fmtTime(m.last_seen)) + "</span>").join("");
    const rows = (g.partitions || []).map((p) => [
      "<tr>",
      '<td class="num">' + p.partition + "</td>",
      "<td>" + (p.consumer ? esc(p.consumer) : '<span class="muted">livre</span>') + "</td>",
      '<td class="num">' + fmtInt(p.committed_offset) + "</td>",
      '<td class="num">' + fmtInt(p.delivered_offset) + "</td>",
      '<td class="num">' + fmtInt(p.next_offset) + "</td>",
      '<td class="num">' + fmtInt(p.inflight) + "</td>",
      '<td class="num">' + fmtInt(p.lag) + "</td>",
      "</tr>",
    ].join(""));
    view.innerHTML = [
      '<div class="grid-stats">',
      stat("Lag total", fmtInt(g.total_lag), "mensagens pendentes"),
      stat("Em voo", fmtInt(g.inflight), "entregues, sem ack"),
      stat("Reentregas", fmtInt(g.pending_redeliveries), "na fila de reentrega"),
      stat("Membros", fmtInt((g.members || []).length), "sessões ativas"),
      "</div>",
      '<div class="panel"><div class="panel-head"><h2>Partições</h2><span class="meta">atribuição atual do grupo</span></div>' +
      '<div class="panel-body flush"><div class="table-wrap"><table><thead><tr><th class="num">Partição</th><th>Consumidor</th>' +
      '<th class="num">Commit</th><th class="num">Entregue</th><th class="num">Próximo</th><th class="num">Em voo</th>' +
      '<th class="num">Lag</th></tr></thead><tbody>' + (rows || "") + "</tbody></table></div>" +
      (rows ? "" : empty("Sem partições", "")) + "</div></div>",

      '<div class="panel"><div class="panel-head"><h2>Membros</h2></div><div class="panel-body">' +
      (members || '<p class="muted small">Nenhuma sessão ativa. O grupo mantém os offsets mesmo sem consumidores.</p>') + "</div></div>",

      '<div class="panel"><div class="panel-head"><h2>Reposicionar offset</h2><span class="meta">afeta apenas este grupo</span></div>' +
      '<div class="panel-body"><form id="reset-form" class="row">' +
      '<label class="field narrow"><span>Partição</span><select name="partition">' +
      '<option value="">todas</option>' + (g.partitions || []).map((p) => '<option value="' + p.partition + '">' + p.partition + "</option>").join("") +
      "</select></label>" +
      '<label class="field narrow"><span>Destino</span><select name="mode">' +
      '<option value="earliest">earliest</option><option value="latest">latest</option>' +
      '<option value="number">número</option><option value="timestamp">timestamp</option>' +
      "</select></label>" +
      '<label class="field narrow"><span>Offset</span><input name="offset" type="number" min="0" placeholder="somente número"></label>' +
      '<label class="field"><span>Horário</span><input name="timestamp" type="datetime-local" step="1"></label>' +
      '<button class="btn" type="submit">Aplicar</button></form>' +
      '<p class="hint">Escolha um destino só: <code>earliest</code>, <code>latest</code>, um offset numérico ou um horário. ' +
      "Com horário, o grupo assume o primeiro offset gravado a partir dele, nesta partição ou em todas.</p>" +
      '<hr class="divider"><div class="actions" style="margin-top:10px">' +
      '<button class="btn danger" type="button" id="delete-group">Excluir grupo</button></div></div></div>',
    ].join("");

    $("#reset-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const fd = new FormData(e.target);
      const mode = String(fd.get("mode"));
      const partition = String(fd.get("partition") || "");
      const body = {};
      if (mode === "number") {
        const offset = String(fd.get("offset") || "").trim();
        if (!offset) {
          toast("Informe o offset numérico.", "warn");
          return;
        }
        body.offset = offset;
      } else if (mode === "timestamp") {
        const raw = String(fd.get("timestamp") || "").trim();
        const when = raw ? new Date(raw) : null;
        if (!when || isNaN(when.getTime())) {
          toast("Informe um horário válido.", "warn");
          return;
        }
        body.timestamp = when.toISOString();
      } else {
        body.offset = mode;
      }
      if (partition !== "") body.partition = Number(partition);
      try {
        await api("/v1/topics/" + enc + "/groups/" + encodeURIComponent(name) + "/reset", {
          method: "POST",
          body: JSON.stringify(body),
        });
        toast("Offset reposicionado.");
        route(true);
      } catch (err) { toast(err.message, "bad"); }
    });
    $("#delete-group").addEventListener("click", async () => {
      const ok = await confirmDialog("Excluir grupo", "Os offsets de <code>" + esc(name) +
        "</code> em <code>" + esc(topic) + "</code> serão apagados. Consumidores ativos recomeçam do earliest.", "Excluir grupo", true);
      if (!ok) return;
      try {
        await api("/v1/topics/" + enc + "/groups/" + encodeURIComponent(name), { method: "DELETE" });
        toast("Grupo excluído.");
        location.hash = "#/groups";
      } catch (err) { toast(err.message, "bad"); }
    });
    markRefresh();
  }

  /* ---------- keys ---------- */

  async function renderKeys() {
    const data = await api("/v1/keys");
    const keys = data.keys || [];
    setHeader("Chaves de API", (data.auth_model === "bearer" ? "autenticação por bearer token" : "") +
      (data.keys.some((k) => k.source === "env") ? " · chaves de ambiente são somente leitura na interface" : ""));
    const rows = keys.map((k) => [
      "<tr>",
      '<td class="strong">' + esc(k.name || "—") + "</td>",
      '<td><span class="chip ' + (k.role === "admin" ? "warn" : "plain") + '">' + esc(k.role) + "</span></td>",
      '<td class="mono">' + esc(k.prefix || "—") + "…</td>",
      '<td><span class="chip plain">' + esc(k.source) + "</span></td>",
      '<td class="nowrap muted">' + esc(fmtDate(k.created_at)) + "</td>",
      '<td class="actions">' + (k.source === "api"
        ? '<button class="btn small danger" type="button" data-key="' + esc(k.id) + '" data-name="' + esc(k.name) + '">Revogar</button>'
        : '<span class="muted small">definida por ambiente</span>') + "</td>",
      "</tr>",
    ].join(""));
    view.innerHTML = [
      '<div class="panel"><div class="panel-head"><h2>Chaves</h2>',
      '<div class="actions"><button class="btn primary" type="button" id="new-key">Nova chave</button></div></div>',
      '<div class="panel-body flush">' + (rows.length ? '<div class="table-wrap"><table><thead><tr><th>Nome</th><th>Papel</th>' +
        '<th>Prefixo</th><th>Origem</th><th>Criada</th><th>Ações</th></tr></thead><tbody>' + rows.join("") +
        "</tbody></table></div>" : empty("Nenhuma chave dinâmica", "Chaves de ambiente aparecem aqui quando configuradas.")) + "</div></div>",
      '<p class="hint">Papéis: <code>read</code> lê tópicos, mensagens e grupos; <code>write</code> também publica e cria tópicos; ' +
      "<code>admin</code> altera retenção, limpa, exclui e gerencia chaves.</p>",
    ].join("");

    $("#new-key").addEventListener("click", createKeyDialog);
    view.addEventListener("click", async (e) => {
      const btn = e.target.closest("button[data-key]");
      if (!btn) return;
      const ok = await confirmDialog("Revogar chave", "A chave <code>" + esc(btn.dataset.name) +
        "</code> deixa de funcionar imediatamente.", "Revogar", true);
      if (!ok) return;
      try {
        await api("/v1/keys/" + encodeURIComponent(btn.dataset.key), { method: "DELETE" });
        toast("Chave revogada.");
        route(true);
      } catch (err) { toast(err.message, "bad"); }
    });
    markRefresh();
  }

  function createKeyDialog() {
    openDialog({
      title: "Nova chave de API",
      body: [
        '<label class="field"><span>Nome</span><input name="name" required maxlength="64" placeholder="ci-deploy" autocomplete="off">' +
        '<span class="hint">Serve para identificar a chave na auditoria.</span></label>',
        '<label class="field"><span>Papel</span><select name="role">' +
        '<option value="read">read — somente leitura</option>' +
        '<option value="write" selected>write — leitura e publicação</option>' +
        '<option value="admin">admin — controle total</option></select></label>',
      ].join(""),
      submitLabel: "Criar chave",
      onSubmit: async (fd) => {
        const res = await api("/v1/keys", {
          method: "POST",
          body: JSON.stringify({ name: String(fd.get("name") || "").trim(), role: String(fd.get("role")) }),
        });
        route(true);
        showToken(res.token, res.key);
      },
    });
  }

  function showToken(token, key) {
    openDialog({
      title: "Chave criada",
      body: [
        '<p class="small">Copie o token agora. Ele não é armazenado em texto puro e não será exibido de novo.</p>',
        '<div class="copy-row"><input id="new-token" class="mono" readonly value="' + esc(token) + '">' +
        '<button class="btn" type="button" id="copy-token">Copiar</button></div>',
        '<dl class="kv"><dt>Nome</dt><dd>' + esc(key.name) + "</dd><dt>Papel</dt><dd>" + esc(key.role) + "</dd>" +
        "<dt>Prefixo</dt><dd class=\"mono\">" + esc(key.prefix) + "…</dd></dl>",
      ].join(""),
      submitLabel: "Concluir",
      cancelLabel: null,
    });
    $("#copy-token").addEventListener("click", () => {
      const input = $("#new-token");
      input.select();
      copyText(input.value);
    });
  }

  /* ---------- audit ---------- */

  async function renderAudit() {
    const data = await api("/v1/audit?limit=200");
    const entries = data.entries || [];
    setHeader("Auditoria", "ações administrativas, mais recentes primeiro");
    const rows = entries.map((e) => [
      "<tr>",
      '<td class="nowrap muted">' + esc(fmtDate(e.time)) + "</td>",
      '<td class="mono">' + esc(e.actor || "—") + "</td>",
      "<td>" + esc(e.role || "—") + "</td>",
      '<td class="mono">' + esc(e.action) + "</td>",
      "<td>" + esc(e.target || "—") + "</td>",
      '<td class="muted">' + esc(e.remote || "—") + "</td>",
      '<td class="preview" title="' + esc(e.detail || "") + '">' + esc(e.detail || "") + "</td>",
      "</tr>",
    ].join(""));
    view.innerHTML = '<div class="panel"><div class="panel-head"><h2>Eventos</h2><span class="meta">' +
      fmtInt(entries.length) + " registros</span></div><div class=\"panel-body flush\">" +
      (rows.length ? '<div class="table-wrap"><table><thead><tr><th>Quando</th><th>Ator</th><th>Papel</th><th>Ação</th>' +
        "<th>Alvo</th><th>Origem</th><th>Detalhe</th></tr></thead><tbody>" + rows.join("") + "</tbody></table></div>"
        : empty("Nenhuma ação registrada", "Criação, alteração e exclusão via API aparecem aqui.")) + "</div></div>";
    markRefresh();
  }

  /* ---------- server ---------- */

  async function renderServer() {
    const data = await api("/v1/server");
    state.server = data;
    setHeader("Servidor", "configuração efetiva do processo");
    const peer = location.origin;
    view.innerHTML = [
      '<div class="panel"><div class="panel-head"><h2>Conexão</h2></div><div class="panel-body"><dl class="kv">',
      kv("Endereço", peer),
      kv("Versão", data.version),
      kv("Iniciado em", fmtDate(data.started_at)),
      kv("Uptime", fmtDuration(data.uptime_seconds)),
      kv("Diretório de dados", data.data_dir),
      kv("Autenticação", data.auth_enabled ? "ativa (bearer token)" : "desativada — configure TINYTUNNEL_API_KEYS"),
      kv("Chave neste navegador", state.token ? "configurada" : "nenhuma"),
      "</dl><div class=\"actions\" style=\"margin-top:12px\">" +
      '<button class="btn" type="button" id="change-token">Trocar chave</button></div></div></div>',

      '<div class="panel"><div class="panel-head"><h2>Limites e políticas</h2><span class="meta">definidos por variáveis de ambiente</span></div>' +
      '<div class="panel-body"><dl class="kv">',
      kv("Mensagem máxima", fmtBytes(data.limits.max_message_bytes)),
      kv("Lote máximo", fmtInt(data.limits.max_batch) + " mensagens"),
      kv("Em voo por consumidor", data.limits.max_ack_pending ? fmtInt(data.limits.max_ack_pending) + " mensagens" : "sem limite"),
      kv("Tempo de visibilidade", fmtMs(data.limits.visibility_timeout_ms)),
      kv("Máximo de tentativas", fmtInt(data.limits.max_attempts)),
      kv("Timeout de sessão", fmtMs(data.limits.session_timeout_ms)),
      kv("Janela de deduplicação", data.limits.dedupe_window_ms ? fmtMs(data.limits.dedupe_window_ms) : "desativada"),
      kv("Espera de drenagem (WebSocket)", fmtMs(data.limits.drain_timeout_ms)),
      kv("Partições padrão", fmtInt(data.limits.default_partitions)),
      kv("Retenção padrão", fmtMs(data.limits.default_retention_ms)),
      kv("Criação automática", data.limits.auto_create_topics ? "sim" : "não"),
      kv("fsync", data.limits.fsync),
      "</dl></div></div>",

      '<div class="panel"><div class="panel-head"><h2>API</h2><span class="meta">mesmos dados do console</span></div>' +
      '<div class="panel-body"><dl class="kv">' +
      kv("Saúde", "GET /healthz") +
      kv("Tópicos", "GET /v1/topics") +
      kv("Publicar", "POST /v1/topics/{tópico}/messages") +
      kv("Consumir", "POST /v1/topics/{tópico}/consume") +
      kv("Streaming", "GET /v1/ws (WebSocket)") +
      kv("Métricas", "GET /metrics") +
      "</dl><p class=\"hint\" style=\"margin-top:10px\">A documentação completa está em docs/API.md no repositório.</p></div></div>",
    ].join("");
    $("#change-token").addEventListener("click", () => showLogin(""));
    markRefresh();
  }

  /* ---------- router ---------- */

  async function route(silent) {
    if (!state.token && login.hidden === false) return;
    const r = parseHash();
    markNav(r.name);
    const seq = ++state.loadSeq;
    try {
      if (r.name === "topics") await renderTopics(silent);
      else if (r.name === "topic" && r.parts[0]) await renderTopic(r.parts[0]);
      else if (r.name === "groups") await renderGroups();
      else if (r.name === "group" && r.parts[0] && r.parts[1]) await renderGroup(r.parts[0], r.parts[1]);
      else if (r.name === "keys") await renderKeys();
      else if (r.name === "audit") await renderAudit();
      else if (r.name === "server") await renderServer();
      else await renderOverview();
      if (seq !== state.loadSeq) return;
    } catch (err) {
      if (err.status === 401) return;
      errorPanel(err, () => route(false));
    }
  }

  /* ---------- auth / boot ---------- */

  function showLogin(message) {
    app.hidden = true;
    login.hidden = false;
    const err = $("#login-error");
    if (message) {
      err.textContent = message;
      err.hidden = false;
    } else {
      err.hidden = true;
    }
    $("#login-token").value = "";
    $("#login-token").focus();
  }

  function showApp() {
    login.hidden = true;
    app.hidden = false;
    checkHealth();
  }

  $("#login-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const token = $("#login-token").value.trim();
    if (!token) return;
    state.token = token;
    try {
      await api("/v1/server");
      sessionStorage.setItem("tt.token", token);
      showApp();
      toast("Conectado.");
      if (!location.hash) location.hash = "#/overview";
      route(false);
    } catch (err) {
      state.token = "";
      showLogin(err.message);
    }
  });

  $("#logout").addEventListener("click", () => {
    state.token = "";
    sessionStorage.removeItem("tt.token");
    showLogin("");
  });

  $("#refresh").addEventListener("click", () => {
    route(false);
  });

  window.addEventListener("hashchange", () => route(false));

  // Auto refresh the read-only views, never while typing or with a dialog open.
  setInterval(() => {
    if (document.hidden || modal.open || app.hidden) return;
    checkHealth();
    const active = document.activeElement;
    if (active && ["INPUT", "SELECT", "TEXTAREA"].includes(active.tagName)) return;
    const r = parseHash();
    if (["overview", "topics", "groups"].includes(r.name)) route(true);
  }, 5000);

  // Initial load: try the stored token, otherwise ask for one.
  (async function boot() {
    if (!state.token) {
      try {
        const data = await api("/v1/server");
        state.server = data;
        showApp();
        route(false);
        return;
      } catch (err) {
        if (err.status === 401) {
          showLogin("");
          return;
        }
        showApp();
        errorPanel(err, () => boot());
        return;
      }
    }
    try {
      const data = await api("/v1/server");
      state.server = data;
      showApp();
      route(false);
    } catch (err) {
      if (err.status === 401) {
        showLogin("A chave configurada não é mais válida.");
        return;
      }
      showApp();
      errorPanel(err, () => boot());
    }
  })();
})();
