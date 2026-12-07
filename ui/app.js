// Konan : Unified Data Lineage & AI Copilot (Airflow · Spark · dbt).
// Vanilla JS + SVG explorer, zero frontend build dependencies.
"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const SVG = "http://www.w3.org/2000/svg";
const MAX_RENDER_NODES = 120;

const I18N = {
  en: {
    slogan: "Unified lineage across <b>Airflow, Spark &amp; dbt</b>.",
    tabCopilot: "Copilot",
    tabIntegrations: "Integrations",
    tabExecutions: "Executions",
    themeDark: "Switch to dark mode",
    themeLight: "Switch to light mode",
    fullMap: "Unified map",
    importBtn: "Import dbt project",
    projectsBtn: "Choose dbt project",
    projectsTitle: "dbt Projects",
    projectsSub: "Choose a dbt project to load into the unified graph alongside Airflow and Spark.",
    importNew: "Import a new dbt project",
    chooseProject: "Choose dbt project",
    load: "Load", loaded: "Loaded", unload: "Unload",
    importedOn: "imported", noCatalog: "no catalog.json",
    noSaved: "No dbt project imported yet.",
    unloadConfirm: "Unload this dbt project? Airflow and Spark metadata will be kept.",
    loadEnrich: "Run the AI enrichment (free when the project has not changed)",
    importTitle: "Import your dbt project",
    importStep1: "In your dbt project, run <code>dbt docs generate</code> (it connects to your warehouse, without rebuilding anything).",
    importStep2: "Drop the files from the <code>target/</code> folder here: <b>manifest.json</b> (required) and <b>catalog.json</b> (for column-level lineage).",
    dropTitle: "Drag the files here or click to choose them",
    dropSub: "manifest.json + catalog.json",
    dialectLabel: "Warehouse SQL:",
    dialectAuto: "detected automatically",
    enrichLabel: "Enrich with AI",
    enrichSub: "Descriptions, PII detection and search by meaning. Calls Azure OpenAI once per table.",
    replaceWarn: "Replacing the dbt project preserves Airflow and Spark metadata in Neo4j.",
    cancel: "Cancel", close: "Close", importGo: "Import", openProject: "Open project",
    needManifest: "manifest.json missing",
    loadedProject: (p, ai) => `dbt project: <b>${p.name}</b>${p.adapter ? ` · ${p.adapter}` : ""}${ai ? "" : " · no AI"}`,
    emptyTitle: "Unified graph is empty",
    emptySub: "Load or import a dbt project (<code>manifest.json</code> + <code>catalog.json</code>) or sync Airflow / Spark from Integrations.",
    placeholderEmpty: "Load data or sync an integration first…",
    welcomeTitle: "Ask anything across your data platform",
    welcomeLead: "Konan connects <b>Apache Airflow</b> DAGs, <b>Apache Spark</b> jobs, and <b>dbt Core</b> models &amp; columns into one Neo4j lineage graph. Ask about origin, cross-platform impact, failed runs, or personal data.",
    tryAsking: "Try asking",
    placeholder: "Ask about lineage, runs, columns or personal data",
    disclaimer: "Konan answers strictly from the unified lineage graph and never exposes personal data values.",
    connected: "Connected",
    offline: "Disconnected",
    connectedTip: (p) => `Konan is connected to Neo4j${p ? ` (dbt: ${p})` : ""}.`,
    offlineTip: "Neo4j is not reachable. Start it with: docker compose up -d",
    thinking: "Searching the unified graph",
    found: "Elements used:",
    techDetails: "Technical details",
    refresh: "Refresh",
    integrationsTitle: "Platform Integrations",
    integrationsSub: "Live connectivity, last synchronization, and manual sync controls for Airflow, Spark, and dbt.",
    executionsTitle: "Pipeline Executions",
    executionsSub: "Runtime execution records from Apache Airflow DAG runs and Apache Spark jobs (distinct from metadata sync status).",
    stats: {
      pipelines: "Airflow DAGs",
      spark_applications: "Spark apps",
      models: "dbt models",
      datasets: "datasets",
      columns: "columns",
      lineage_edges: "lineage links",
      metrics: "KPIs",
      dashboards: "dashboards",
      pii_columns: "PII columns",
      recent_failures: "failed runs",
    },
    kinds: { impact: "Impact", origin: "Origin", pii: "Personal data", context: "Context", map: "Unified map" },
    titles: {
      impact: (f) => `What breaks if ${f} changes`,
      origin: (f) => `Where ${f} comes from`,
      pii: () => "Where the personal data is",
      context: (f) => `${f} in the platform`,
      map: () => "Unified platform lineage",
    },
    explain: {
      impact: (f, n) => `If <b>${f}</b> changes or fails, the <b>${n} element(s) in red</b> are impacted.`,
      origin: (f) => `<b>${f}</b> originates from the elements <b>in blue</b>.`,
      pii: (n, t) => `<b>${n} PII column(s)</b> in <b>${t} table(s)</b> (red outline).`,
      context: (f) => `<b>${f}</b> and its cross-platform upstream/downstream neighborhood.`,
      map: () => "Airflow orchestration → Spark processing → Datasets &amp; dbt models → Metrics &amp; dashboards.",
    },
    legend: { focus: "focus", upstream: "upstream", impacted: "impacted", downstream: "downstream", found: "matched", pii: "contains PII" },
    types: {
      dag: "Airflow DAG",
      task: "Airflow task",
      spark_app: "Spark app",
      spark_job: "Spark job",
      dataset: "dataset",
      seed: "dbt seed",
      source: "dbt source",
      view: "dbt view",
      table: "dbt table",
      metric: "KPI",
      dashboard: "dashboard",
    },
    cardSub: (n) => `Lineage diagram · ${n} node(s) · click to inspect`,
    colPath: "Column-by-column path",
    joins: "Used to join or filter",
    joinOn: "join", filter: "filter", via: "via",
    downstreamCols: "Downstream columns",
    tests: "Tests that would fail",
    piiCols: "PII columns",
    category: "Category", documented: "Documented as PII?", flows: "Flows to", yes: "yes", notDocumented: "no, to document",
    sourceCol: "source column",
    clickNode: "Click any node to inspect metadata. Drag canvas to pan, scroll or use +/− to zoom.",
    f: {
      platform: "Platform", materialized: "Materialized", grain: "Grain", onePer: "one row per",
      tags: "Tags", columns: "Columns", type: "Type", key: "Key", primaryKey: "primary key",
      pii: "PII", refTo: "References", refBy: "Referenced by", tests: "Tests", origin: "Origin",
      formula: "Formula", builtFrom: "Built from", tablesRead: "Tables read", usedBy: "Used by",
      owner: "Owner", link: "Link", builtFromDash: "Built from", warning: "warning",
      back: "Back to table", none: "none", ai: "AI", upstream: "Upstream", downstream: "Downstream",
    },
  },
};
const T = () => I18N.en;

function applyLang() {
  document.querySelectorAll("[data-i18n]").forEach((e) => (e.textContent = T()[e.dataset.i18n]));
  document.querySelectorAll("[data-i18n-html]").forEach((e) => (e.innerHTML = T()[e.dataset.i18nHtml]));
  $("#ask-input").placeholder = T().placeholder;
  loadExamples();
  renderStats();
  setThemeLabel();
  if (current) openArtifact(current);
  setStatus();
}

// ---------------------------------------------------------------------------
// Theme
// ---------------------------------------------------------------------------
function setThemeLabel() {
  const label = document.documentElement.dataset.theme === "dark" ? T().themeLight : T().themeDark;
  $("#theme").title = label;
  $("#theme").setAttribute("aria-label", label);
}
$("#theme").addEventListener("click", () => {
  const next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
  document.documentElement.dataset.theme = next;
  localStorage.setItem("konan-theme", next);
  setThemeLabel();
});

// ---------------------------------------------------------------------------
// Workspace view tabs
// ---------------------------------------------------------------------------
function switchView(viewName) {
  document.querySelectorAll(".nav-tab").forEach((b) => b.classList.toggle("active", b.dataset.view === viewName));
  $("#view-copilot").hidden = viewName !== "copilot";
  $("#view-integrations").hidden = viewName !== "integrations";
  $("#view-executions").hidden = viewName !== "executions";
  if (viewName === "integrations") loadIntegrations();
  if (viewName === "executions") loadExecutions();
}
document.querySelectorAll(".nav-tab").forEach((btn) => btn.addEventListener("click", () => switchView(btn.dataset.view)));
$("#btn-open-integrations-empty")?.addEventListener("click", () => switchView("integrations"));

// ---------------------------------------------------------------------------
// API helper
// ---------------------------------------------------------------------------
// Optional API key (server KONAN_API_KEY): asked once on a 401, kept in localStorage.
function authHeaders() {
  const key = localStorage.getItem("konan-api-key");
  return key ? { "X-API-Key": key } : {};
}
async function fetchWithKey(url, init = {}) {
  let res = await fetch(url, { ...init, headers: { ...(init.headers || {}), ...authHeaders() } });
  if (res.status === 401) {
    const key = prompt("This Konan server needs an API key (KONAN_API_KEY):");
    if (key) {
      localStorage.setItem("konan-api-key", key.trim());
      res = await fetch(url, { ...init, headers: { ...(init.headers || {}), ...authHeaders() } });
    }
  }
  return res;
}

async function api(path, options = {}) {
  const res = await fetchWithKey("/api" + path, {
    headers: { "Content-Type": "application/json" },
    ...options,
    body: options.body ? JSON.stringify(options.body) : undefined,
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    let msg = data.detail ?? res.statusText;
    if (Array.isArray(msg)) msg = msg.map((d) => d.msg).join(" ; ");
    throw new Error(msg);
  }
  return data;
}

let stats = null, health = null;
async function loadExamples() {
  if (!$("#examples")) return;
  const list = await api("/examples?lang=en").catch(() => []);
  if ($("#examples")) $("#examples").innerHTML = list.map(([k, q]) => `<li><button type="button"><small>${esc(k)}</small><span>${esc(q)}</span></button></li>`).join("");
}

function renderStats() {
  if (!stats) return;
  const hasAny = Boolean(stats.models || stats.sources || stats.pipelines || stats.spark_applications || stats.datasets);
  $("#btn-map").hidden = !hasAny;
  $("#btn-projects").innerHTML = `${esc(stats.project ? stats.project.name : T().projectsBtn)}<svg width="15" height="15" aria-hidden="true"><use href="#i-chevron"/></svg>`;
  if ($("#welcome")) {
    $("#empty").hidden = hasAny;
    ["#stats", "#examples", ".examples-title", "#integration-badges"].forEach((sel) => ($(sel).hidden = !hasAny));
  }
  $("#ask-input").placeholder = !hasAny ? T().placeholderEmpty : T().placeholder;
  if ($("#project")) {
    $("#project").innerHTML = stats.project
      ? T().loadedProject({ ...stats.project, name: esc(stats.project.name), adapter: esc(stats.project.adapter ?? "") }, stats.ai_described > 0)
      : "";
  }
  const lines = [
    { key: "airflow", label: "Airflow", count: stats.pipelines, unit: ["DAG", "DAGs"], does: "orchestration" },
    { key: "spark", label: "Spark", count: stats.spark_applications, unit: ["app", "apps"], does: "processing" },
    { key: "dbt", label: "dbt", count: stats.models, unit: ["model", "models"], does: "transformation" },
  ].map((l) => {
    const item = stats.integrations?.[l.key] || {};
    return { ...l, ok: Boolean(item.connected || (l.key === "dbt" && stats.project)) };
  });
  const many = (l) => `${l.count ?? 0} ${l.unit[(l.count ?? 0) === 1 ? 0 : 1]}`;
  const lineLabel = (l) => (l.ok ? many(l) : "no service");
  $("#line-status").innerHTML = lines
    .map((l) => `<span class="ls ${l.ok ? "" : "off"}" title="${esc(l.label)}: ${l.ok ? "connected" : "disconnected"}"><i class="sw ${l.key}"></i><b>${esc(l.label)}</b><code>${esc(lineLabel(l))}</code></span>`)
    .join("");
  if ($("#integration-badges")) {
    $("#integration-badges").innerHTML = lines
      .map((l) => `<div class="net-row ${l.ok ? "" : "off"}"><i class="ln sw ${l.key}"></i><b>${esc(l.label)}</b><span>${esc(l.does)}${l.ok ? `, ${esc(many(l))}` : ", not connected"}</span><em>${l.ok ? "in service" : "no service"}</em></div>`)
      .join("");
  }
  const shown = ["pipelines", "spark_applications", "models", "datasets", "columns", "lineage_edges", "pii_columns", "recent_failures"];
  $("#stats").innerHTML = Object.entries(T().stats)
    .filter(([k]) => shown.includes(k))
    .map(([k, label]) => {
      const val = stats[k] ?? 0;
      const alertCls = (k === "pii_columns" || k === "recent_failures") && val > 0 ? "alert" : "";
      return `<div class="${alertCls}"><dt>${esc(label)}</dt><dd>${esc(val)}</dd></div>`;
    })
    .join("");
}

function setStatus() {
  if (health === null) return;
  $("#status").className = "status " + (health ? "ok" : "ko");
  $("#status").textContent = health ? T().connected : T().offline;
  $("#status").setAttribute("aria-label", health ? T().connected : T().offline);
  $("#status").title = health ? T().connectedTip(stats?.project?.name) : T().offlineTip;
}

// ---------------------------------------------------------------------------
// Conversation
// ---------------------------------------------------------------------------
function markdown(text) {
  const inline = (s) => esc(s).replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>");
  const out = [];
  let list = null;
  for (const raw of text.split("\n")) {
    const line = raw.trimEnd();
    const ul = line.match(/^\s*[-*]\s+(.*)/), ol = line.match(/^\s*\d+[.)]\s+(.*)/);
    const kind = ul ? "ul" : ol ? "ol" : null;
    if (kind) {
      if (list !== kind) { if (list) out.push(`</${list}>`); out.push(`<${kind}>`); list = kind; }
      out.push(`<li>${inline((ul ?? ol)[1])}</li>`);
      continue;
    }
    if (list) { out.push(`</${list}>`); list = null; }
    if (line.trim()) out.push(`<p>${inline(line.replace(/^#+\s*/, ""))}</p>`);
  }
  if (list) out.push(`</${list}>`);
  return out.join("");
}

const ICON = `<svg viewBox="0 0 28 20" width="28" height="20" aria-hidden="true"><path d="M3 6h8l6 8h8" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/><circle cx="3.5" cy="6" r="2.6" fill="var(--surface)" stroke="currentColor" stroke-width="2"/><circle cx="14" cy="10" r="3.2" fill="var(--surface)" stroke="currentColor" stroke-width="2.2"/><circle cx="24.5" cy="14" r="2.6" fill="var(--surface)" stroke="currentColor" stroke-width="2"/></svg>`;

function addArtifactCard(container, art) {
  const btn = document.createElement("button");
  btn.className = "art-card";
  const paint = () => {
    btn.innerHTML = `<span class="ico">${ICON}</span><span><b>${esc(T().titles[art.intent](art.focus ?? ""))}</b><small>${esc(T().cardSub(art.nodes.length))}</small></span>`;
  };
  paint();
  btn._repaint = paint;
  btn.addEventListener("click", () => openArtifact(art, btn));
  container.append(btn);
  return btn;
}

async function ask(question) {
  switchView("copilot");
  $("#welcome")?.remove();
  const msgs = $("#messages");
  msgs.insertAdjacentHTML("beforeend", `<div class="msg user"><div>${esc(question)}</div></div>`);
  const bot = document.createElement("div");
  bot.className = "msg bot";
  bot.innerHTML = `<img src="/assets/konan-logo.svg" alt="" width="26" height="26"><div class="body"><span class="loading">${esc(T().thinking)}</span></div>`;
  msgs.append(bot);
  msgs.scrollTop = msgs.scrollHeight;
  const send = $(".send");
  send.disabled = true;
  const body = $(".body", bot);
  try {
    const r = await api("/ask", { method: "POST", body: { question } });
    const [simple, details = ""] = (r.answer ?? "").split(/^\s*#{1,4}\s*D[ée]tails?\s*:?\s*$/im);
    body.innerHTML = `<div class="answer">${markdown(simple)}</div>`;
    if (r.diagram?.nodes?.length) {
      addArtifactCard(body, r.diagram);
    }
    const hits = [...new Set(r.hits.map((h) => h.name))];
    const used = hits.length
      ? `<div class="sources">${esc(T().found)} ${hits.map((h) => `<span class="chip" data-node="${esc(h)}">${esc(h)}</span>`).join("")}</div>`
      : "";
    if (details.trim() || used)
      body.insertAdjacentHTML("beforeend", `<details class="tech"><summary>${esc(T().techDetails)}</summary>
        ${details.trim() ? `<div class="answer">${markdown(details)}</div>` : ""}${used}</details>`);
  } catch (e) {
    body.innerHTML = `<div class="error">${esc(e.message)}</div>`;
  } finally {
    send.disabled = false;
    msgs.scrollTop = msgs.scrollHeight;
  }
}

const input = $("#ask-input");
$("#ask-form").addEventListener("submit", (e) => {
  e.preventDefault();
  const q = input.value.trim();
  if (!q) return;
  input.value = "";
  input.style.height = "";
  ask(q);
});
input.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); $("#ask-form").requestSubmit(); }
});
input.addEventListener("input", () => { input.style.height = ""; input.style.height = input.scrollHeight + "px"; });
$("#examples").addEventListener("click", (e) => {
  const b = e.target.closest("button");
  if (b) ask(b.lastChild.textContent);
});

// ---------------------------------------------------------------------------
// Unified Lineage Explorer (SVG + platform filter + search + zoom/pan)
// ---------------------------------------------------------------------------
let current = null, currentCard = null;
let explorerState = { platform: "all", query: "", zoom: 1.0, panX: 0, panY: 0 };

const CX = 184, RY = 80, PAD_X = 110, PAD_Y = 52;
const LINE = { airflow: "--airflow", spark: "--spark", dbt: "--dbt", external: "--dataset" };
const COLORS = {
  dag: "--airflow",
  task: "--airflow",
  spark_app: "--spark",
  spark_job: "--spark",
  dataset: "--dataset",
  seed: "--seed",
  source: "--seed",
  view: "--view",
  table: "--table",
  metric: "--metric",
  dashboard: "--dashboard",
};

function nodeKind(n) {
  if (n.type === "pipeline" || n.kind === "dag") return "dag";
  if (n.type === "task" || n.kind === "task") return "task";
  if (n.type === "sparkapplication" || n.kind === "spark_app") return "spark_app";
  if (n.type === "sparkjob" || n.kind === "spark_job") return "spark_job";
  if (n.type === "dataset" || n.kind === "dataset") return "dataset";
  if (n.type === "dashboard" || n.type === "metric") return n.type;
  if (n.kind === "seed" || n.kind === "source") return n.kind;
  return n.materialized === "view" ? "view" : "table";
}

function nodePlatform(n) {
  if (n.platform) return n.platform.toLowerCase();
  const k = nodeKind(n);
  if (k === "dag" || k === "task") return "airflow";
  if (k === "spark_app" || k === "spark_job") return "spark";
  if (k === "dataset") return "external";
  return "dbt";
}

function svgEl(tag, attrs = {}, text) {
  const e = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (text != null) e.textContent = text;
  return e;
}
const clip = (s, n) => (s.length > n ? s.slice(0, n - 1) + "…" : s);

function filteredGraph(art) {
  let nodes = art.nodes || [];
  const plat = explorerState.platform;
  const q = explorerState.query.trim().toLowerCase();

  if (plat !== "all") {
    nodes = nodes.filter((n) => nodePlatform(n) === plat || (plat !== "dbt" && (n.type === "table" || n.type === "dataset")));
  }
  if (q) {
    nodes = nodes.filter((n) => n.name.toLowerCase().includes(q) || (n.label ?? "").toLowerCase().includes(q));
  }

  let truncated = false;
  if (nodes.length > MAX_RENDER_NODES) {
    truncated = true;
    nodes = nodes.slice(0, MAX_RENDER_NODES);
  }
  const keep = new Set(nodes.map((n) => n.name));
  const edges = (art.edges || []).filter((e) => keep.has(e.source) && keep.has(e.target));
  return { nodes, edges, truncated, total: (art.nodes || []).length };
}

function layout(nodes, edges) {
  const parents = new Map(nodes.map((n) => [n.name, []]));
  const children = new Map(nodes.map((n) => [n.name, []]));
  edges.forEach((e) => { parents.get(e.target)?.push(e.source); children.get(e.source)?.push(e.target); });
  const layer = new Map();
  const depth = (name, seen = new Set()) => {
    if (layer.has(name)) return layer.get(name);
    if (seen.has(name)) return 0;
    seen.add(name);
    const ps = parents.get(name) ?? [];
    const d = ps.length ? Math.max(...ps.map((p) => depth(p, seen) + 1)) : 0;
    layer.set(name, d);
    return d;
  };
  nodes.forEach((n) => depth(n.name));
  const last = Math.max(0, ...layer.values());
  nodes.forEach((n) => { if (n.type === "dashboard") layer.set(n.name, last); });
  const layers = [];
  nodes.forEach((n) => (layers[layer.get(n.name)] ??= []).push(n.name));
  for (let i = 0; i < layers.length; i++) layers[i] ??= [];
  layers.forEach((l) => l.sort());
  const pos = new Map();
  layers.forEach((l) => l.forEach((name, i) => pos.set(name, i)));
  const bary = (name, rel) => {
    const ns = rel.get(name) ?? [];
    return ns.length ? ns.reduce((s, x) => s + (pos.get(x) ?? 0), 0) / ns.length : (pos.get(name) ?? 0);
  };
  for (let it = 0; it < 6; it++) {
    const fwd = it % 2 === 0;
    (fwd ? layers.slice(1) : layers.slice(0, -1).reverse()).forEach((l) => {
      l.sort((a, b) => bary(a, fwd ? parents : children) - bary(b, fwd ? parents : children));
      l.forEach((name, i) => pos.set(name, i));
    });
  }
  const tallest = Math.max(1, ...layers.map((l) => l.length));
  const coords = new Map();
  layers.forEach((l, li) => {
    const off = ((tallest - l.length) * RY) / 2;
    l.forEach((name, i) => coords.set(name, { x: PAD_X + li * CX, y: PAD_Y + off + i * RY }));
  });
  return { coords, width: Math.max(360, PAD_X * 2 + (layers.length - 1) * CX), height: Math.max(200, PAD_Y * 2 + (tallest - 1) * RY) };
}

function applyTransform() {
  const viewport = $("#diagram-viewport");
  if (viewport) {
    viewport.setAttribute("transform", `translate(${explorerState.panX} ${explorerState.panY}) scale(${explorerState.zoom})`);
  }
  const zr = $("#zoom-reset");
  if (zr) zr.textContent = `${Math.round(explorerState.zoom * 100)}%`;
}

// Octilinear route, as on a transit map: straight, then 45 degrees, then straight.
function route(x1, y1, x2, y2) {
  const dx = x2 - x1, dy = y2 - y1, ady = Math.abs(dy), sy = Math.sign(dy);
  if (!dy) return `M${x1} ${y1} H${x2}`;
  if (dx >= ady) {
    const run = Math.min((dx - ady) / 2, 40);
    return `M${x1} ${y1} H${x1 + run} L${x1 + run + ady} ${y2} H${x2}`;
  }
  const s = Math.max(dx / 2, 0);
  return `M${x1} ${y1} L${x1 + s} ${y1 + sy * s} V${y2 - sy * s} L${x2} ${y2}`;
}

function drawDiagram(art) {
  const svg = $("#diagram");
  const { nodes: visNodes, edges: visEdges, truncated, total } = filteredGraph(art);
  const note = $("#graph-note");
  if (truncated) {
    note.hidden = false;
    note.textContent = `Showing ${visNodes.length} of ${total} nodes. Use the platform filter or search box to narrow the graph.`;
  } else if (!visNodes.length) {
    note.hidden = false;
    note.textContent = "No nodes match the current platform or search filter.";
  } else {
    note.hidden = true;
  }

  const { coords, width, height } = layout(visNodes, visEdges);
  svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
  svg.setAttribute("width", width);
  svg.setAttribute("height", height);
  if (explorerState.fit) {
    explorerState.fit = false;
    const room = $("#canvas").clientWidth - 16;
    if (room > 0 && width > room) explorerState.zoom = Math.max(0.75, +(room / width).toFixed(2));
  }
  svg.innerHTML = "";
  const viewport = svgEl("g", { id: "diagram-viewport" });
  svg.append(viewport);

  const byName = new Map(visNodes.map((n) => [n.name, n]));
  const role = new Map(visNodes.map((n) => [n.name, n.role]));
  const tracks = svgEl("g"), stations = svgEl("g");
  viewport.append(tracks, stations);

  // the line an edge belongs to: its source's platform, unless the source is a plain dataset
  const lineOf = (e) => {
    const a = nodePlatform(byName.get(e.source) || {}), b = nodePlatform(byName.get(e.target) || {});
    return a === "external" ? b : a;
  };
  const linesAt = new Map();
  visEdges.forEach((e) => {
    const l = lineOf(e);
    [e.source, e.target].forEach((n) => { if (!linesAt.has(n)) linesAt.set(n, new Set()); linesAt.get(n).add(l); });
  });

  visEdges.forEach((e) => {
    const a = coords.get(e.source), b = coords.get(e.target);
    if (!a || !b) return;
    const d = route(a.x, a.y, b.x, b.y);
    const rs = role.get(e.source), rt = role.get(e.target);
    let cls = "track";
    if (rt === "impacted" && (rs === "impacted" || rs === "focus")) cls += " impacted";
    else if (rs === "upstream" && (rt === "upstream" || rt === "focus")) cls += " upstream";
    const g = svgEl("g", { class: "station-g" });
    g.append(svgEl("path", { class: "casing", d }));
    const t = svgEl("path", { class: cls, d, style: `stroke:var(${LINE[lineOf(e)] || "--dataset"})` });
    if (e.relationship && e.relationship !== "FEEDS") t.append(svgEl("title", {}, e.relationship));
    g.append(t);
    tracks.append(g);
  });

  visNodes.forEach((n) => {
    const pos = coords.get(n.name);
    if (!pos) return;
    const k = nodeKind(n);
    const failed = String(n.status || "").toLowerCase() === "failed";
    const interchange = (linesAt.get(n.name)?.size ?? 0) > 1;
    const g = svgEl("g", { class: `node ${n.role ?? ""}${failed ? " failed" : ""}`, transform: `translate(${pos.x} ${pos.y})`, tabindex: 0, role: "button" });
    g.dataset.node = n.name;
    const title = n.type === "metric" || n.type === "dashboard" ? (n.label || n.name) : n.name;
    g.append(svgEl("title", {}, `${T().types[k] || k} · ${n.description || title}`));
    g.append(svgEl("rect", { class: "hit", x: -CX / 2 + 8, y: -34, width: CX - 16, height: 68, rx: 3 }));
    if (n.role === "focus") {
      g.append(svgEl("circle", { class: "stop", r: 12 }));
      g.append(svgEl("circle", { class: "focus-core", r: 4.5 }));
    } else if (interchange) {
      g.append(svgEl("rect", { class: "stop interchange", x: -11, y: -8, width: 22, height: 16, rx: 8 }));
    } else if (k === "dashboard" || k === "metric") {
      g.append(svgEl("rect", { class: "stop terminus", x: -7, y: -7, width: 14, height: 14 }));
    } else {
      g.append(svgEl("circle", { class: "stop", r: 7 }));
    }
    g.append(svgEl("text", { class: "name", y: -17, "text-anchor": "middle" }, clip(title, 22)));
    const sub = svgEl("text", { class: "sub", y: 27, "text-anchor": "middle" });
    let subText = T().types[k] || k;
    if (n.columns) subText += ` · ${n.columns} col`;
    sub.append(document.createTextNode(clip(subText, 26)));
    if (failed) sub.append(svgEl("tspan", { class: "bad" }, " · failed"));
    else if (n.pii) sub.append(svgEl("tspan", { class: "bad" }, ` · PII ${n.pii}`));
    g.append(sub);
    stations.append(g);
  });
  applyTransform();
}

// Explorer controls: platform pills, search, zoom, drag pan
$("#platform-filters").addEventListener("click", (e) => {
  const btn = e.target.closest("[data-plat]");
  if (!btn) return;
  explorerState.platform = btn.dataset.plat;
  $("#platform-filters").querySelectorAll(".pill").forEach((b) => b.classList.toggle("active", b === btn));
  if (current) drawDiagram(current);
});
$("#graph-search").addEventListener("input", (e) => {
  explorerState.query = e.target.value;
  if (current) drawDiagram(current);
});
$("#zoom-in").addEventListener("click", () => { explorerState.zoom = Math.min(2.4, +(explorerState.zoom + 0.15).toFixed(2)); applyTransform(); });
$("#zoom-out").addEventListener("click", () => { explorerState.zoom = Math.max(0.4, +(explorerState.zoom - 0.15).toFixed(2)); applyTransform(); });
$("#zoom-reset").addEventListener("click", () => { explorerState.zoom = 1; explorerState.panX = 0; explorerState.panY = 0; applyTransform(); });

const canvasEl = $("#canvas");
let dragging = false, dragStart = { x: 0, y: 0 };
canvasEl.addEventListener("mousedown", (e) => {
  if (e.target.closest("g.node")) return;
  dragging = true;
  canvasEl.classList.add("dragging");
  dragStart = { x: e.clientX - explorerState.panX, y: e.clientY - explorerState.panY };
});
window.addEventListener("mousemove", (e) => {
  if (!dragging) return;
  explorerState.panX = e.clientX - dragStart.x;
  explorerState.panY = e.clientY - dragStart.y;
  applyTransform();
});
window.addEventListener("mouseup", () => {
  dragging = false;
  canvasEl.classList.remove("dragging");
});
canvasEl.addEventListener("wheel", (e) => {
  if (!current) return;
  e.preventDefault();
  const delta = e.deltaY < 0 ? 0.1 : -0.1;
  explorerState.zoom = Math.max(0.4, Math.min(2.4, +(explorerState.zoom + delta).toFixed(2)));
  applyTransform();
}, { passive: false });

function legendFor(art) {
  const roles = [...new Set(art.nodes.map((n) => n.role).filter(Boolean))];
  const order = ["focus", "upstream", "impacted", "pii", "found", "downstream"];
  return order.filter((r) => roles.includes(r)).map((r) => `<span><i class="${r}"></i>${esc(T().legend[r])}</span>`).join("");
}

const chip = (name, cls = "") => `<span class="chip ${cls}" data-node="${esc(name)}">${esc(name)}</span>`;
const chips = (xs, cls) => (xs?.length ? `<div class="chips">${xs.map((x) => chip(x, cls)).join("")}</div>` : `<span class="small">${esc(T().f.none)}</span>`);

function flow(path) {
  return `<div class="flow">${path
    .map((s, i) => {
      const arrow = i
        ? `<span class="arrow"><span class="t">${esc(s.transformation ?? "")}</span>${s.expression ? `<code>${esc(clip(s.expression, 40))}</code>` : ""}→</span>`
        : "";
      return `${arrow}<span class="col" data-node="${esc(s.column)}"><code>${esc(s.column)}</code></span>`;
    })
    .join("")}</div>`;
}

function extraFor(art) {
  const t = T();
  if (art.intent === "origin" && art.column_paths?.length) return `<h4>${esc(t.colPath)}</h4>` + art.column_paths.map(flow).join("");
  if (art.intent === "impact" && art.impact) {
    const i = art.impact;
    let h = "";
    if (i.used_in_joins_or_filters?.length)
      h += `<h4>${esc(t.joins)}</h4><ul class="list">${i.used_in_joins_or_filters
        .map((u) => `<li><code>${esc(u.model)}</code> : ${esc(u.usage === "joins_on" ? t.joinOn : t.filter)} ${esc(t.via)} <code>${esc(u.via)}</code></li>`)
        .join("")}</ul>`;
    if (i.downstream_columns?.length) h += `<h4>${esc(t.downstreamCols)}</h4>${chips(i.downstream_columns.map((c) => c.column), "red")}`;
    if (i.failing_tests?.length) h += `<h4>${esc(t.tests)}</h4><ul class="list">${i.failing_tests.map((x) => `<li><code>${esc(x)}</code></li>`).join("")}</ul>`;
    return h;
  }
  if (art.intent === "pii" && art.pii) {
    return `<h4>${esc(t.piiCols)}</h4><table><thead><tr><th></th><th>${esc(t.category)}</th><th>${esc(t.documented)}</th><th>${esc(t.flows)}</th></tr></thead><tbody>${art.pii.pii_columns
      .map((c) => `<tr><td>${chip(c.table + "." + c.column)}</td><td><span class="tag pii">${esc(c.category ?? "")}</span></td><td>${c.documented_as_pii ? esc(t.yes) : `<span class="tag warn">${esc(t.notDocumented)}</span>`}</td><td>${c.flows_to.map((x) => chip(x)).join(" ")}</td></tr>`)
      .join("")}</tbody></table>`;
  }
  return "";
}

function openArtifact(art, card) {
  current = art;
  explorerState.zoom = 1;
  explorerState.panX = 0;
  explorerState.panY = 0;
  explorerState.fit = true;
  if (card) { currentCard?.classList.remove("open"); currentCard = card; card.classList.add("open"); }
  document.querySelectorAll(".art-card").forEach((c) => c._repaint?.());
  const t = T();
  $("#artifact").hidden = false;
  $(".copilot").classList.add("with-artifact");
  $("#art-kind").textContent = t.kinds[art.intent] || art.intent;
  $("#art-kind").className = "kind " + art.intent;
  $("#art-title").textContent = t.titles[art.intent](art.focus ?? "");
  let explain;
  if (art.intent === "impact") explain = t.explain.impact(esc(art.focus), art.nodes.filter((n) => n.role === "impacted").length);
  else if (art.intent === "pii") explain = t.explain.pii(art.pii?.pii_columns.length ?? 0, art.nodes.filter((n) => n.role === "pii").length);
  else explain = t.explain[art.intent](esc(art.focus ?? ""));
  $("#art-explain").innerHTML = explain + " " + esc(t.clickNode);
  $("#art-legend").innerHTML = legendFor(art);
  drawDiagram(art);
  $("#art-extra").innerHTML = extraFor(art);
  $("#art-node").hidden = true;
}

$("#art-close").addEventListener("click", () => {
  $("#artifact").hidden = true;
  $(".copilot").classList.remove("with-artifact");
  currentCard?.classList.remove("open");
  current = null;
});
$("#btn-map").addEventListener("click", async () => {
  switchView("copilot");
  const g = await api("/graph");
  openArtifact({ intent: "map", focus: null, nodes: g.nodes, edges: g.edges });
});

// ---------------------------------------------------------------------------
// Node inspection card (dbt + Airflow + Spark + Datasets)
// ---------------------------------------------------------------------------
document.addEventListener("click", (e) => {
  const target = e.target.closest("[data-node]");
  if (target) showNode(target.dataset.node);
});
document.addEventListener("keydown", (e) => {
  if (e.key === "Enter" && e.target.closest?.("g[data-node]")) showNode(e.target.closest("g[data-node]").dataset.node);
});

async function showNode(name) {
  if (!current) {
    const g = await api("/graph");
    openArtifact({ intent: "map", focus: null, nodes: g.nodes, edges: g.edges });
  }
  document.querySelectorAll("#diagram .node").forEach((g) => g.classList.toggle("sel", g.dataset.node === name.split(".")[0] || g.dataset.node === name));
  const box = $("#art-node");
  box.hidden = false;
  box.innerHTML = `<span class="loading"></span>`;
  box.scrollIntoView({ behavior: "smooth", block: "nearest" });
  let n;
  try {
    n = await api("/node/" + encodeURIComponent(name));
  } catch (err) {
    box.innerHTML = `<div class="error">${esc(err.message)}</div>`;
    return;
  }
  const f = T().f;
  const tags = (l) => (l ?? []).map((x) => `<span class="tag ${x === "PII" ? "pii" : ""}">${esc(x)}</span>`).join(" ");
  const dl = (rows) => `<dl>${rows.filter(([, v]) => v != null && v !== "" && v !== false).map(([k, v]) => `<dt>${esc(k)}</dt><dd>${v}</dd>`).join("")}</dl>`;
  const descr = () => (n.description ? `<p class="desc">${esc(n.description)}</p>` : "") + (n.ai_description ? `<p class="ai"><b>${esc(f.ai)} :</b> ${esc(n.ai_description)}</p>` : "");
  let h = `<div class="head"><div>${n.type === "column" ? `<span class="back" data-node="${esc(n.table)}">${esc(f.back)} ${esc(n.table)}</span>` : `<span class="tag">${esc(n.platform ? `${n.platform} · ${n.type}` : n.type)}</span>`}<h3>${esc(n.type === "metric" ? n.label ?? n.node : n.node)}</h3></div><button class="icon" onclick="this.closest('.node-card').hidden=true" aria-label="Close"><svg width="18" height="18" aria-hidden="true"><use href="#i-close"/></svg></button></div>`;
  if (n.type === "table") {
    h += descr() + dl([
      [f.materialized, esc(n.materialized ?? n.kind)],
      [f.grain, n.grain?.length ? `${esc(f.onePer)} ${n.grain.map((g) => `<code>${esc(g)}</code>`).join(" + ")}` : null],
      [f.tags, tags(n.tags)],
    ]);
    h += `<h4>${esc(f.columns)} (${n.columns.length})</h4><ul class="cols">${n.columns
      .map((c) => `<li data-node="${esc(n.node + "." + c.name)}"><code>${esc(c.name)}</code><span class="t">${esc(c.data_type ?? "")}</span>${c.primary_key ? `<span class="tag pk">${esc(f.key)}</span>` : ""}${c.pii ? '<span class="tag pii">PII</span>' : ""}${c.description ? `<span class="d">${esc(c.description)}</span>` : ""}</li>`)
      .join("")}</ul>`;
  } else if (n.type === "column") {
    if (n.warning) h += `<p><span class="tag warn">${esc(f.warning)}</span> ${esc(n.warning)}</p>`;
    h += descr() + dl([
      [f.type, esc(n.data_type ?? "")],
      [f.key, n.primary_key ? `<span class="tag pk">${esc(f.primaryKey)}</span>` : null],
      [f.pii, n.pii ? `<span class="tag pii">${esc(n.pii_category ?? "PII")}</span>` : null],
      [f.refTo, n.foreign_key_to?.map((x) => chip(x)).join(" ")],
      [f.refBy, n.referenced_by?.map((x) => chip(x)).join(" ")],
      [f.tags, tags(n.tags)],
      [f.tests, n.tests?.map((x) => `<span class="tag">${esc(x)}</span>`).join(" ")],
    ]);
    h += `<h4>${esc(f.origin)}</h4>` + (Array.isArray(n.origin_paths) ? n.origin_paths.map(flow).join("") : `<p class="small">${esc(T().sourceCol)}</p>`);
  } else if (n.type === "metric") {
    h += descr() + dl([
      [f.formula, `<code>${esc(n.formula)}</code>`],
      [f.builtFrom, n.built_from_metrics?.map((x) => `<code>${esc(x)}</code>`).join("<br>")],
    ]);
    h += `<h4>${esc(f.tablesRead)}</h4>${chips(n.tables)}<h4>${esc(f.columns)}</h4>${chips(n.columns)}<h4>${esc(f.usedBy)}</h4>${chips(n.used_by_metrics)}`;
  } else if (n.type === "dashboard") {
    h += descr() + dl([
      [f.owner, esc(n.owner)],
      [f.link, n.url ? `<a href="${esc(n.url)}" target="_blank" rel="noopener">${esc(n.url)}</a>` : null],
    ]);
    h += `<h4>${esc(f.builtFromDash)}</h4>${chips(n.built_from.map((x) => x.name))}`;
  } else {
    // Pipeline, Task, SparkApplication, SparkJob, Dataset
    const props = Object.entries(n.properties || {}).filter(([, v]) => typeof v !== "object" || Array.isArray(v));
    h += descr() + dl([
      [f.platform, esc(n.platform)],
      ...props.slice(0, 10).map(([k, v]) => [k, `<code>${esc(Array.isArray(v) ? v.join(", ") : v)}</code>`]),
    ]);
    h += `<h4>${esc(f.upstream)}</h4>${chips((n.upstream || []).map((x) => x.name))}`;
    h += `<h4>${esc(f.downstream)}</h4>${chips((n.downstream || []).map((x) => x.name))}`;
  }
  box.innerHTML = h;
}

// ---------------------------------------------------------------------------
// Integrations management panel
// ---------------------------------------------------------------------------
// "14:02|Fri 5 Dec" for a run start, or "Fri 5 Dec, 14:02" for a sync time.
function fmtWhen(v, split = false) {
  if (!v) return "";
  const d = new Date(v);
  if (Number.isNaN(d.getTime())) return String(v);
  const time = d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" });
  const day = d.toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "short" });
  return split ? `${time}|${day}` : `${day}, ${time}`;
}

async function loadIntegrations() {
  const grid = $("#integrations-grid");
  grid.innerHTML = `<span class="loading"></span>`;
  try {
    const data = await api("/integrations");
    const cards = [
      { key: "airflow", title: "Apache Airflow", color: "var(--airflow)", canSync: true },
      { key: "spark", title: "Apache Spark", color: "var(--spark)", canSync: true },
      { key: "dbt", title: "dbt Core", color: "var(--dbt)", canSync: false },
    ];
    grid.innerHTML = cards
      .map(({ key, title, color, canSync }) => {
        const info = data[key] || {};
        const counts = Object.entries(info.counts || {})
          .map(([k, v]) => `<span class="tag">${esc(k)} ${esc(v)}</span>`)
          .join("");
        const err = info.live_error || info.last_error;
        return `
        <article class="line-row">
          <h2><i class="sw ${esc(key)}"></i>${esc(title)}</h2>
          <span class="badge ${info.connected ? "success" : "failed"}">${info.connected ? "in service" : "no service"}</span>
          <dl>
            <dt>Endpoint</dt><dd><code>${esc(info.endpoint || "not configured")}</code></dd>
            <dt>Last sync</dt><dd>${esc(fmtWhen(info.last_success_at || info.last_sync_at) || "never")}</dd>
            <dt>Entities</dt><dd>${counts || '<span class="small">none yet</span>'}</dd>
          </dl>
          <div class="int-card-actions">
            ${canSync
              ? `<button class="btn small primary" data-sync="${esc(key)}">Sync now</button>`
              : `<button class="btn small primary" data-open-projects>Choose project</button><button class="btn small" data-open-import>Import files</button>`}
          </div>
          ${err ? `<div class="int-err">${esc(err)}</div>` : ""}
        </article>`;
      })
      .join("");
  } catch (e) {
    grid.innerHTML = `<div class="error">${esc(e.message)}</div>`;
  }
}

$("#btn-refresh-integrations").addEventListener("click", loadIntegrations);
$("#integrations-grid").addEventListener("click", async (e) => {
  const syncBtn = e.target.closest("[data-sync]");
  if (syncBtn) {
    const kind = syncBtn.dataset.sync;
    syncBtn.disabled = true;
    syncBtn.textContent = "Syncing…";
    try {
      await api(`/integrations/${encodeURIComponent(kind)}/sync`, { method: "POST" });
      await loadIntegrations();
      stats = await api("/overview").catch(() => stats);
      renderStats();
    } catch (err) {
      alert(err.message);
    } finally {
      syncBtn.disabled = false;
    }
  }
  if (e.target.closest("[data-open-projects]")) openProjects();
  if (e.target.closest("[data-open-import]")) openImport();
});

// ---------------------------------------------------------------------------
// Pipeline Executions view
// ---------------------------------------------------------------------------
async function loadExecutions() {
  const wrap = $("#executions-table-wrap");
  wrap.innerHTML = `<span class="loading"></span>`;
  const plat = $("#exec-platform").value;
  const st = $("#exec-status").value;
  const params = new URLSearchParams();
  if (plat) params.set("platform", plat);
  if (st) params.set("status", st);
  try {
    const data = await api("/executions" + (params.toString() ? "?" + params.toString() : ""));
    const runs = data.runs || [];
    if (!runs.length) {
      wrap.innerHTML = `<p class="empty-row">No Airflow DAG runs or Spark job executions recorded yet. Sync a platform from Integrations.</p>`;
      return;
    }
    const fmtDur = (ms) => (ms == null ? "—" : ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(1)} s`);
    const shortId = (id) => (id && id.length > 22 ? id.slice(0, 10) + "…" + id.slice(-8) : id || "—");
    wrap.innerHTML = `<table>
      <thead><tr><th>Start</th><th>Line</th><th>Pipeline / app</th><th>Run</th><th>Status</th><th class="num">Duration</th><th>Datasets</th></tr></thead>
      <tbody>${runs.map((r) => {
        const st = (r.status || "unknown").toLowerCase();
        const when = fmtWhen(r.start_time, true);
        return `<tr class="${esc(st)}">
        <td class="when">${when ? `${esc(when.split("|")[0])}<small>${esc(when.split("|")[1])}</small>` : "—"}</td>
        <td><span class="line-tag"><i class="sw ${esc((r.platform || "").toLowerCase())}"></i>${esc(r.platform)}</span></td>
        <td>${chip(r.pipeline)}</td>
        <td><code title="${esc(r.run_id)}">${esc(shortId(r.run_id))}</code></td>
        <td><span class="badge ${esc(st)}">${esc(st)}</span></td>
        <td class="num">${esc(fmtDur(r.duration_ms))}</td>
        <td>${(r.datasets || []).filter(Boolean).map((d) => chip(d)).join(" ") || "—"}</td>
      </tr>${r.error_message ? `<tr class="err-row ${esc(st)}"><td></td><td colspan="6"><div title="${esc(r.error_message)}">${esc(r.error_message)}</div></td></tr>` : ""}`;
      }).join("")}</tbody></table>`;
  } catch (e) {
    wrap.innerHTML = `<div class="error">${esc(e.message)}</div>`;
  }
}
$("#btn-refresh-executions").addEventListener("click", loadExecutions);
$("#exec-platform").addEventListener("change", loadExecutions);
$("#exec-status").addEventListener("change", loadExecutions);

// ---------------------------------------------------------------------------
// dbt project import & selection (existing workflow preserved)
// ---------------------------------------------------------------------------
const dlg = $("#import");
let files = { manifest: null, catalog: null };
function showFiles() {
  const t = T();
  const item = (f) => (f ? `<span class="ok">${esc(f.name)} ready</span>` : "");
  $("#file-list").innerHTML = item(files.manifest) + item(files.catalog) +
    (files.manifest ? "" : (files.catalog ? `<span class="bad">${esc(t.needManifest)}</span>` : ""));
  $("#import-go").disabled = !files.manifest;
}
function addFiles(list) {
  for (const f of list) {
    const n = f.name.toLowerCase();
    if (n.includes("catalog")) files.catalog = f;
    else if (n.includes("manifest") || n.endsWith(".json")) files.manifest = f;
  }
  showFiles();
}
function openImport() {
  files = { manifest: null, catalog: null };
  showFiles();
  $("#import-progress").hidden = true;
  $("#import-form").querySelectorAll("input, select, #import-go").forEach((e) => (e.disabled = false));
  $("#import-go").disabled = true;
  delete $("#import-go").dataset.done;
  $("#import-go").textContent = T().importGo;
  $("#projects").close();
  dlg.showModal();
}
$("#btn-import-empty").addEventListener("click", openImport);
$("#btn-import-new").addEventListener("click", openImport);

const pdlg = $("#projects");
async function openProjects() {
  const t = T();
  const list = $("#project-list");
  $("#projects-progress").hidden = true;
  list.innerHTML = `<span class="loading"></span>`;
  pdlg.showModal();
  const r = await api("/projects").catch(() => ({ current: null, saved: [] }));
  list.innerHTML = r.saved.length
    ? r.saved.map((p) => {
        const on = p.name === r.current;
        return `<li class="${on ? "on" : ""}"><span><b>${esc(p.name)}</b><small>${esc(p.adapter ?? "")} · ${esc(t.importedOn)} ${esc(p.saved_at)}${p.has_catalog ? "" : " · " + esc(t.noCatalog)}</small></span>
          ${on ? `<span class="tag pk">${esc(t.loaded)}</span><button class="btn small" data-unload>${esc(t.unload)}</button>`
               : `<button class="btn small primary" data-load="${esc(p.name)}">${esc(t.load)}</button>`}</li>`;
      }).join("")
    : `<li class="none">${esc(t.noSaved)}</li>`;
}
$("#btn-projects").addEventListener("click", openProjects);
$("#btn-choose-empty").addEventListener("click", openProjects);
$("#projects-close").addEventListener("click", () => pdlg.close());
$("#project-list").addEventListener("click", async (e) => {
  const load = e.target.closest("[data-load]"), unload = e.target.closest("[data-unload]");
  if (unload) {
    if (!confirm(T().unloadConfirm)) return;
    await api("/projects/unload", { method: "POST" }).catch((err) => alert(err.message));
    location.reload();
  }
  if (load) {
    $("#project-list").querySelectorAll("button").forEach((b) => (b.disabled = true));
    const box = $("#projects-progress");
    box.hidden = false;
    try {
      await api(`/projects/${encodeURIComponent(load.dataset.load)}/load?enrich=${$("#load-enrich").checked}`, { method: "POST" });
    } catch (err) {
      box.innerHTML = `<div class="err">${esc(err.message)}</div>`;
      return;
    }
    track(box, () => location.reload());
  }
});

function track(box, onDone, onError) {
  const tick = async () => {
    const st = await api("/import/status").catch(() => null);
    if (!st) return setTimeout(tick, 1500);
    box.innerHTML = st.log.map((l) => `<div>${esc(l)}</div>`).join("") +
      (st.state === "running" ? `<div class="loading">${esc(st.elapsed)} s</div>` : "");
    box.scrollTop = box.scrollHeight;
    if (st.state === "running") return setTimeout(tick, 1000);
    box.lastElementChild.className = st.state === "error" ? "err" : "done";
    (st.state === "error" ? onError : onDone)?.();
  };
  tick();
}
["#import-close", "#import-cancel"].forEach((sel) => $(sel).addEventListener("click", () => dlg.close()));
$("#import-files").addEventListener("change", (e) => addFiles(e.target.files));
const drop = $("#drop");
drop.addEventListener("dragover", (e) => { e.preventDefault(); drop.classList.add("over"); });
drop.addEventListener("dragleave", () => drop.classList.remove("over"));
drop.addEventListener("drop", (e) => { e.preventDefault(); drop.classList.remove("over"); addFiles(e.dataTransfer.files); });

$("#import-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  if ($("#import-go").dataset.done) { location.reload(); return; }
  const fd = new FormData();
  fd.append("manifest", files.manifest);
  if (files.catalog) fd.append("catalog", files.catalog);
  fd.append("dialect", $("#import-dialect").value);
  fd.append("enrich", $("#import-enrich").checked);
  const box = $("#import-progress");
  box.hidden = false;
  box.innerHTML = `<div class="loading">Upload</div>`;
  $("#import-form").querySelectorAll("input, select, #import-go").forEach((x) => (x.disabled = true));
  const res = await fetchWithKey("/api/import", { method: "POST", body: fd });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    box.innerHTML = `<div class="err">${esc(data.detail ?? res.statusText)}</div>`;
    $("#import-form").querySelectorAll("input, select").forEach((x) => (x.disabled = false));
    $("#import-go").disabled = false;
    return;
  }
  track(box, () => {
    $("#import-go").dataset.done = "1";
    $("#import-go").textContent = T().openProject;
    $("#import-go").disabled = false;
  }, () => {
    $("#import-go").disabled = false;
    $("#import-form").querySelectorAll("input, select").forEach((x) => (x.disabled = false));
  });
});

// ---------------------------------------------------------------------------
applyLang();
api("/health").then(() => (health = true)).catch(() => (health = false)).finally(setStatus);
api("/overview").then((s) => { stats = s; renderStats(); setStatus(); }).catch(() => {});
