// Causeway console UI: workflow list, flamegraph (plain divs), dependencies (SVG force graph), inspector.
const $ = (sel, ctx = document) => ctx.querySelector(sel);
const $$ = (sel, ctx = document) => [...ctx.querySelectorAll(sel)];
const fmt = { ms: (n) => (n < 1000 ? `${n.toFixed(0)} ms` : `${(n / 1000).toFixed(1)} s`), usd: (n) => `$${n.toFixed(4)}`, num: (n) => n.toLocaleString() };

const API = '/api';
let currentWorkflow = null;
let currentTab = 'flamegraph';

// Overview & workflows ------------------------------------------------------------------------
async function loadOverview() {
  const window = $('#window').value;
  const r = await fetch(`${API}/overview?window=${window}`);
  if (!r.ok) return toast(`Failed to load overview: ${r.statusText}`, 'error');
  const data = await r.json();
  $('#m-workflows').textContent = data.workflows.n;
  $('#m-anomalous').textContent = data.workflows.anomalous;
  $('#m-tokens').textContent = fmt.num(data.totals.input_tokens + data.totals.output_tokens);
  $('#m-cost').textContent = fmt.usd(data.totals.cost_usd);
  $('#m-errors').textContent = fmt.num(data.totals.errors);
}

async function loadWorkflows() {
  const window = $('#window').value;
  const q = $('#search').value.trim();
  const anomalous = $('#f-anomalous').checked ? '1' : '';
  const sort = $('#sort').value;
  const r = await fetch(`${API}/workflows?window=${window}&q=${encodeURIComponent(q)}&anomalous=${anomalous}&sort=${sort}&limit=100`);
  if (!r.ok) return toast(`Failed to load workflows: ${r.statusText}`, 'error');
  const list = await r.json();
  const container = $('#workflows');
  container.innerHTML = '';
  if (!list.length) {
    container.innerHTML = '<p style="padding: 24px; color: var(--muted); text-align: center;">No workflows found.</p>';
    return;
  }
  for (const w of list) {
    const card = document.createElement('div');
    card.className = 'workflow-card';
    card.setAttribute('role', 'listitem');
    card.dataset.id = w.workflow_id;
    if (currentWorkflow?.workflow_id === w.workflow_id) card.classList.add('workflow-card--active');
    const severity = w.max_severity;
    const sevBadge = severity > 0 ? `<span class="badge badge--sev${severity}">${['', 'Low', 'Med', 'High'][severity]}</span>` : '';
    const kinds = (w.anomaly_kinds ?? []).map((k) => `<span class="badge badge--kind">${k.replace(/_/g, ' ')}</span>`).join('');
    card.innerHTML = `
      <div class="workflow-card-title">${w.name}${sevBadge}</div>
      <div class="workflow-card-meta">
        <span>${fmt.ms(w.duration_ms)}</span>
        <span>${w.span_count} spans</span>
        <span>${fmt.usd(w.cost_usd)}</span>
        ${w.error_count ? `<span style="color: var(--danger)">${w.error_count} errors</span>` : ''}
      </div>
      ${kinds ? `<div class="workflow-card-badges">${kinds}</div>` : ''}
    `;
    card.onclick = () => loadWorkflowDetail(w.workflow_id);
    container.appendChild(card);
  }
}

$('#window').onchange = () => { loadOverview(); loadWorkflows(); };
$('#search').oninput = debounce(loadWorkflows, 300);
$('#f-anomalous').onchange = loadWorkflows;
$('#sort').onchange = loadWorkflows;

function debounce(fn, ms) {
  let t;
  return (...args) => { clearTimeout(t); t = setTimeout(() => fn(...args), ms); };
}

// Workflow detail -----------------------------------------------------------------------------
async function loadWorkflowDetail(id) {
  const r = await fetch(`${API}/workflows/${id}`);
  if (!r.ok) return toast(`Failed to load workflow: ${r.statusText}`, 'error');
  const data = await r.json();
  currentWorkflow = data;
  $('#empty').hidden = true;
  $('#detail').hidden = false;
  $$('.workflow-card').forEach((c) => c.classList.toggle('workflow-card--active', c.dataset.id === id));
  $('#stage-title').textContent = data.workflow.name;
  $('#d-duration').textContent = fmt.ms(data.workflow.duration_ms);
  $('#d-spans').textContent = data.workflow.span_count;
  $('#d-cost').textContent = fmt.usd(data.totalCost);
  $('#d-tokens').textContent = fmt.num(data.workflow.input_tokens + data.workflow.output_tokens);
  $('#d-agents').textContent = (data.workflow.agents ?? []).join(', ');
  const anomalyCount = data.anomalies.length;
  const badge = $('#anomaly-badge');
  if (anomalyCount) { badge.textContent = anomalyCount; badge.hidden = false; } else badge.hidden = true;
  renderActiveTab();
}

$$('.tab').forEach((btn) => {
  btn.onclick = () => {
    currentTab = btn.dataset.tab;
    $$('.tab').forEach((t) => t.classList.toggle('tab--active', t.dataset.tab === currentTab));
    $$('.tab-panel').forEach((p) => { p.hidden = p.id !== `panel-${currentTab}`; });
    renderActiveTab();
  };
});

function renderActiveTab() {
  if (!currentWorkflow) return;
  if (currentTab === 'flamegraph') renderFlamegraph();
  else if (currentTab === 'dependencies') renderDependencies();
  else if (currentTab === 'anomalies') renderAnomalies();
}

// Flamegraph ----------------------------------------------------------------------------------
function renderFlamegraph() {
  const { spans, startMs, endMs } = currentWorkflow;
  const duration = endMs - startMs;
  const container = $('#flamegraph');
  container.innerHTML = '';
  if (!spans.length) {
    container.innerHTML = '<p style="color: var(--muted); padding: 24px;">No spans to display.</p>';
    return;
  }
  const byDepth = new Map();
  for (const s of spans) {
    const d = s.depth;
    if (!byDepth.has(d)) byDepth.set(d, []);
    byDepth.get(d).push(s);
  }
  const depths = [...byDepth.keys()].sort((a, b) => a - b);
  for (const d of depths) {
    const row = document.createElement('div');
    row.className = 'flame-row';
    row.style.paddingLeft = `${d * 12}px`;
    for (const s of byDepth.get(d).sort((a, b) => a.startMs - b.startMs)) {
      const start = ((s.startMs - startMs) / duration) * 100;
      const width = (s.durationMs / duration) * 100;
      const sp = document.createElement('div');
      sp.className = `flame-span flame-span--${s.kind}`;
      if (s.flags?.includes('critical')) sp.classList.add('flame-span--critical');
      if (s.flags?.some((f) => f !== 'critical' && f !== 'bottleneck')) sp.classList.add('flame-span--flagged');
      sp.style.marginLeft = `${start}%`;
      sp.style.width = `${Math.max(width, 0.2)}%`;
      sp.textContent = `${s.name} (${fmt.ms(s.durationMs)})`;
      sp.title = s.name;
      sp.onclick = () => showInspector(s);
      row.appendChild(sp);
    }
    container.appendChild(row);
  }
}

// Dependencies --------------------------------------------------------------------------------
function renderDependencies() {
  const { dependencies } = currentWorkflow;
  const svg = $('#dep-graph');
  svg.innerHTML = '';
  if (!dependencies || !dependencies.nodes.length) {
    svg.innerHTML = '<text x="50%" y="50%" text-anchor="middle" fill="var(--muted)" font-size="15">No dependency graph available.</text>';
    return;
  }
  const { nodes, edges } = dependencies;
  const width = svg.clientWidth || 800;
  const height = Math.max(600, nodes.length * 50);
  svg.setAttribute('viewBox', `0 0 ${width} ${height}`);
  // Simple layered layout: agents top, models/tools below.
  const agents = nodes.filter((n) => n.type === 'agent');
  const tools = nodes.filter((n) => n.type !== 'agent');
  const layout = new Map();
  agents.forEach((n, i) => layout.set(n.id, { x: (width / (agents.length + 1)) * (i + 1), y: 100 }));
  tools.forEach((n, i) => layout.set(n.id, { x: (width / (tools.length + 1)) * (i + 1), y: 300 }));
  for (const e of edges) {
    const from = layout.get(e.from);
    const to = layout.get(e.to);
    if (!from || !to) continue;
    const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
    line.setAttribute('x1', from.x);
    line.setAttribute('y1', from.y + 20);
    line.setAttribute('x2', to.x);
    line.setAttribute('y2', to.y - 10);
    line.setAttribute('stroke', e.cycle ? 'var(--danger)' : e.stitched ? 'var(--warn)' : 'var(--border)');
    line.setAttribute('stroke-width', Math.max(1, Math.min(e.calls / 5, 4)));
    line.setAttribute('opacity', '0.6');
    svg.appendChild(line);
  }
  for (const n of nodes) {
    const pos = layout.get(n.id);
    if (!pos) continue;
    const g = document.createElementNS('http://www.w3.org/2000/svg', 'g');
    g.setAttribute('transform', `translate(${pos.x}, ${pos.y})`);
    const rect = document.createElementNS('http://www.w3.org/2000/svg', 'rect');
    rect.setAttribute('x', -60);
    rect.setAttribute('y', -16);
    rect.setAttribute('width', 120);
    rect.setAttribute('height', 32);
    rect.setAttribute('rx', 6);
    rect.setAttribute('fill', n.type === 'agent' ? 'var(--chart-agent)' : n.type === 'model' ? 'var(--chart-llm)' : 'var(--chart-tool)');
    rect.setAttribute('stroke', 'var(--border)');
    rect.setAttribute('stroke-width', '1');
    g.appendChild(rect);
    const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
    text.setAttribute('text-anchor', 'middle');
    text.setAttribute('dominant-baseline', 'middle');
    text.setAttribute('fill', '#fff');
    text.setAttribute('font-size', '12');
    text.setAttribute('font-weight', '600');
    text.textContent = n.label.length > 15 ? n.label.slice(0, 14) + '…' : n.label;
    g.appendChild(text);
    svg.appendChild(g);
  }
}

// Anomalies -----------------------------------------------------------------------------------
function renderAnomalies() {
  const { anomalies } = currentWorkflow;
  const container = $('#anomaly-list');
  container.innerHTML = '';
  if (!anomalies.length) {
    container.innerHTML = '<p style="color: var(--muted);">No anomalies detected.</p>';
    return;
  }
  for (const a of anomalies) {
    const card = document.createElement('div');
    card.className = `anomaly-card anomaly-card--sev${a.severity}`;
    const badge = `<span class="badge badge--sev${a.severity}">${['', 'Low', 'Medium', 'High'][a.severity]}</span>`;
    card.innerHTML = `
      <div class="anomaly-card-title">${badge}${a.kind.replace(/_/g, ' ')}</div>
      <div class="anomaly-card-meta">${a.title}</div>
      ${a.detail && Object.keys(a.detail).length ? `<div class="anomaly-card-detail">${JSON.stringify(a.detail, null, 2)}</div>` : ''}
    `;
    if (a.cause_span_id) {
      const btn = document.createElement('button');
      btn.textContent = 'Show cause';
      btn.className = 'badge badge--kind';
      btn.style.cursor = 'pointer';
      btn.style.marginTop = '8px';
      btn.onclick = () => {
        const span = currentWorkflow.spans.find((s) => s.spanId === a.cause_span_id);
        if (span) showInspector(span);
      };
      card.appendChild(btn);
    }
    container.appendChild(card);
  }
}

// Inspector -----------------------------------------------------------------------------------
function showInspector(span) {
  const inspector = $('.inspector');
  inspector.hidden = false;
  $('#inspector-title').textContent = span.name;
  const meta = $('#inspector-meta');
  meta.innerHTML = `
    <div><dt>Kind</dt><dd>${span.kind}</dd></div>
    <div><dt>Owner</dt><dd>${span.owner}</dd></div>
    <div><dt>Duration</dt><dd>${fmt.ms(span.durationMs)}</dd></div>
    <div><dt>Self time</dt><dd>${fmt.ms(span.selfMs)}</dd></div>
    ${span.costUsd ? `<div><dt>Cost</dt><dd>${fmt.usd(span.costUsd)}</dd></div>` : ''}
    ${span.inputTokens + span.outputTokens ? `<div><dt>Tokens</dt><dd>${fmt.num(span.inputTokens)} in, ${fmt.num(span.outputTokens)} out</dd></div>` : ''}
    ${span.model ? `<div><dt>Model</dt><dd>${span.model}</dd></div>` : ''}
    ${span.tool ? `<div><dt>Tool</dt><dd>${span.tool}</dd></div>` : ''}
    ${span.mcpServer ? `<div><dt>MCP server</dt><dd>${span.mcpServer}</dd></div>` : ''}
  `;
  const body = $('#inspector-body');
  body.innerHTML = '';
  if (span.flags?.length) {
    const h = document.createElement('h4');
    h.textContent = 'Flags';
    body.appendChild(h);
    const p = document.createElement('p');
    p.textContent = span.flags.join(', ');
    body.appendChild(p);
  }
  if (span.promptExcerpt) {
    const h = document.createElement('h4');
    h.textContent = 'Prompt excerpt';
    body.appendChild(h);
    const pre = document.createElement('pre');
    pre.textContent = span.promptExcerpt;
    body.appendChild(pre);
  }
  if (span.attributes && Object.keys(span.attributes).length) {
    const h = document.createElement('h4');
    h.textContent = 'Attributes';
    body.appendChild(h);
    const ul = document.createElement('ul');
    ul.className = 'attr-list';
    for (const [k, v] of Object.entries(span.attributes)) {
      const li = document.createElement('li');
      li.textContent = `${k}: ${JSON.stringify(v)}`;
      ul.appendChild(li);
    }
    body.appendChild(ul);
  }
  const attrBtn = document.createElement('button');
  attrBtn.textContent = 'Show attribution';
  attrBtn.className = 'badge badge--kind';
  attrBtn.style.cursor = 'pointer';
  attrBtn.style.marginTop = '16px';
  attrBtn.onclick = () => loadAttribution(span.spanId);
  body.appendChild(attrBtn);
}

$('#inspector-close').onclick = () => { $('.inspector').hidden = true; };

async function loadAttribution(spanId) {
  const r = await fetch(`${API}/workflows/${currentWorkflow.workflow.workflow_id}/attribution/${spanId}`);
  if (!r.ok) return toast(`Failed to load attribution: ${r.statusText}`, 'error');
  const data = await r.json();
  const body = $('#inspector-body');
  body.innerHTML = '<h4>Causal attribution</h4>';
  const p = document.createElement('p');
  p.textContent = `${data.agentPath.join(' → ')} (${data.crossTraceHops} cross-trace hops)`;
  p.style.marginBottom = '12px';
  body.appendChild(p);
  if (data.triggeredBy) {
    const h = document.createElement('h4');
    h.textContent = 'Triggered by';
    body.appendChild(h);
    const pre = document.createElement('pre');
    pre.textContent = `${data.triggeredBy.name} (${data.triggeredBy.model ?? data.triggeredBy.agent})\n${data.triggeredBy.promptExcerpt ?? ''}`;
    body.appendChild(pre);
  }
  const h = document.createElement('h4');
  h.textContent = 'Full chain';
  body.appendChild(h);
  const ul = document.createElement('ul');
  ul.className = 'attr-list';
  for (const s of data.steps) {
    const li = document.createElement('li');
    li.textContent = `[${s.role}] ${s.name} (${s.agent})`;
    ul.appendChild(li);
  }
  body.appendChild(ul);
}

// Toast ---------------------------------------------------------------------------------------
function toast(msg, type = 'info') {
  const el = $('#toast');
  el.textContent = msg;
  el.classList.add('toast--visible');
  setTimeout(() => el.classList.remove('toast--visible'), 4000);
}

// SSE -----------------------------------------------------------------------------------------
let sse;
function startSSE() {
  sse = new EventSource(`${API}/stream`);
  sse.addEventListener('ingest', (e) => {
    const data = JSON.parse(e.data);
    if (data.spans > 0) loadOverview();
  });
  sse.addEventListener('settled', (e) => {
    const data = JSON.parse(e.data);
    toast(`Workflow settled: ${data.findings} anomalies, severity ${data.severity}`);
    loadWorkflows();
  });
  sse.onerror = () => {
    console.error('[sse] connection lost, reconnecting in 3s...');
    sse.close();
    setTimeout(startSSE, 3000);
  };
}

// Init ----------------------------------------------------------------------------------------
loadOverview();
loadWorkflows();
startSSE();
