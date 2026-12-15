// Causal graph for one stitched workflow: span tree + cross-trace edges, inclusive cost, self
// time, critical path, causal attribution and the agent/tool dependency graph.
import type { SpanCategory } from '../otlp.js';

export interface SpanRecord {
  traceId: string;
  spanId: string;
  parentSpanId: string | null;
  name: string;
  kind: SpanCategory;
  otelKind: number;
  service: string;
  agent: string | null;
  model: string | null;
  tool: string | null;
  mcpServer: string | null;
  startMs: number;
  endMs: number;
  durationMs: number;
  status: number;
  statusMessage: string | null;
  inputTokens: number;
  outputTokens: number;
  costUsd: number;
  promptHash: string | null;
  promptExcerpt: string | null;
  argsHash: string | null;
  sensitivity: string | null;
  egress: boolean;
  destination: string | null;
  attributes?: Record<string, unknown>;
  flags?: string[];
}

export interface Edge { fromSpan: string; toSpan: string; via: string }

export interface GNode extends SpanRecord {
  parent: string | null;
  /** How this span hangs off its parent: the trace tree, or a stitched hop. */
  via: 'child' | 'link' | 'a2a_task' | 'mcp_request' | 'root' | 'orphan';
  children: string[];
  depth: number;
  /** The agent that owns this span: its own agent, else the nearest agent ancestor's. */
  owner: string;
  /** Span id of the nearest agent-kind ancestor (or itself). */
  ownerSpan: string | null;
  incCost: number;
  incTokens: number;
  selfMs: number;
  critical: boolean;
}

export interface Graph {
  nodes: Map<string, GNode>;
  root: string;
  roots: string[];
  startMs: number;
  endMs: number;
  totalCost: number;
}

export function buildGraph(spans: SpanRecord[], edges: Edge[] = []): Graph {
  if (!spans.length) throw new Error('workflow has no spans');
  const nodes = new Map<string, GNode>();
  for (const s of [...spans].sort((a, b) => a.startMs - b.startMs || a.spanId.localeCompare(b.spanId))) {
    nodes.set(s.spanId, { ...s, parent: null, via: 'root', children: [], depth: 0, owner: '', ownerSpan: null, incCost: 0, incTokens: 0, selfMs: 0, critical: false });
  }
  const stitched = new Map<string, Edge>();
  for (const e of edges) if (nodes.has(e.fromSpan) && nodes.has(e.toSpan)) stitched.set(e.toSpan, e);

  for (const n of nodes.values()) {
    if (n.parentSpanId && nodes.has(n.parentSpanId)) {
      n.parent = n.parentSpanId;
      n.via = 'child';
    } else if (stitched.has(n.spanId)) {
      const e = stitched.get(n.spanId)!;
      n.parent = e.fromSpan;
      n.via = (['link', 'a2a_task', 'mcp_request'].includes(e.via) ? e.via : 'link') as GNode['via'];
    } else {
      n.via = n.parentSpanId ? 'orphan' : 'root';
    }
  }
  // Guard against cycles from malformed parent ids: a span may not descend from itself.
  for (const n of nodes.values()) {
    const seen = new Set<string>([n.spanId]);
    let p = n.parent;
    while (p) {
      if (seen.has(p)) { n.parent = null; n.via = 'orphan'; break; }
      seen.add(p);
      p = nodes.get(p)!.parent;
    }
  }
  for (const n of nodes.values()) if (n.parent) nodes.get(n.parent)!.children.push(n.spanId);

  const roots = [...nodes.values()].filter((n) => !n.parent).map((n) => n.spanId);
  // The workflow's root is the earliest true root (no parent id at all), else the earliest orphan.
  const root = roots.find((id) => nodes.get(id)!.via === 'root') ?? roots[0]!;

  const visit = (id: string, depth: number, owner: string, ownerSpan: string | null) => {
    const n = nodes.get(id)!;
    n.depth = depth;
    if (n.kind === 'agent') { owner = n.agent ?? n.service; ownerSpan = n.spanId; }
    n.owner = n.agent && n.kind !== 'handoff' ? n.agent : owner || n.service;
    n.ownerSpan = ownerSpan;
    n.children.sort((a, b) => nodes.get(a)!.startMs - nodes.get(b)!.startMs);
    let cost = n.costUsd;
    let tokens = n.inputTokens + n.outputTokens;
    for (const c of n.children) {
      visit(c, depth + 1, owner, ownerSpan);
      const cn = nodes.get(c)!;
      cost += cn.incCost;
      tokens += cn.incTokens;
    }
    n.incCost = cost;
    n.incTokens = tokens;
    n.selfMs = selfTime(n, nodes);
  };
  for (const r of roots) visit(r, 0, '', null);

  let startMs = Infinity;
  let endMs = -Infinity;
  let totalCost = 0;
  for (const n of nodes.values()) {
    startMs = Math.min(startMs, n.startMs);
    endMs = Math.max(endMs, n.endMs);
    totalCost += n.costUsd;
  }
  const g: Graph = { nodes, root, roots, startMs, endMs, totalCost };
  markCriticalPath(g);
  return g;
}

function selfTime(n: GNode, nodes: Map<string, GNode>): number {
  const iv = n.children
    .map((c) => nodes.get(c)!)
    .map((c) => [Math.max(c.startMs, n.startMs), Math.min(c.endMs, n.endMs)] as const)
    .filter(([a, b]) => b > a)
    .sort((a, b) => a[0] - b[0]);
  let covered = 0;
  let curA = -Infinity;
  let curB = -Infinity;
  for (const [a, b] of iv) {
    if (a > curB) { covered += Math.max(0, curB - curA); curA = a; curB = b; }
    else curB = Math.max(curB, b);
  }
  covered += Math.max(0, curB - curA);
  return Math.max(0, n.durationMs - covered);
}

/** The chain of work that determined the workflow's end time (last-finishing child, walked back). */
export function markCriticalPath(g: Graph): void {
  const walk = (id: string, until: number) => {
    const n = g.nodes.get(id)!;
    n.critical = true;
    let cursor = Math.min(n.endMs, until);
    const kids = n.children.map((c) => g.nodes.get(c)!).sort((a, b) => b.endMs - a.endMs);
    for (const c of kids) {
      if (c.endMs <= cursor + 0.5 && c.endMs > n.startMs) {
        walk(c.spanId, cursor);
        cursor = c.startMs;
      }
    }
  };
  walk(g.root, Infinity);
}

export function ancestors(g: Graph, id: string): GNode[] {
  const out: GNode[] = [];
  let cur: GNode | undefined = g.nodes.get(id);
  while (cur) {
    out.unshift(cur);
    cur = cur.parent ? g.nodes.get(cur.parent) : undefined;
  }
  return out;
}

export function isAncestor(g: Graph, anc: string, of: string): boolean {
  let p = g.nodes.get(of)?.parent ?? null;
  while (p) {
    if (p === anc) return true;
    p = g.nodes.get(p)!.parent;
  }
  return false;
}

export interface AttributionStep {
  spanId: string;
  role: 'origin' | 'decision' | 'handoff' | 'hop' | 'effect';
  agent: string;
  name: string;
  kind: SpanCategory;
  via: GNode['via'];
  promptExcerpt: string | null;
  promptHash: string | null;
  model: string | null;
  incCost: number;
  startMs: number;
}

export interface Attribution {
  target: string;
  steps: AttributionStep[];
  /** The LLM completion that emitted the call leading most directly to the target. */
  triggeredBy: AttributionStep | null;
  /** The first prompt in the workflow's root agent. */
  origin: AttributionStep | null;
  agentPath: string[];
  crossTraceHops: number;
}

/**
 * The LLM call inside `agentSpan` (not inside a nested agent) that finished last before `beforeMs`.
 * In a tool-calling loop that completion is the one whose output asked for the next step.
 */
export function decisionBefore(g: Graph, agentSpan: string, beforeMs: number): GNode | null {
  let best: GNode | null = null;
  const stack = [...g.nodes.get(agentSpan)!.children];
  while (stack.length) {
    const n = g.nodes.get(stack.pop()!)!;
    if (n.kind === 'agent') continue;
    if (n.kind === 'llm' && n.endMs <= beforeMs + 1 && (!best || n.endMs > best.endMs)) best = n;
    stack.push(...n.children);
  }
  return best;
}

const step = (n: GNode, role: AttributionStep['role']): AttributionStep => ({
  spanId: n.spanId, role, agent: n.owner, name: n.name, kind: n.kind, via: n.via, promptExcerpt: n.promptExcerpt,
  promptHash: n.promptHash, model: n.model, incCost: n.incCost, startMs: n.startMs,
});

export function attribute(g: Graph, targetId: string): Attribution {
  const chain = ancestors(g, targetId);
  if (!chain.length) throw new Error(`span ${targetId} is not in this workflow`);
  const steps: AttributionStep[] = [];
  for (let i = 0; i < chain.length; i++) {
    const n = chain[i]!;
    const next = chain[i + 1];
    const role: AttributionStep['role'] = i === chain.length - 1 ? 'effect' : i === 0 ? 'origin' : n.kind === 'handoff' || n.via !== 'child' ? 'handoff' : 'hop';
    steps.push(step(n, role));
    if (n.kind === 'agent' && next && next.kind !== 'llm') {
      const d = decisionBefore(g, n.spanId, next.startMs);
      if (d) steps.push(step(d, 'decision'));
    }
  }
  const target = chain[chain.length - 1]!;
  let triggeredBy: AttributionStep | null = target.kind === 'llm' ? null : [...steps].reverse().find((s) => s.role === 'decision') ?? null;
  // A tool span directly under an LLM span (some SDKs nest them) was triggered by that LLM.
  if (!triggeredBy && target.parent && g.nodes.get(target.parent)!.kind === 'llm') triggeredBy = step(g.nodes.get(target.parent)!, 'decision');
  const rootAgentSpan = chain.find((n) => n.kind === 'agent');
  const firstLlm = rootAgentSpan ? firstLlmIn(g, rootAgentSpan.spanId) : null;
  const origin = firstLlm ? step(firstLlm, 'origin') : steps[0] ?? null;

  const agentPath: string[] = [];
  for (const n of chain) if (n.kind === 'agent' && agentPath[agentPath.length - 1] !== n.owner) agentPath.push(n.owner);
  return {
    target: targetId,
    steps,
    triggeredBy,
    origin,
    agentPath,
    crossTraceHops: chain.filter((n, i) => i > 0 && n.traceId !== chain[i - 1]!.traceId).length,
  };
}

function firstLlmIn(g: Graph, agentSpan: string): GNode | null {
  let best: GNode | null = null;
  const stack = [...g.nodes.get(agentSpan)!.children];
  while (stack.length) {
    const n = g.nodes.get(stack.pop()!)!;
    if (n.kind === 'agent') continue;
    if (n.kind === 'llm' && (!best || n.startMs < best.startMs)) best = n;
    stack.push(...n.children);
  }
  return best;
}

// Dependency graph -----------------------------------------------------------------------------

export interface DepNode { id: string; type: 'agent' | 'tool' | 'model'; label: string; calls: number; cost: number; selfMs: number; errors: number; flagged: number }
export interface DepEdge { from: string; to: string; type: 'handoff' | 'tool' | 'llm'; calls: number; cost: number; errors: number; flagged: number; cycle: boolean; stitched: boolean }

export function dependencyGraph(g: Graph): { nodes: DepNode[]; edges: DepEdge[] } {
  const nodes = new Map<string, DepNode>();
  const edges = new Map<string, DepEdge>();
  const node = (id: string, type: DepNode['type'], label: string) => {
    let n = nodes.get(id);
    if (!n) nodes.set(id, (n = { id, type, label, calls: 0, cost: 0, selfMs: 0, errors: 0, flagged: 0 }));
    return n;
  };
  const edge = (from: string, to: string, type: DepEdge['type']) => {
    const k = `${from}>${to}`;
    let e = edges.get(k);
    if (!e) edges.set(k, (e = { from, to, type, calls: 0, cost: 0, errors: 0, flagged: 0, cycle: false, stitched: false }));
    return e;
  };
  const parentAgentOf = (n: GNode): GNode | null => {
    let p = n.parent ? g.nodes.get(n.parent) : undefined;
    while (p && p.kind !== 'agent') p = p.parent ? g.nodes.get(p.parent) : undefined;
    return p ?? null;
  };
  const flagged = (n: GNode) => (n.flags?.some((f) => f !== 'critical' && f !== 'bottleneck') ? 1 : 0);

  for (const n of g.nodes.values()) {
    if (n.kind === 'agent') {
      const a = node(`agent:${n.owner}`, 'agent', n.owner);
      a.calls++;
      a.errors += n.status === 2 ? 1 : 0;
      a.flagged += flagged(n);
      const pa = parentAgentOf(n);
      if (pa) {
        const e = edge(`agent:${pa.owner}`, a.id, 'handoff');
        e.calls++;
        e.cost += n.incCost;
        e.errors += n.status === 2 ? 1 : 0;
        e.flagged += flagged(n);
        // Stitched when any span between the two agents crossed traces without propagated context.
        let p: GNode | undefined = n;
        while (p && p.spanId !== pa.spanId) { if (p.via !== 'child') e.stitched = true; p = p.parent ? g.nodes.get(p.parent) : undefined; }
      }
    } else if (n.kind === 'tool' || n.kind === 'retrieval' || n.kind === 'llm') {
      const owner = `agent:${n.owner}`;
      node(owner, 'agent', n.owner);
      const id = n.kind === 'llm' ? `model:${n.model ?? 'unknown'}` : `tool:${n.mcpServer ? `${n.mcpServer}/` : ''}${n.tool ?? n.name}`;
      const label = n.kind === 'llm' ? n.model ?? 'unknown model' : `${n.mcpServer ? `${n.mcpServer} · ` : ''}${n.tool ?? n.name}`;
      const t = node(id, n.kind === 'llm' ? 'model' : 'tool', label);
      t.calls++;
      t.cost += n.costUsd;
      t.selfMs += n.selfMs;
      t.errors += n.status === 2 ? 1 : 0;
      t.flagged += flagged(n);
      const e = edge(owner, id, n.kind === 'llm' ? 'llm' : 'tool');
      e.calls++;
      e.cost += n.costUsd;
      e.errors += n.status === 2 ? 1 : 0;
      e.flagged += flagged(n);
    }
  }
  for (const n of nodes.values()) if (n.type === 'agent') n.cost = [...g.nodes.values()].filter((s) => s.owner === n.label).reduce((a, s) => a + s.costUsd, 0);

  // Back edges in the agent hand-off graph (DFS from the root agent) are cycles: A hands to B hands to A.
  const adj = new Map<string, string[]>();
  for (const e of edges.values()) if (e.type === 'handoff') adj.set(e.from, [...(adj.get(e.from) ?? []), e.to]);
  const rootNode = g.nodes.get(g.root)!;
  const start = `agent:${rootNode.owner}`;
  const state = new Map<string, 1 | 2>();
  const dfs = (u: string) => {
    state.set(u, 1);
    for (const v of adj.get(u) ?? []) {
      if (state.get(v) === 1) edges.get(`${u}>${v}`)!.cycle = true;
      else if (!state.has(v)) dfs(v);
    }
    state.set(u, 2);
  };
  dfs(start);
  for (const k of adj.keys()) if (!state.has(k)) dfs(k);
  for (const e of edges.values()) if (e.from === e.to) e.cycle = true;
  return { nodes: [...nodes.values()], edges: [...edges.values()] };
}
