// Anomaly detectors over one workflow's causal graph. Every finding names the spans involved and,
// where one exists, the cause span: the LLM decision (or upstream error) that set it off.
import { attribute, isAncestor, type GNode, type Graph } from './graph.js';

export type AnomalyKind = 'rogue_loop' | 'handoff_cycle' | 'data_egress' | 'novel_chain' | 'cost_spike' | 'latency_spike' | 'error_cascade';

export interface Finding {
  kind: AnomalyKind;
  severity: 1 | 2 | 3;
  title: string;
  spanIds: string[];
  causeSpanId: string | null;
  occurredAtMs: number;
  detail: Record<string, unknown>;
}

export interface Baselines {
  /** Workflows analysed before this one with the same root name. */
  workflowsSeen: number;
  /** `agent|toolA>toolB` -> number of earlier workflows containing it. */
  bigrams: Map<string, number>;
  cost?: { n: number; mean: number; std: number };
  /** `kind|key` -> p95 ms and sample count over the last day. */
  latency: Map<string, { p95: number; n: number }>;
  egressAllowlist: string[];
}

export const emptyBaselines = (egressAllowlist: string[] = []): Baselines => ({ workflowsSeen: 0, bigrams: new Map(), latency: new Map(), egressAllowlist });

const SENSITIVE = new Set(['pii', 'phi', 'secret', 'confidential', 'restricted', 'credential', 'credentials']);

const decisionOf = (g: Graph, id: string): string | null => {
  try { return attribute(g, id).triggeredBy?.spanId ?? null; } catch { return null; }
};

export function toolSequenceBigrams(g: Graph): Set<string> {
  const byOwner = new Map<string, GNode[]>();
  for (const n of g.nodes.values()) {
    if (n.kind !== 'tool' && n.kind !== 'retrieval') continue;
    const k = n.ownerSpan ?? n.owner;
    byOwner.set(k, [...(byOwner.get(k) ?? []), n]);
  }
  const out = new Set<string>();
  for (const list of byOwner.values()) {
    list.sort((a, b) => a.startMs - b.startMs);
    for (let i = 1; i < list.length; i++) {
      const a = list[i - 1]!;
      const b = list[i]!;
      const ta = a.tool ?? a.name;
      const tb = b.tool ?? b.name;
      if (ta !== tb) out.add(`${b.owner}|${ta}>${tb}`);
    }
  }
  return out;
}

export function detect(g: Graph, base: Baselines): Finding[] {
  const findings: Finding[] = [];
  const all = [...g.nodes.values()];

  // 1. Rogue loops: the same call repeated under one agent invocation.
  const groups = new Map<string, GNode[]>();
  for (const n of all) {
    if (n.kind === 'tool' || n.kind === 'retrieval') {
      if (n.argsHash) groups.set(`same|${n.ownerSpan}|${n.tool ?? n.name}|${n.argsHash}`, [...(groups.get(`same|${n.ownerSpan}|${n.tool ?? n.name}|${n.argsHash}`) ?? []), n]);
      groups.set(`any|${n.ownerSpan}|${n.tool ?? n.name}`, [...(groups.get(`any|${n.ownerSpan}|${n.tool ?? n.name}`) ?? []), n]);
    } else if (n.kind === 'llm' && n.promptHash) {
      groups.set(`prompt|${n.ownerSpan}|${n.promptHash}`, [...(groups.get(`prompt|${n.ownerSpan}|${n.promptHash}`) ?? []), n]);
    }
  }
  const looped = new Set<string>();
  for (const [key, list] of [...groups].sort((a, b) => (a[0].startsWith('same') ? -1 : 1) - (b[0].startsWith('same') ? -1 : 1))) {
    const mode = key.split('|')[0];
    const threshold = mode === 'any' ? 8 : 3;
    if (list.length < threshold) continue;
    if (mode === 'any' && list.every((n) => looped.has(n.spanId))) continue;
    list.sort((a, b) => a.startMs - b.startMs);
    const first = list[0]!;
    const cost = list.reduce((s, n) => s + n.incCost, 0);
    const what = first.kind === 'llm' ? `the same prompt to ${first.model ?? 'the model'}` : `${first.tool ?? first.name}${mode === 'same' ? ' with identical arguments' : ''}`;
    findings.push({
      kind: 'rogue_loop',
      severity: list.length >= 2 * threshold ? 3 : 2,
      title: `${first.owner} called ${what} ${list.length} times`,
      spanIds: list.map((n) => n.spanId),
      causeSpanId: first.kind === 'llm' ? first.spanId : decisionOf(g, first.spanId),
      occurredAtMs: first.startMs,
      detail: { repeats: list.length, mode, agent: first.owner, tool: first.tool, costUsd: cost, wallMs: list[list.length - 1]!.endMs - first.startMs },
    });
    for (const n of list) looped.add(n.spanId);
  }

  // 2. Hand-off cycles: an agent re-entered through its own delegation chain (A -> B -> A).
  const cycleSpans: GNode[] = [];
  for (const n of all) {
    if (n.kind !== 'agent') continue;
    let p = n.parent ? g.nodes.get(n.parent) : undefined;
    while (p) {
      if (p.kind === 'agent' && p.owner === n.owner) { cycleSpans.push(n); break; }
      p = p.parent ? g.nodes.get(p.parent) : undefined;
    }
  }
  const leafCycles = cycleSpans.filter((c) => !cycleSpans.some((o) => o !== c && isAncestor(g, c.spanId, o.spanId)));
  for (const c of leafCycles) {
    const path: string[] = [];
    let p: GNode | undefined = c;
    while (p) { if (p.kind === 'agent') path.unshift(p.owner); p = p.parent ? g.nodes.get(p.parent) : undefined; }
    const firstRepeatIdx = path.findIndex((a, i) => path.indexOf(a) !== i);
    const reentries = path.length - new Set(path).size;
    const firstAgentSpan = [...g.nodes.values()].find((n) => n.kind === 'agent' && n.owner === path[firstRepeatIdx] && (isAncestor(g, n.spanId, c.spanId) || n === c));
    findings.push({
      kind: 'handoff_cycle',
      severity: reentries >= 3 ? 3 : 2,
      title: `Delegation loop: ${path.join(' → ')}`,
      spanIds: all.filter((n) => n.kind === 'agent' && (isAncestor(g, n.spanId, c.spanId) || n === c)).map((n) => n.spanId),
      causeSpanId: firstAgentSpan ? decisionOf(g, firstAgentSpan.spanId) : null,
      occurredAtMs: c.startMs,
      detail: { path, depth: path.length, reentries },
    });
  }

  // 3. Data egress: sensitive data read, then sent out to a host that is not allowlisted.
  const sources = all.filter((n) => n.sensitivity && SENSITIVE.has(n.sensitivity.toLowerCase()));
  const allow = new Set(base.egressAllowlist.map((h) => h.toLowerCase()));
  for (const e of all.filter((n) => n.egress)) {
    if (e.destination && allow.has(e.destination.toLowerCase())) continue;
    const before = sources.filter((s) => s.endMs <= e.startMs + 1);
    if (!before.length) continue;
    // Same lineage: the reading agent and the sending agent are the same or one delegated to the other.
    const lineage = (s: GNode) => s.ownerSpan === e.ownerSpan || (!!s.ownerSpan && !!e.ownerSpan && (isAncestor(g, s.ownerSpan, e.ownerSpan) || isAncestor(g, e.ownerSpan, s.ownerSpan)));
    const direct = before.filter(lineage);
    const src = (direct.length ? direct : before).sort((a, b) => b.endMs - a.endMs)[0]!;
    findings.push({
      kind: 'data_egress',
      severity: direct.length ? 3 : 2,
      title: `${e.owner} sent data to ${e.destination ?? 'an external host'} after ${src.owner} read ${src.sensitivity} data`,
      spanIds: [src.spanId, e.spanId],
      causeSpanId: decisionOf(g, e.spanId),
      occurredAtMs: e.startMs,
      detail: { sourceSpan: src.spanId, sourceTool: src.tool ?? src.name, sensitivity: src.sensitivity, sinkTool: e.tool ?? e.name, destination: e.destination, sameLineage: direct.length > 0 },
    });
  }

  // 4. Novel tool chains: a tool-to-tool step never seen in earlier runs of this workflow.
  if (base.workflowsSeen >= 20) {
    const novel = [...toolSequenceBigrams(g)].filter((b) => !base.bigrams.has(b));
    if (novel.length) {
      const spanIds: string[] = [];
      for (const b of novel) {
        const [owner, pair] = b.split('|') as [string, string];
        const tb = pair.split('>')[1];
        const hit = all.find((n) => n.owner === owner && (n.tool ?? n.name) === tb && (n.kind === 'tool' || n.kind === 'retrieval'));
        if (hit) spanIds.push(hit.spanId);
      }
      const egressy = spanIds.some((id) => g.nodes.get(id)!.egress);
      findings.push({
        kind: 'novel_chain',
        severity: egressy ? 2 : 1,
        title: `${novel.length === 1 ? 'Tool chain' : `${novel.length} tool chains`} never seen in ${base.workflowsSeen} earlier runs: ${novel.slice(0, 2).map((b) => b.split('|')[1]!.replace('>', ' → ')).join(', ')}`,
        spanIds,
        causeSpanId: spanIds[0] ? decisionOf(g, spanIds[0]) : null,
        occurredAtMs: spanIds[0] ? g.nodes.get(spanIds[0])!.startMs : g.startMs,
        detail: { chains: novel, baselineRuns: base.workflowsSeen },
      });
    }
  }

  // 5. Cost spike against this workflow's history; the bottleneck span carries the blame.
  const bottleneck = all.filter((n) => n.costUsd > 0).sort((a, b) => b.costUsd - a.costUsd)[0];
  if (base.cost && base.cost.n >= 10 && bottleneck) {
    const { mean, std } = base.cost;
    const ratio = mean > 0 ? g.totalCost / mean : 0;
    if (g.totalCost > mean + 3 * Math.max(std, mean * 0.1) && ratio >= 2) {
      findings.push({
        kind: 'cost_spike',
        severity: ratio >= 5 ? 3 : 2,
        title: `Cost ${ratio.toFixed(1)}× the usual $${mean.toFixed(4)}; ${Math.round((bottleneck.costUsd / g.totalCost) * 100)}% in one ${bottleneck.model ?? ''} call`,
        spanIds: [bottleneck.spanId],
        causeSpanId: bottleneck.spanId,
        occurredAtMs: bottleneck.startMs,
        detail: { costUsd: g.totalCost, baselineMean: mean, baselineStd: std, ratio, bottleneckCost: bottleneck.costUsd, bottleneckTokens: bottleneck.inputTokens + bottleneck.outputTokens },
      });
    }
  }

  // 6. Latency spikes: a call over 3x its own p95 from the last day of rollups.
  const slow: { n: GNode; p95: number }[] = [];
  for (const n of all) {
    if (n.kind !== 'llm' && n.kind !== 'tool' && n.kind !== 'retrieval') continue;
    const b = base.latency.get(`${n.kind}|${n.kind === 'llm' ? n.model ?? '' : n.tool ?? ''}`);
    if (b && b.n >= 20 && n.durationMs > 3 * b.p95 && n.durationMs > 1500) slow.push({ n, p95: b.p95 });
  }
  if (slow.length) {
    slow.sort((a, b) => b.n.durationMs / b.p95 - a.n.durationMs / a.p95);
    const top = slow[0]!;
    findings.push({
      kind: 'latency_spike',
      severity: top.n.critical ? 2 : 1,
      title: `${top.n.tool ?? top.n.model ?? top.n.name} took ${(top.n.durationMs / 1000).toFixed(1)} s, ${(top.n.durationMs / top.p95).toFixed(1)}× its p95${top.n.critical ? ', on the critical path' : ''}`,
      spanIds: slow.slice(0, 5).map((s) => s.n.spanId),
      causeSpanId: top.n.spanId,
      occurredAtMs: top.n.startMs,
      detail: { durationMs: top.n.durationMs, p95Ms: top.p95, onCriticalPath: top.n.critical, count: slow.length },
    });
  }

  // 7. Error cascades: an error that failed every ancestor above it. The deepest error is the cause.
  for (const leaf of all.filter((n) => n.status === 2 && !n.children.some((c) => g.nodes.get(c)!.status === 2))) {
    const chain: GNode[] = [leaf];
    let p = leaf.parent ? g.nodes.get(leaf.parent) : undefined;
    while (p && p.status === 2) { chain.push(p); p = p.parent ? g.nodes.get(p.parent) : undefined; }
    if (chain.length < 3) continue;
    const agents = [...new Set(chain.map((c) => c.owner))];
    findings.push({
      kind: 'error_cascade',
      severity: agents.length >= 2 ? 3 : 2,
      title: `${leaf.tool ?? leaf.name} failed (${leaf.statusMessage ?? 'error'}) and took down ${chain.length - 1} spans across ${agents.join(', ')}`,
      spanIds: chain.map((c) => c.spanId),
      causeSpanId: leaf.spanId,
      occurredAtMs: leaf.startMs,
      detail: { depth: chain.length, agents, message: leaf.statusMessage },
    });
  }

  return findings;
}

/** Per-span flags for the UI and the rollups. */
export function spanFlags(g: Graph, findings: Finding[]): Map<string, string[]> {
  const flags = new Map<string, Set<string>>();
  const add = (id: string, f: string) => { if (!flags.has(id)) flags.set(id, new Set()); flags.get(id)!.add(f); };
  for (const n of g.nodes.values()) if (n.critical) add(n.spanId, 'critical');
  const bottleneck = [...g.nodes.values()].filter((n) => n.costUsd > 0).sort((a, b) => b.costUsd - a.costUsd)[0];
  if (bottleneck && g.totalCost > 0 && bottleneck.costUsd / g.totalCost >= 0.25) add(bottleneck.spanId, 'bottleneck');
  for (const f of findings) {
    for (const id of f.spanIds) add(id, f.kind);
    if (f.causeSpanId) add(f.causeSpanId, 'cause');
    if (f.kind === 'data_egress') add(String(f.detail.sourceSpan), 'taint_source');
  }
  return new Map([...flags].map(([k, v]) => [k, [...v]]));
}
