import type { Db } from './db.js';
import { loadWorkflow } from './analyzer.js';
import { attribute, buildGraph, dependencyGraph } from './analysis/graph.js';

const WINDOWS: Record<string, number> = { '15m': 15, '1h': 60, '6h': 360, '24h': 1440, '7d': 10080 };
export const windowMinutes = (w: unknown) => WINDOWS[String(w)] ?? 360;

export async function overview(db: Db, windowMin: number) {
  // Aim for ~90 points on the chart; snap the step to a whole number of minutes.
  const stepMin = Math.max(1, Math.round(windowMin / 90));
  const since = `now() - interval '${windowMin} minutes'`;
  const [totals, series, latency, byModel, byAgent, wf, anomalies, kinds] = await Promise.all([
    db.query(
      `select coalesce(sum(span_count), 0)::bigint spans, coalesce(sum(error_count), 0)::bigint errors, coalesce(sum(input_tokens), 0)::bigint input_tokens,
              coalesce(sum(output_tokens), 0)::bigint output_tokens, coalesce(sum(cost_usd), 0) cost_usd, coalesce(sum(flagged_count), 0)::bigint flagged
       from rollup_minute where bucket >= ${since}`,
    ),
    db.query(
      `select extract(epoch from date_bin(interval '${stepMin} minutes', bucket, timestamptz '2000-01-01')) * 1000 t,
              sum(input_tokens)::bigint input_tokens, sum(output_tokens)::bigint output_tokens, sum(cost_usd) cost_usd,
              sum(span_count)::bigint spans, sum(error_count)::bigint errors, sum(flagged_count)::bigint flagged,
              hist_quantile(hist_sum(hist) filter (where kind = 'llm'), 0.95) llm_p95
       from rollup_minute where bucket >= ${since} group by 1 order by 1`,
    ),
    db.query(
      `select kind, case when kind = 'llm' then model else tool end key, sum(span_count)::bigint n, sum(error_count)::bigint errors,
              hist_quantile(hist_sum(hist), 0.5) p50, hist_quantile(hist_sum(hist), 0.95) p95, hist_quantile(hist_sum(hist), 0.99) p99,
              max(dur_max_ms) max_ms, sum(cost_usd) cost_usd
       from rollup_minute where bucket >= ${since} and kind in ('llm', 'tool', 'retrieval') group by 1, 2 order by sum(dur_sum_ms) desc limit 14`,
    ),
    db.query(
      `select model, sum(input_tokens)::bigint input_tokens, sum(output_tokens)::bigint output_tokens, sum(cost_usd) cost_usd, sum(span_count)::bigint calls
       from rollup_minute where bucket >= ${since} and kind = 'llm' group by 1 order by 4 desc limit 8`,
    ),
    db.query(
      `select agent, sum(cost_usd) cost_usd, sum(input_tokens + output_tokens)::bigint tokens, sum(span_count)::bigint spans, sum(flagged_count)::bigint flagged
       from rollup_minute where bucket >= ${since} group by 1 order by 2 desc limit 8`,
    ),
    db.query(
      `select count(*)::int n, count(*) filter (where anomaly_count > 0)::int anomalous,
              coalesce(percentile_cont(0.5) within group (order by cost_usd), 0) cost_p50, coalesce(percentile_cont(0.95) within group (order by cost_usd), 0) cost_p95,
              coalesce(max(cost_usd), 0) cost_max, coalesce(percentile_cont(0.5) within group (order by duration_ms), 0) dur_p50,
              coalesce(percentile_cont(0.95) within group (order by duration_ms), 0) dur_p95, coalesce(percentile_cont(0.99) within group (order by duration_ms), 0) dur_p99
       from workflows where status = 'settled' and started_at >= ${since}`,
    ),
    db.query(
      `select a.id, a.workflow_id, extract(epoch from a.occurred_at) * 1000 occurred_ms, a.kind, a.severity, a.title, a.cause_span_id, w.name workflow_name
       from anomalies a join workflows w using (workflow_id) where a.occurred_at >= ${since} order by a.severity desc, a.occurred_at desc limit 30`,
    ),
    db.query(`select kind, count(*)::int n, max(severity)::int severity from anomalies where occurred_at >= ${since} group by 1 order by 2 desc`),
  ]);
  return {
    windowMin, stepMin,
    totals: totals.rows[0], workflows: wf.rows[0],
    series: series.rows.map((r) => ({ ...r, t: Number(r.t) })),
    latency: latency.rows, byModel: byModel.rows, byAgent: byAgent.rows,
    anomalies: anomalies.rows.map((r) => ({ ...r, occurred_ms: Number(r.occurred_ms) })), anomalyKinds: kinds.rows,
  };
}

export async function listWorkflows(db: Db, opts: { windowMin: number; q?: string; anomalous?: boolean; sort?: string; limit?: number }) {
  const where = [`started_at >= now() - interval '${opts.windowMin} minutes'`, `status = 'settled'`];
  const params: unknown[] = [];
  if (opts.anomalous) where.push('anomaly_count > 0');
  if (opts.q) {
    params.push(`%${opts.q}%`);
    where.push(`(name ilike $${params.length} or workflow_id ilike $${params.length} or array_to_string(agents, ' ') ilike $${params.length})`);
  }
  const order = { cost: 'cost_usd desc', duration: 'duration_ms desc', severity: 'max_severity desc, started_at desc' }[opts.sort ?? ''] ?? 'started_at desc';
  params.push(Math.min(opts.limit ?? 100, 500));
  const r = await db.query(
    `select workflow_id, name, root_agent, extract(epoch from started_at) * 1000 started_ms, duration_ms, span_count, trace_count, llm_calls, tool_calls,
            handoffs, agents, input_tokens, output_tokens, cost_usd, error_count, anomaly_count, max_severity, anomaly_kinds
     from workflows where ${where.join(' and ')} order by ${order} limit $${params.length}`,
    params,
  );
  return r.rows.map((x) => ({ ...x, started_ms: Number(x.started_ms) }));
}

export async function workflowDetail(db: Db, id: string) {
  const data = await loadWorkflow(db, id, true);
  if (!data || !data.spans.length) return null;
  const g = buildGraph(data.spans, data.edges);
  const [wf, an] = await Promise.all([
    db.query(`select *, extract(epoch from started_at) * 1000 started_ms from workflows where workflow_id = $1`, [id]),
    db.query(`select id, kind, severity, title, span_ids, cause_span_id, detail, extract(epoch from occurred_at) * 1000 occurred_ms from anomalies where workflow_id = $1 order by severity desc, occurred_at`, [id]),
  ]);
  const nodes = [...g.nodes.values()];
  const bySelfCost = nodes.filter((n) => n.costUsd > 0).sort((a, b) => b.costUsd - a.costUsd).slice(0, 5);
  const bySelfTime = [...nodes].sort((a, b) => b.selfMs - a.selfMs).slice(0, 5);
  return {
    workflow: wf.rows[0] ? { ...wf.rows[0], started_ms: Number(wf.rows[0].started_ms) } : { workflow_id: id },
    root: g.root,
    startMs: g.startMs,
    endMs: g.endMs,
    totalCost: g.totalCost,
    spans: nodes.map(({ children, ...n }) => ({ ...n, childCount: children.length })),
    edges: data.edges,
    anomalies: an.rows.map((r) => ({ ...r, occurred_ms: Number(r.occurred_ms) })),
    dependencies: dependencyGraph(g),
    bottlenecks: {
      cost: bySelfCost.map((n) => ({ spanId: n.spanId, name: n.name, owner: n.owner, model: n.model, costUsd: n.costUsd, share: g.totalCost ? n.costUsd / g.totalCost : 0, tokens: n.inputTokens + n.outputTokens })),
      time: bySelfTime.map((n) => ({ spanId: n.spanId, name: n.name, owner: n.owner, selfMs: n.selfMs, critical: n.critical })),
    },
  };
}

export async function attributionFor(db: Db, id: string, spanId: string) {
  const data = await loadWorkflow(db, id);
  if (!data) return null;
  const g = buildGraph(data.spans, data.edges);
  if (!g.nodes.has(spanId)) return null;
  return attribute(g, spanId);
}
