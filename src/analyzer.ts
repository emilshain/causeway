// Settles workflows: once no span has arrived for `settleMs`, the stitched workflow is loaded,
// analysed, and its summary, anomalies and per-span flags are written back.
import { EventEmitter } from 'node:events';
import type { Db } from './db.js';
import { buildGraph, type Edge, type Graph, type SpanRecord } from './analysis/graph.js';
import { detect, spanFlags, toolSequenceBigrams, type Baselines } from './analysis/detect.js';

const SPAN_SELECT = `
  s.trace_id "traceId", s.span_id "spanId", s.parent_span_id "parentSpanId", s.name, s.kind, s.otel_kind "otelKind", s.service, s.agent, s.model, s.tool,
  s.mcp_server "mcpServer", extract(epoch from s.start_time) * 1000 "startMs", extract(epoch from s.end_time) * 1000 "endMs", s.duration_ms "durationMs",
  s.status, s.status_message "statusMessage", s.input_tokens "inputTokens", s.output_tokens "outputTokens", s.cost_usd "costUsd", s.prompt_hash "promptHash",
  s.prompt_excerpt "promptExcerpt", s.args_hash "argsHash", s.sensitivity, s.egress, s.destination, s.flags, s.start_time`;

export async function loadWorkflow(db: Db, workflowId: string, withAttributes = false): Promise<{ spans: SpanRecord[]; edges: Edge[] } | null> {
  const traces = (await db.query<{ trace_id: string }>(`select trace_id from trace_workflow where workflow_id = $1`, [workflowId])).rows.map((r) => r.trace_id);
  if (!traces.length) return null;
  const wf = (await db.query<{ started_at: Date; ended_at: Date }>(`select started_at, ended_at from workflows where workflow_id = $1`, [workflowId])).rows[0];
  // Bound the scan to the workflow's time range (plus slack) so only its partitions are read.
  const lo = wf ? new Date(wf.started_at.getTime() - 3_600_000) : new Date(0);
  const hi = wf ? new Date(wf.ended_at.getTime() + 3_600_000) : new Date(8.64e15);
  const spans = await db.query<SpanRecord>(
    `select ${SPAN_SELECT}${withAttributes ? ', s.attributes' : ''} from spans s where s.trace_id = any($1) and s.start_time between $2 and $3 order by s.start_time`,
    [traces, lo, hi],
  );
  const edges = await db.query<Edge>(`select from_span "fromSpan", to_span "toSpan", via from span_edges where workflow_id = $1`, [workflowId]);
  return { spans: spans.rows.map((r) => ({ ...r, startMs: Number(r.startMs), endMs: Number(r.endMs) })), edges: edges.rows };
}

export class Analyzer extends EventEmitter {
  private timer: NodeJS.Timeout | null = null;
  private running = false;
  private latencyCache: { at: number; map: Baselines['latency'] } | null = null;

  constructor(private db: Db, private settleMs: number, private egressAllowlist: string[]) { super(); }

  start(intervalMs = 1000) {
    this.timer = setInterval(() => void this.tick(), intervalMs);
  }
  stop() { if (this.timer) clearInterval(this.timer); }

  async tick(): Promise<number> {
    if (this.running) return 0;
    this.running = true;
    let n = 0;
    try {
      const due = await this.db.query<{ workflow_id: string }>(
        `select workflow_id from workflows where status = 'open' and last_span_at < now() - ($1::int * interval '1 millisecond') order by started_at limit 50`,
        [this.settleMs],
      );
      for (const { workflow_id } of due.rows) {
        try {
          await this.analyze(workflow_id);
          n++;
        } catch (err) {
          console.error('[analyzer]', workflow_id, (err as Error).message);
          await this.db.query(`update workflows set status = 'settled', analyzed_at = now() where workflow_id = $1`, [workflow_id]);
        }
      }
    } finally {
      this.running = false;
    }
    return n;
  }

  async baselines(name: string, excludeId: string): Promise<Baselines> {
    const [seen, bigrams, cost] = await Promise.all([
      this.db.query<{ n: number }>(`select count(*)::int n from workflows where name = $1 and status = 'settled' and workflow_id <> $2 and started_at > now() - interval '7 days'`, [name, excludeId]),
      this.db.query<{ bigram: string; workflows: number }>(`select bigram, workflows from tool_bigrams where workflow_name = $1`, [name]),
      this.db.query<{ n: number; mean: number; std: number }>(
        `select count(*)::int n, coalesce(avg(cost_usd), 0) mean, coalesce(stddev_samp(cost_usd), 0) std from (
           select cost_usd from workflows where name = $1 and status = 'settled' and workflow_id <> $2 and started_at > now() - interval '7 days'
           order by started_at desc limit 500) x`,
        [name, excludeId],
      ),
    ]);
    if (!this.latencyCache || Date.now() - this.latencyCache.at > 30_000) {
      const r = await this.db.query<{ key: string; p95: number; n: number }>(
        `select kind || '|' || case when kind = 'llm' then model else tool end key, hist_quantile(hist_sum(hist), 0.95) p95, sum(span_count)::int n
         from rollup_minute where bucket > now() - interval '1 day' and kind in ('llm', 'tool', 'retrieval') group by 1`,
      );
      this.latencyCache = { at: Date.now(), map: new Map(r.rows.map((x) => [x.key, { p95: Number(x.p95), n: x.n }])) };
    }
    const c = cost.rows[0]!;
    return {
      workflowsSeen: seen.rows[0]!.n,
      bigrams: new Map(bigrams.rows.map((r) => [r.bigram, r.workflows])),
      cost: { n: c.n, mean: Number(c.mean), std: Number(c.std) },
      latency: this.latencyCache.map,
      egressAllowlist: this.egressAllowlist,
    };
  }

  async analyze(workflowId: string): Promise<Graph | null> {
    const data = await loadWorkflow(this.db, workflowId);
    if (!data || !data.spans.length) {
      await this.db.query(`update workflows set status = 'settled', analyzed_at = now() where workflow_id = $1`, [workflowId]);
      return null;
    }
    const g = buildGraph(data.spans, data.edges);
    const root = g.nodes.get(g.root)!;
    const name = root.name;
    const base = await this.baselines(name, workflowId);
    const findings = detect(g, base);
    const flags = spanFlags(g, findings);

    const nodes = [...g.nodes.values()];
    const agents = [...new Set(nodes.filter((n) => n.kind === 'agent').map((n) => n.owner))];
    const sum = (f: (n: (typeof nodes)[number]) => number) => nodes.reduce((a, n) => a + f(n), 0);
    const severity = findings.reduce((m, f) => Math.max(m, f.severity), 0);

    const client = await this.db.connect();
    try {
      await client.query('begin');
      // Skip the write if spans arrived while we were analysing; the next tick picks it up again.
      const fresh = await client.query(`select 1 from workflows where workflow_id = $1 and last_span_at < now() - ($2::int * interval '1 millisecond') for update`, [workflowId, this.settleMs]);
      if (!fresh.rowCount) { await client.query('rollback'); return g; }
      await client.query(
        `update workflows set name = $2, root_agent = $3, root_trace_id = $4, root_span_id = $5,
           started_at = to_timestamp($6 / 1000.0), ended_at = to_timestamp($7 / 1000.0), duration_ms = $7 - $6, span_count = $8,
           trace_count = $9, llm_calls = $10, tool_calls = $11, handoffs = $12, agents = $13, input_tokens = $14, output_tokens = $15,
           cost_usd = $16, error_count = $17, anomaly_count = $18, max_severity = $19, anomaly_kinds = $20, status = 'settled', analyzed_at = now()
         where workflow_id = $1`,
        [
          workflowId, name, root.owner || root.service, root.traceId, root.spanId, g.startMs, g.endMs, nodes.length,
          new Set(nodes.map((n) => n.traceId)).size, nodes.filter((n) => n.kind === 'llm').length,
          nodes.filter((n) => n.kind === 'tool' || n.kind === 'retrieval').length, nodes.filter((n) => n.kind === 'handoff').length,
          agents, sum((n) => n.inputTokens), sum((n) => n.outputTokens), g.totalCost, nodes.filter((n) => n.status === 2).length,
          findings.length, severity, [...new Set(findings.map((f) => f.kind))],
        ],
      );
      await client.query(`delete from anomalies where workflow_id = $1`, [workflowId]);
      for (const f of findings) {
        await client.query(
          `insert into anomalies (workflow_id, occurred_at, kind, severity, title, span_ids, cause_span_id, detail) values ($1, to_timestamp($2 / 1000.0), $3, $4, $5, $6, $7, $8)`,
          [workflowId, f.occurredAtMs, f.kind, f.severity, f.title, f.spanIds, f.causeSpanId, JSON.stringify(f.detail)],
        );
      }
      // Rewrite flags for every span of the workflow (clears stale ones too).
      const ids = nodes.map((n) => n.spanId);
      const fl = nodes.map((n) => `{${(flags.get(n.spanId) ?? []).join(',')}}`);
      const starts = nodes.map((n) => new Date(n.startMs).toISOString());
      await client.query(
        `update spans s set flags = u.flags::text[] from unnest($1::text[], $2::text[], $3::timestamptz[]) u(span_id, flags, start_time)
         where s.span_id = u.span_id and s.start_time = u.start_time and s.flags is distinct from u.flags::text[]`,
        [ids, fl, starts],
      );
      for (const b of toolSequenceBigrams(g)) {
        await client.query(
          `insert into tool_bigrams (workflow_name, bigram, workflows) values ($1, $2, 1)
           on conflict (workflow_name, bigram) do update set workflows = tool_bigrams.workflows + 1, last_seen = now()`,
          [name, b],
        );
      }
      await client.query('commit');
    } catch (err) {
      await client.query('rollback').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
    const minutes = [...new Set(nodes.map((n) => Math.floor(n.startMs / 60_000) * 60_000))];
    this.emit('settled', { workflowId, findings: findings.length, severity, minutes });
    return g;
  }
}
