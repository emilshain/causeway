// Span ingestion: batched inserts into the partitioned spans table, plus trace stitching. When
// trace context is not propagated across an A2A or MCP hop, the callee starts a new trace; it is
// joined to the caller's workflow by an OTLP span link or by a shared correlation key
// (a2a.task.id, or mcp.session.id + mcp.request.id) seen on both sides.
import { EventEmitter } from 'node:events';
import type pg from 'pg';
import { PartitionKeeper, type Db } from './db.js';
import type { NormalizedSpan } from './otlp.js';

const MAX_QUEUE = 50_000;
const FLUSH_SPANS = 1000;
const FLUSH_MS = 250;
const MAX_FUTURE_MS = 3_600_000;

export interface CollectorStats { accepted: number; rejected: number; batches: number; stitched: number; queue: number }

export class Collector extends EventEmitter {
  private queue: NormalizedSpan[] = [];
  private timer: NodeJS.Timeout | null = null;
  private flushing: Promise<void> = Promise.resolve();
  private partitions: PartitionKeeper;
  /** Minute buckets (ms) touched since the last rollup. */
  readonly dirtyMinutes = new Set<number>();
  readonly stats: CollectorStats = { accepted: 0, rejected: 0, batches: 0, stitched: 0, queue: 0 };

  constructor(private db: Db, private retentionDays: number) {
    super();
    this.partitions = new PartitionKeeper(db);
  }

  /** Queues spans; returns how many were rejected (too old, too far in the future, or queue full). */
  submit(spans: NormalizedSpan[]): { accepted: number; rejected: number; reasons: string[] } {
    const now = Date.now();
    const oldest = now - this.retentionDays * 86_400_000;
    let rejected = 0;
    const reasons = new Set<string>();
    for (const s of spans) {
      if (s.startMs < oldest) { rejected++; reasons.add(`span ${s.spanId} is older than the ${this.retentionDays}-day retention`); continue; }
      if (s.startMs > now + MAX_FUTURE_MS) { rejected++; reasons.add(`span ${s.spanId} starts more than an hour in the future`); continue; }
      if (this.queue.length >= MAX_QUEUE) { rejected++; reasons.add('collector queue is full, retry later'); continue; }
      this.queue.push(s);
    }
    this.stats.accepted += spans.length - rejected;
    this.stats.rejected += rejected;
    this.stats.queue = this.queue.length;
    if (this.queue.length >= FLUSH_SPANS) this.flushSoon(0);
    else this.flushSoon(FLUSH_MS);
    return { accepted: spans.length - rejected, rejected, reasons: [...reasons] };
  }

  get queueFull(): boolean { return this.queue.length >= MAX_QUEUE; }

  private flushSoon(ms: number) {
    if (this.timer && ms > 0) return;
    if (this.timer) clearTimeout(this.timer);
    this.timer = setTimeout(() => { this.timer = null; void this.flush(); }, ms);
  }

  /** Writes everything queued so far. Flushes run one at a time. */
  flush(): Promise<void> {
    this.flushing = this.flushing.then(async () => {
      while (this.queue.length) {
        const batch = this.queue.splice(0, FLUSH_SPANS);
        this.stats.queue = this.queue.length;
        try {
          await this.write(batch);
          this.stats.batches++;
        } catch (err) {
          console.error('[collector] batch failed, dropping', batch.length, 'spans:', (err as Error).message);
          this.stats.rejected += batch.length;
          this.stats.accepted -= batch.length;
        }
      }
    });
    return this.flushing;
  }

  private async write(batch: NormalizedSpan[]) {
    // Duplicate span ids inside one batch (exporter retries) would fail the multi-row insert.
    const unique = [...new Map(batch.map((s) => [`${s.traceId}:${s.spanId}:${s.startMs}`, s])).values()];
    await this.partitions.ensure(Math.min(...unique.map((s) => s.startMs)), Math.max(...unique.map((s) => s.startMs)));
    const client = await this.db.connect();
    const touched = new Set<string>();
    try {
      await client.query('begin');
      for (let i = 0; i < unique.length; i += 200) await insertSpans(client, unique.slice(i, i + 200));

      const traces = [...new Set(unique.map((s) => s.traceId))];
      await client.query(`insert into trace_workflow (trace_id, workflow_id) select t, t from unnest($1::text[]) t on conflict do nothing`, [traces]);

      for (const s of unique) {
        // A root span with a link to another trace: that trace caused this one.
        if (!s.parentSpanId) {
          for (const l of s.links) {
            if (l.traceId === s.traceId) continue;
            await client.query(`insert into trace_workflow (trace_id, workflow_id) values ($1, $1) on conflict do nothing`, [l.traceId]);
            const wf = await mergeTraces(client, l.traceId, s.traceId);
            await addEdge(client, wf, l.traceId, l.spanId, s.traceId, s.spanId, 'link');
            this.stats.stitched++;
          }
        }
        if (s.correlation) {
          await client.query(
            `insert into correlation_keys (key, side, trace_id, span_id) values ($1, $2, $3, $4) on conflict (key, side) do nothing`,
            [s.correlation.key, s.correlation.side, s.traceId, s.spanId],
          );
          const other = await client.query<{ trace_id: string; span_id: string }>(
            `select trace_id, span_id from correlation_keys where key = $1 and side = $2`,
            [s.correlation.key, s.correlation.side === 'client' ? 'server' : 'client'],
          );
          const o = other.rows[0];
          if (o && o.trace_id !== s.traceId) {
            const [client_, server] = s.correlation.side === 'client' ? [{ t: s.traceId, s: s.spanId }, { t: o.trace_id, s: o.span_id }] : [{ t: o.trace_id, s: o.span_id }, { t: s.traceId, s: s.spanId }];
            const wf = await mergeTraces(client, client_.t, server.t);
            await addEdge(client, wf, client_.t, client_.s, server.t, server.s, s.correlation.key.startsWith('a2a:') ? 'a2a_task' : 'mcp_request');
            this.stats.stitched++;
          }
        }
      }

      // Upsert the workflow summary rows and reopen them for analysis.
      const byWf = await client.query<{ workflow_id: string; trace_id: string }>(`select workflow_id, trace_id from trace_workflow where trace_id = any($1)`, [traces]);
      const wfOf = new Map(byWf.rows.map((r) => [r.trace_id, r.workflow_id]));
      const agg = new Map<string, { start: number; end: number }>();
      for (const s of unique) {
        const wf = wfOf.get(s.traceId)!;
        const a = agg.get(wf);
        agg.set(wf, { start: Math.min(a?.start ?? Infinity, s.startMs), end: Math.max(a?.end ?? -Infinity, s.endMs) });
        touched.add(wf);
      }
      for (const [wf, a] of agg) {
        await client.query(
          `insert into workflows (workflow_id, started_at, ended_at, last_span_at, status)
           values ($1, to_timestamp($2 / 1000.0), to_timestamp($3 / 1000.0), now(), 'open')
           on conflict (workflow_id) do update set
             started_at = least(workflows.started_at, excluded.started_at),
             ended_at = greatest(workflows.ended_at, excluded.ended_at),
             last_span_at = now(), status = 'open'`,
          [wf, a.start, a.end],
        );
      }
      await client.query('commit');
    } catch (err) {
      await client.query('rollback').catch(() => {});
      throw err;
    } finally {
      client.release();
    }
    for (const s of unique) this.dirtyMinutes.add(Math.floor(s.startMs / 60_000) * 60_000);
    this.emit('batch', { spans: unique.length, workflows: [...touched] });
  }
}

const COLS = [
  'start_time', 'end_time', 'duration_ms', 'trace_id', 'span_id', 'parent_span_id', 'name', 'kind', 'otel_kind', 'service', 'agent', 'model', 'tool',
  'mcp_server', 'status', 'status_message', 'input_tokens', 'output_tokens', 'cost_usd', 'prompt_hash', 'prompt_excerpt', 'args_hash', 'sensitivity',
  'egress', 'destination', 'correlation_key', 'attributes', 'events', 'links',
];

async function insertSpans(client: pg.PoolClient, spans: NormalizedSpan[]) {
  const values: unknown[] = [];
  const rows: string[] = [];
  for (const s of spans) {
    const base = values.length;
    values.push(
      new Date(s.startMs).toISOString(), new Date(s.endMs).toISOString(), s.durationMs, s.traceId, s.spanId, s.parentSpanId, s.name, s.kind, s.otelKind,
      s.service, s.agent, s.model, s.tool, s.mcpServer, s.status, s.statusMessage, Math.round(s.inputTokens), Math.round(s.outputTokens), s.costUsd,
      s.promptHash, s.promptExcerpt, s.argsHash, s.sensitivity, s.egress, s.destination, s.correlation?.key ?? null,
      JSON.stringify(s.attributes), JSON.stringify(s.events), JSON.stringify(s.links),
    );
    rows.push(`(${COLS.map((_, i) => `$${base + i + 1}`).join(',')})`);
  }
  await client.query(`insert into spans (${COLS.join(',')}) values ${rows.join(',')} on conflict do nothing`, values);
}

/** Moves every trace of the callee's workflow into the caller's. Returns the surviving workflow id. */
async function mergeTraces(client: pg.PoolClient, callerTrace: string, calleeTrace: string): Promise<string> {
  const r = await client.query<{ trace_id: string; workflow_id: string }>(`select trace_id, workflow_id from trace_workflow where trace_id = any($1)`, [[callerTrace, calleeTrace]]);
  const wf = new Map(r.rows.map((x) => [x.trace_id, x.workflow_id]));
  const keep = wf.get(callerTrace) ?? callerTrace;
  const drop = wf.get(calleeTrace) ?? calleeTrace;
  if (keep === drop) return keep;
  await client.query(`update trace_workflow set workflow_id = $1 where workflow_id = $2`, [keep, drop]);
  await client.query(`update span_edges set workflow_id = $1 where workflow_id = $2`, [keep, drop]);
  const old = await client.query<{ started_at: Date; ended_at: Date }>(`delete from workflows where workflow_id = $1 returning started_at, ended_at`, [drop]);
  await client.query(`delete from anomalies where workflow_id = $1`, [drop]);
  const o = old.rows[0];
  if (o) {
    await client.query(
      `insert into workflows (workflow_id, started_at, ended_at, status) values ($1, $2, $3, 'open')
       on conflict (workflow_id) do update set started_at = least(workflows.started_at, excluded.started_at), ended_at = greatest(workflows.ended_at, excluded.ended_at), status = 'open', last_span_at = now()`,
      [keep, o.started_at, o.ended_at],
    );
  }
  return keep;
}

async function addEdge(client: pg.PoolClient, wf: string, fromTrace: string, fromSpan: string, toTrace: string, toSpan: string, via: string) {
  await client.query(
    `insert into span_edges (workflow_id, from_trace, from_span, to_trace, to_span, via) values ($1, $2, $3, $4, $5, $6) on conflict do nothing`,
    [wf, fromTrace, fromSpan, toTrace, toSpan, via],
  );
}
