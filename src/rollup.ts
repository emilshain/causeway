// Minute rollups. Each dirty minute is recomputed from raw spans (delete + insert in one
// transaction), so late spans and re-flagged spans are always reflected exactly.
import type { Db } from './db.js';

export async function rollupMinutes(db: Db, minutesMs: number[]): Promise<number> {
  if (!minutesMs.length) return 0;
  const buckets = minutesMs.map((m) => new Date(m).toISOString());
  const lo = new Date(Math.min(...minutesMs)).toISOString();
  const hi = new Date(Math.max(...minutesMs) + 60_000).toISOString();
  const client = await db.connect();
  try {
    await client.query('begin');
    await client.query(`delete from rollup_minute where bucket = any($1::timestamptz[])`, [buckets]);
    const r = await client.query(
      `with s as (
         select date_trunc('minute', start_time) bucket, service, coalesce(agent, service) agent, kind,
                coalesce(model, '') model, coalesce(tool, '') tool, duration_ms, status, input_tokens, output_tokens, cost_usd, flags
         from spans
         where start_time >= $2 and start_time < $3 and date_trunc('minute', start_time) = any($1::timestamptz[])
       ),
       h as (
         select bucket, service, agent, kind, model, tool, hist_from(array_agg(b), array_agg(n)) hist
         from (select bucket, service, agent, kind, model, tool, latency_bucket(duration_ms) b, count(*) n from s group by 1,2,3,4,5,6,7) x
         group by 1,2,3,4,5,6
       )
       insert into rollup_minute (bucket, service, agent, kind, model, tool, span_count, error_count, input_tokens, output_tokens, cost_usd,
                                  dur_sum_ms, dur_max_ms, p50_ms, p95_ms, p99_ms, flagged_count, hist)
       select s.bucket, s.service, s.agent, s.kind, s.model, s.tool, count(*), count(*) filter (where status = 2),
              sum(input_tokens), sum(output_tokens), sum(cost_usd), sum(duration_ms), max(duration_ms),
              percentile_cont(0.5) within group (order by duration_ms),
              percentile_cont(0.95) within group (order by duration_ms),
              percentile_cont(0.99) within group (order by duration_ms),
              count(*) filter (where cardinality(array_remove(array_remove(flags, 'critical'), 'bottleneck')) > 0),
              h.hist
       from s join h using (bucket, service, agent, kind, model, tool)
       group by s.bucket, s.service, s.agent, s.kind, s.model, s.tool, h.hist`,
      [buckets, lo, hi],
    );
    await client.query('commit');
    return r.rowCount ?? 0;
  } catch (err) {
    await client.query('rollback').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}
