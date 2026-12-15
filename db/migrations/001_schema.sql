-- Causeway storage schema.
-- Raw spans and minute rollups are range-partitioned by day; partitions are created ahead of the
-- data by ensure_partitions() and dropped past the retention window by drop_partitions_before().

create table if not exists schema_migrations (
  version text primary key,
  applied_at timestamptz not null default now()
);

-- Raw spans --------------------------------------------------------------------------------------

create table if not exists spans (
  start_time      timestamptz      not null,
  end_time        timestamptz      not null,
  duration_ms     double precision not null,
  trace_id        text             not null,
  span_id         text             not null,
  parent_span_id  text,
  name            text             not null,
  kind            text             not null,            -- llm | agent | handoff | tool | retrieval | other
  otel_kind       smallint         not null default 0,  -- OTLP SpanKind
  service         text             not null default '',
  agent           text,
  model           text,
  tool            text,
  mcp_server      text,
  status          smallint         not null default 0,  -- 0 unset, 1 ok, 2 error
  status_message  text,
  input_tokens    integer          not null default 0,
  output_tokens   integer          not null default 0,
  cost_usd        double precision not null default 0,
  prompt_hash     text,
  prompt_excerpt  text,
  args_hash       text,
  sensitivity     text,
  egress          boolean          not null default false,
  destination     text,
  correlation_key text,
  attributes      jsonb            not null default '{}',
  events          jsonb            not null default '[]',
  links           jsonb            not null default '[]',
  flags           text[]           not null default '{}',
  ingested_at     timestamptz      not null default now(),
  primary key (start_time, trace_id, span_id)
) partition by range (start_time);

create index if not exists spans_trace_idx on spans (trace_id);
create index if not exists spans_corr_idx on spans (correlation_key) where correlation_key is not null;
create index if not exists spans_kind_time_idx on spans (kind, start_time);

-- Trace to workflow mapping. Traces are stitched into one workflow when context propagation breaks
-- across an A2A or MCP hop and the two sides are joined by a span link or a correlation key.

create table if not exists trace_workflow (
  trace_id    text primary key,
  workflow_id text not null,
  first_seen  timestamptz not null default now()
);
create index if not exists trace_workflow_wf_idx on trace_workflow (workflow_id);

create table if not exists span_edges (
  workflow_id text not null,
  from_trace  text not null,
  from_span   text not null,
  to_trace    text not null,
  to_span     text not null,
  via         text not null,   -- link | a2a_task | mcp_request
  created_at  timestamptz not null default now(),
  primary key (from_span, to_span)
);
create index if not exists span_edges_wf_idx on span_edges (workflow_id);

create table if not exists correlation_keys (
  key        text not null,
  side       text not null,    -- client | server
  trace_id   text not null,
  span_id    text not null,
  seen_at    timestamptz not null default now(),
  primary key (key, side)
);

-- Workflow summaries (one row per stitched workflow) ------------------------------------------

create table if not exists workflows (
  workflow_id    text primary key,
  name           text not null default '',
  root_agent     text,
  root_trace_id  text,
  root_span_id   text,
  started_at     timestamptz not null,
  ended_at       timestamptz not null,
  duration_ms    double precision not null default 0,
  span_count     integer not null default 0,
  trace_count    integer not null default 1,
  llm_calls      integer not null default 0,
  tool_calls     integer not null default 0,
  handoffs       integer not null default 0,
  agents         text[] not null default '{}',
  input_tokens   bigint not null default 0,
  output_tokens  bigint not null default 0,
  cost_usd       double precision not null default 0,
  error_count    integer not null default 0,
  anomaly_count  integer not null default 0,
  max_severity   smallint not null default 0, -- 0 none, 1 low, 2 medium, 3 high
  anomaly_kinds  text[] not null default '{}',
  status         text not null default 'open', -- open | settled
  last_span_at   timestamptz not null default now(),
  analyzed_at    timestamptz
);
create index if not exists workflows_started_idx on workflows (started_at desc);
create index if not exists workflows_open_idx on workflows (last_span_at) where status = 'open';
create index if not exists workflows_name_idx on workflows (name, started_at desc);

create table if not exists anomalies (
  id            bigserial primary key,
  workflow_id   text not null,
  detected_at   timestamptz not null default now(),
  occurred_at   timestamptz not null,
  kind          text not null,      -- rogue_loop | handoff_cycle | data_egress | novel_chain | cost_spike | latency_spike | error_cascade
  severity      smallint not null,  -- 1 low, 2 medium, 3 high
  title         text not null,
  span_ids      text[] not null default '{}',
  cause_span_id text,
  detail        jsonb not null default '{}'
);
create index if not exists anomalies_wf_idx on anomalies (workflow_id);
create index if not exists anomalies_time_idx on anomalies (occurred_at desc);

-- Tool-to-tool steps seen per agent, the baseline for novel-chain detection.
create table if not exists tool_bigrams (
  workflow_name text not null,
  bigram        text not null,   -- agent|toolA>toolB
  workflows     integer not null default 0,
  last_seen     timestamptz not null default now(),
  primary key (workflow_name, bigram)
);

-- Minute rollups ------------------------------------------------------------------------------
-- hist holds span counts in 64 quarter-octave latency buckets (bucket i >= 1 covers
-- [2^((i-1)/4), 2^(i/4)) ms, bucket 0 is under 1 ms, bucket 63 everything from ~49 s), so
-- percentiles merge across minutes, agents and models to within ~9%. p50/p95/p99 are exact per row.

create table if not exists rollup_minute (
  bucket        timestamptz not null,
  service       text not null default '',
  agent         text not null default '',
  kind          text not null,
  model         text not null default '',
  tool          text not null default '',
  span_count    integer not null,
  error_count   integer not null,
  input_tokens  bigint not null,
  output_tokens bigint not null,
  cost_usd      double precision not null,
  dur_sum_ms    double precision not null,
  dur_max_ms    double precision not null,
  p50_ms        double precision not null,
  p95_ms        double precision not null,
  p99_ms        double precision not null,
  flagged_count integer not null default 0,
  hist          integer[] not null,
  primary key (bucket, service, agent, kind, model, tool)
) partition by range (bucket);

-- Helpers -------------------------------------------------------------------------------------

-- 0-based bucket index for a duration.
create or replace function latency_bucket(ms double precision) returns integer
language sql immutable as $$
  select case when ms < 1 then 0 else least(63, floor(4 * log(2, ms::numeric))::int + 1) end
$$;

-- Builds a 64-slot histogram from (bucket, count) pairs: hist_from(array_agg(b), array_agg(n)).
create or replace function hist_from(b integer[], n bigint[]) returns integer[]
language plpgsql immutable as $$
declare
  h integer[] := array_fill(0, array[64]);
  i int;
begin
  for i in 1..coalesce(array_length(b, 1), 0) loop
    h[b[i] + 1] := h[b[i] + 1] + n[i];
  end loop;
  return h;
end $$;

create or replace function hist_add(a integer[], b integer[]) returns integer[]
language plpgsql immutable as $$
declare
  h integer[] := array_fill(0, array[64]);
  i int;
begin
  for i in 1..64 loop h[i] := coalesce(a[i], 0) + coalesce(b[i], 0); end loop;
  return h;
end $$;

create or replace aggregate hist_sum(integer[]) (sfunc = hist_add, stype = integer[]);

-- Quantile q (0..1) of a merged histogram, interpolated inside its bucket.
create or replace function hist_quantile(h integer[], q double precision) returns double precision
language plpgsql immutable as $$
declare
  total bigint := 0;
  run bigint := 0;
  target double precision;
  c int;
  lo double precision;
  hi double precision;
  i int;
begin
  if h is null then return 0; end if;
  for i in 1..64 loop total := total + coalesce(h[i], 0); end loop;
  if total = 0 then return 0; end if;
  target := greatest(1, q * total);
  for i in 1..64 loop
    c := coalesce(h[i], 0);
    if c > 0 and run + c >= target then
      lo := case when i = 1 then 0 else power(2, (i - 2) / 4.0) end;
      hi := case when i = 1 then 1 else power(2, (i - 1) / 4.0) end;
      return lo + (hi - lo) * ((target - run) / c);
    end if;
    run := run + c;
  end loop;
  return power(2, 63 / 4.0);
end $$;

create or replace function ensure_partitions(parent text, from_day date, to_day date) returns void
language plpgsql as $$
declare
  d date := from_day;
  part text;
begin
  while d <= to_day loop
    part := format('%s_p%s', parent, to_char(d, 'YYYYMMDD'));
    if to_regclass(part) is null then
      execute format('create table if not exists %I partition of %I for values from (%L) to (%L)',
                     part, parent, d::timestamptz, (d + 1)::timestamptz);
    end if;
    d := d + 1;
  end loop;
end $$;

create or replace function drop_partitions_before(parent text, cutoff date) returns integer
language plpgsql as $$
declare
  r record;
  n int := 0;
begin
  for r in
    select c.relname from pg_inherits i
    join pg_class c on c.oid = i.inhrelid
    join pg_class p on p.oid = i.inhparent
    where p.relname = parent and c.relname ~ ('^' || parent || '_p[0-9]{8}$')
      and to_date(right(c.relname, 8), 'YYYYMMDD') < cutoff
  loop
    execute format('drop table if exists %I', r.relname);
    n := n + 1;
  end loop;
  return n;
end $$;

select ensure_partitions('spans', current_date - 2, current_date + 2);
select ensure_partitions('rollup_minute', current_date - 2, current_date + 2);
