# Causeway

**Multi-hop trace and causal attribution engine for agent systems.** When three agents delegate tasks across A2A and MCP calls and something breaks or leaks data, standard logs cannot trace which prompt or sub-agent triggered the downstream side effect. Causeway solves that.

## What it does

- **OTLP/HTTP collector** ingests OpenTelemetry spans from every service (agents, MCP servers) and stitches them into one workflow when context propagation breaks across A2A or MCP hops (via span links, `a2a.task.id`, or `mcp.session.id` + `mcp.request.id`)
- **Time-partitioned PostgreSQL** stores raw spans, minute rollups (token burn, cost, latency histograms), and workflow summaries with anomaly findings
- **Causal graph analysis** builds the full delegation tree, marks the critical path, computes inclusive cost and self time per span, and attributes every side effect back through the LLM decisions and agent hand-offs that caused it
- **Anomaly detectors** flag rogue loops, hand-off cycles, data egress (sensitive read → external call), novel tool chains, cost spikes, latency spikes, and error cascades, each with the cause span (the LLM completion or upstream error that set it off)
- **Causal flamegraph console** (live SSE feed) shows every workflow's dependency graph (agents → tools, agents → agents), the critical path, per-span attribution, and the exact chain from the root prompt to any flagged span

## Architecture

```
┌────────────┐  OTLP/HTTP JSON   ┌───────────────────────────────────────┐
│  Agent A   ├──────────────────►│  Collector (stitching, partitions)   │
│  Agent B   │                    │  ↓                                    │
│  Agent C   │                    │  Analyzer (settle, graph, detect)    │
│  MCP tools │                    │  ↓                                    │
└────────────┘                    │  Rollups (minute histograms)         │
                                  └───────────────┬───────────────────────┘
                                                  │
                                  ┌───────────────▼───────────────────────┐
                                  │  PostgreSQL (partitioned by day)      │
                                  │  - spans (raw, with flags)            │
                                  │  - workflows (stitched summaries)     │
                                  │  - anomalies (findings + cause spans) │
                                  │  - rollup_minute (histograms, p95)    │
                                  │  - tool_bigrams (baseline for novel)  │
                                  └───────────────┬───────────────────────┘
                                                  │
                                  ┌───────────────▼───────────────────────┐
                                  │  HTTP/SSE (console + API)             │
                                  │  - /v1/traces (OTLP ingest)           │
                                  │  - /api/overview, /api/workflows      │
                                  │  - /api/workflows/:id/attribution/:sid│
                                  │  - / (causal flamegraph UI, TBD)      │
                                  └───────────────────────────────────────┘
```

**Trace stitching:** when trace context is not propagated (A2A or MCP hop), the two sides are joined by:
1. OTLP span links (root span of the callee links back to the caller's hand-off span)
2. Correlation keys: `a2a.task.id` on both sides, or `mcp.session.id` + `mcp.request.id`
3. Merged into one `workflow_id`; every trace of that workflow shares the workflow's anomaly findings

**Anomaly detection:**
- **Rogue loops:** same tool+args called 3+ times, or any tool 8+ times, under one agent
- **Hand-off cycles:** agent A → B → A (detected via back edges in the delegation graph)
- **Data egress:** sensitive data read (sensitivity attr), then sent to a non-allowlisted host
- **Novel chains:** tool-to-tool bigrams never seen in 20+ earlier runs of this workflow
- **Cost spikes:** >3σ above the workflow's historical mean, ratio ≥2×
- **Latency spikes:** >3× the span's p95 from the last day's rollups
- **Error cascades:** one error that failed ≥3 ancestors

**Critical path & attribution:**
- Critical path: the chain of spans (last-finishing child, walked back) that determined the workflow's end time
- Attribution: for any span, the full lineage (origin → handoffs → LLM decisions → effect), with the LLM completion that triggered the target span directly

## Semantic conventions

Causeway normalises spans using [OpenTelemetry GenAI](https://opentelemetry.io/docs/specs/semconv/gen-ai/) and the [MCP semantic conventions](https://spec.modelcontextprotocol.io/specification/architecture/#observability):

- `gen_ai.operation.name`: `chat`, `execute_tool`, `invoke_agent`, `create_agent`, `retrieval`
- `gen_ai.agent.name`, `gen_ai.request.model`, `gen_ai.tool.name`, `mcp.server.name`
- `gen_ai.usage.input_tokens`, `gen_ai.usage.output_tokens`
- `a2a.task.id` (or `a2a.method`) for A2A hand-offs
- `mcp.method.name`, `mcp.session.id`, `mcp.request.id` for MCP tool calls
- `causeway.data.sensitivity`: `pii`, `phi`, `secret`, etc. (opt-in, marks sources for egress detection)
- `causeway.egress`: boolean, or inferred from tool name matching `/(http|fetch|webhook|post|email|send|slack|upload)/i`
- `server.address` or `url.full` for the destination host

Span categories: `llm`, `agent`, `handoff`, `tool`, `retrieval`, `other`.

## Quick start

```bash
npm install
npm run dev             # embedded PostgreSQL + migrate + app + simulator
# → Console on http://127.0.0.1:4318/, OTLP on /v1/traces
# The simulator backfills 2h of workflows and keeps sending one every ~3s

npm run dev -- --no-simulate   # app only, send your own OTLP
```

**Production:** set `DATABASE_URL` (PostgreSQL 14+), optionally `INGEST_TOKEN` (bearer token for `/v1/traces` and `/api/*`), `PORT`, `RETENTION_DAYS`, `SETTLE_MS`, `EGRESS_ALLOWLIST` (comma-separated hosts that do not trigger data-egress findings).

```bash
npm run db:migrate
npm start
```

**Send traces:** point your OTLP exporter to `http://127.0.0.1:4318/v1/traces`, protocol `http/json` (not protobuf), with `authorization: Bearer <INGEST_TOKEN>` if you set one. The collector accepts multiple exporters (one per service); spans are stitched by trace/span links and correlation keys.

## Project structure

```
src/
  otlp.ts          OTLP/HTTP JSON decoding, GenAI/MCP semantic convention mapping
  collector.ts     Batched span ingest, stitching (trace_workflow, span_edges)
  analyzer.ts      Settle workflows (after settleMs idle), load, analyse, write findings
  rollup.ts        Minute rollups (delete+insert, so late spans & re-flagged spans are exact)
  analysis/
    graph.ts       Causal graph, critical path, inclusive cost, self time, attribution, dependency graph
    detect.ts      Anomaly detectors (7 kinds), per-span flags (critical, bottleneck, cause, taint_source, ...)
  queries.ts       Query helpers (overview, listWorkflows, workflowDetail, attributionFor)
  server.ts        HTTP server (/v1/traces, /api/*, SSE /api/stream, static UI from ui/)
  app.ts           Wires collector, analyzer, rollup and maintenance loops
  config.ts        Config from env vars
  db.ts            Pool, migrate, partition helpers
  pricing.ts       USD per million tokens (overridable via PRICING_JSON)

db/migrations/001_schema.sql   Partitioned tables, histogram functions, partition management
demo/simulate.ts               Multi-agent workload generator (7 scenarios, A2A + MCP)
scripts/dev.ts                 One-command dev mode (embedded pg + migrate + app + simulate)
ui/                            Causal flamegraph console (TBD, next commit)
```

## API

**POST /v1/traces** – OTLP/HTTP JSON collector (with `authorization: Bearer <token>` if `INGEST_TOKEN` is set)

**GET /api/overview?window=15m|1h|6h|24h|7d** – totals, time series, latency table, top models/agents, workflows summary, recent anomalies

**GET /api/workflows?window=6h&q=...&anomalous=1&sort=cost|duration|severity&limit=100** – workflow list

**GET /api/workflows/:workflowId** – full graph (spans, edges, anomalies, dependencies, bottlenecks)

**GET /api/workflows/:workflowId/attribution/:spanId** – causal attribution chain (origin → decisions → handoffs → effect)

**GET /api/stream** – SSE feed (`ingest` events every 2s, `settled` events when a workflow is analysed)

## Maintenance

- `npm run db:maintain` – ensures partitions for the next 3 days, drops expired ones (runs every hour in the app)
- Partitions are created ahead of data by `ensure_partitions(parent, from_day, to_day)`; the collector calls it on ingest
- Raw span partitions older than `RETENTION_DAYS` are dropped; rollup partitions kept 4× longer

## Tests

**Smoke test** (requires a running database; `npm run dev` starts one):

```bash
npm run dev              # terminal 1: embedded pg + app + simulator
npm test                 # terminal 2: submit one workflow, verify it settled and queried
```

The test sends one `rogue_loop` workflow from the simulator, waits for it to settle, and checks that anomalies were detected and the workflow is queryable.

## Development roadmap

- [x] OTLP collector, stitching, partitioned schema
- [x] Causal graph, critical path, attribution
- [x] 7 anomaly detectors, per-span flags
- [x] Minute rollups, latency histograms (quarter-octave buckets)
- [x] HTTP server, query API, SSE
- [x] Multi-agent simulator (3 agents, A2A + MCP, 7 scenarios)
- [x] Causal flamegraph UI (plain HTML/CSS/JS, IBM Plex, live SSE)
- [x] Smoke test (simulator → collector → analyzer → query)
- [ ] Deployment docs (Docker Compose, Fly.io, Railway)
- [ ] Anomaly coverage tests (one test per detector)

## License

MIT
