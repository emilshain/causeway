// Smoke test: submit one workflow from the simulator to an in-memory app, let it settle, query it.
import { strict as assert } from 'node:assert';
import { after, before, test } from 'node:test';
import { startApp } from '../src/app.js';
import type { Config } from '../src/config.js';
import { generateWorkflow, send } from '../demo/simulate.js';

const cfg: Config = {
  port: 0,
  host: '127.0.0.1',
  databaseUrl: process.env.DATABASE_URL ?? '',
  retentionDays: 7,
  settleMs: 500,
  egressAllowlist: [],
};
if (!cfg.databaseUrl) {
  console.warn('[test] DATABASE_URL not set; run `npm run dev` in another terminal, then `npm test`');
  process.exit(0);
}

let app: Awaited<ReturnType<typeof startApp>>;
let url: string;

before(async () => {
  app = await startApp(cfg);
  const addr = app.server.address();
  if (!addr || typeof addr === 'string') throw new Error('server not bound');
  url = `http://127.0.0.1:${addr.port}/v1/traces`;
});

after(async () => {
  await app.stop();
});

test('simulate → ingest → settle → query', async () => {
  const g = generateWorkflow('rogue_loop', { startMs: Date.now() });
  await new Promise((r) => setTimeout(r, Math.min(g.durationMs, 3000)));
  await send(url, g.requests);
  await app.collector.flush();
  assert.equal(app.collector.stats.rejected, 0, 'no spans rejected');
  assert.ok(app.collector.stats.accepted >= g.requests.reduce((n, r) => n + (r.resourceSpans?.[0]?.scopeSpans?.[0]?.spans?.length ?? 0), 0), 'all spans accepted');
  await new Promise((r) => setTimeout(r, cfg.settleMs + 500));
  await app.analyzer.tick();
  await app.rollup();
  const r = await fetch(`http://127.0.0.1:${(app.server.address() as { port: number }).port}/api/workflows?window=1h&limit=1`);
  assert.ok(r.ok, 'query ok');
  const list = await r.json();
  assert.ok(Array.isArray(list) && list.length > 0, 'workflow found');
  const wf = list[0];
  assert.equal(wf.workflow_id, g.traceId, 'workflow id matches the root trace');
  assert.ok(wf.anomaly_count > 0, 'anomalies detected');
  assert.ok((wf.anomaly_kinds ?? []).includes('rogue_loop'), 'rogue_loop detected');
  const r2 = await fetch(`http://127.0.0.1:${(app.server.address() as { port: number }).port}/api/workflows/${wf.workflow_id}`);
  const detail = await r2.json();
  assert.ok(detail.spans.length > 0, 'spans loaded');
  assert.ok(detail.anomalies.length > 0, 'anomalies in detail');
});
