import { Analyzer } from './analyzer.js';
import { Collector } from './collector.js';
import type { Config } from './config.js';
import { createPool, maintain, migrate } from './db.js';
import { rollupMinutes } from './rollup.js';
import { createServer } from './server.js';

/** Wires the collector, analyser, rollup and maintenance loops and the HTTP server together. */
export async function startApp(cfg: Config) {
  const db = createPool(cfg.databaseUrl);
  await migrate(db);
  await maintain(db, cfg.retentionDays);

  const collector = new Collector(db, cfg.retentionDays);
  const analyzer = new Analyzer(db, cfg.settleMs, cfg.egressAllowlist);

  // Settled workflows re-flag spans, so their minutes are rolled up again.
  analyzer.on('settled', (e: { minutes: number[] }) => { for (const m of e.minutes) collector.dirtyMinutes.add(m); });
  let rolling = false;
  const rollup = async () => {
    if (rolling || !collector.dirtyMinutes.size) return;
    rolling = true;
    const minutes = [...collector.dirtyMinutes];
    collector.dirtyMinutes.clear();
    try {
      for (let i = 0; i < minutes.length; i += 120) await rollupMinutes(db, minutes.slice(i, i + 120));
    } catch (err) {
      for (const m of minutes) collector.dirtyMinutes.add(m);
      console.error('[rollup]', (err as Error).message);
    } finally {
      rolling = false;
    }
  };
  // Rollups run ahead of analysis so latency baselines include the newest minutes.
  const rollupTimer = setInterval(() => void rollup(), 2000);
  const maintainTimer = setInterval(() => void maintain(db, cfg.retentionDays).catch((e) => console.error('[maintain]', e.message)), 3_600_000);
  analyzer.start(1000);

  const server = createServer(cfg, db, collector, analyzer);
  await new Promise<void>((resolve) => server.listen(cfg.port, cfg.host, resolve));

  const stop = async () => {
    clearInterval(rollupTimer);
    clearInterval(maintainTimer);
    analyzer.stop();
    await collector.flush();
    await new Promise((r) => server.close(r));
    server.closeAllConnections?.();
    await db.end();
  };
  return { db, collector, analyzer, server, stop, rollup };
}
