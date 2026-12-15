import { loadConfig } from './config.js';
import { createPool, maintain, migrate } from './db.js';

const cmd = process.argv[2];
const cfg = loadConfig();
const db = createPool(cfg.databaseUrl);
try {
  if (cmd === 'migrate') {
    const applied = await migrate(db);
    console.log(applied.length ? `applied ${applied.join(', ')}` : 'schema is up to date');
  } else if (cmd === 'maintain') {
    await migrate(db);
    const { dropped } = await maintain(db, cfg.retentionDays);
    console.log(`partitions ensured; ${dropped} expired partition(s) dropped`);
  } else {
    console.error('usage: cli.ts migrate | maintain');
    process.exitCode = 2;
  }
} finally {
  await db.end();
}
