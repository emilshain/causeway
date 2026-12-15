import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import pg from 'pg';

// Bigint counters come back as numbers; workflow token totals stay far below 2^53.
pg.types.setTypeParser(20, (v) => Number(v));

export type Db = pg.Pool;

export function createPool(databaseUrl: string): Db {
  const pool = new pg.Pool({ connectionString: databaseUrl, max: 10, options: '-c timezone=UTC' });
  pool.on('error', (err) => console.error('[db] idle client error', err.message));
  return pool;
}

const migrationsDir = path.resolve(import.meta.dirname, '..', 'db', 'migrations');

export async function migrate(db: Db): Promise<string[]> {
  await db.query('create table if not exists schema_migrations (version text primary key, applied_at timestamptz not null default now())');
  const done = new Set((await db.query<{ version: string }>('select version from schema_migrations')).rows.map((r) => r.version));
  const files = (await readdir(migrationsDir)).filter((f) => f.endsWith('.sql')).sort();
  const applied: string[] = [];
  for (const file of files) {
    if (done.has(file)) continue;
    const sql = await readFile(path.join(migrationsDir, file), 'utf8');
    const client = await db.connect();
    try {
      await client.query('begin');
      await client.query(sql);
      await client.query('insert into schema_migrations (version) values ($1)', [file]);
      await client.query('commit');
      applied.push(file);
    } catch (err) {
      await client.query('rollback');
      throw new Error(`migration ${file} failed: ${(err as Error).message}`);
    } finally {
      client.release();
    }
  }
  return applied;
}

const dayMs = 86_400_000;
const isoDay = (t: number) => new Date(t).toISOString().slice(0, 10);

/** Creates daily partitions for every day in [fromMs, toMs]. Cached per process. */
export class PartitionKeeper {
  private known = new Set<string>();
  constructor(private db: Db) {}

  async ensure(fromMs: number, toMs: number): Promise<void> {
    const missing: string[] = [];
    for (let t = Math.floor(fromMs / dayMs) * dayMs; t <= toMs; t += dayMs) {
      const d = isoDay(t);
      if (!this.known.has(d)) missing.push(d);
    }
    if (!missing.length) return;
    const from = missing[0]!;
    const to = missing[missing.length - 1]!;
    await this.db.query(`select ensure_partitions('spans', $1::date, $2::date), ensure_partitions('rollup_minute', $1::date, $2::date)`, [from, to]);
    for (const d of missing) this.known.add(d);
  }
}

export async function maintain(db: Db, retentionDays: number): Promise<{ dropped: number }> {
  await db.query(`select ensure_partitions('spans', current_date - 1, current_date + 3), ensure_partitions('rollup_minute', current_date - 1, current_date + 3)`);
  const r = await db.query<{ a: number; b: number }>(
    `select drop_partitions_before('spans', current_date - $1::int) a, drop_partitions_before('rollup_minute', current_date - ($1::int * 4)) b`,
    [retentionDays],
  );
  return { dropped: (r.rows[0]?.a ?? 0) + (r.rows[0]?.b ?? 0) };
}
