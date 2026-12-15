// One-command dev mode: embedded PostgreSQL + migrate + app + simulator.
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';

const root = path.resolve(import.meta.dirname, '..');
const demoDir = path.join(root, '.demo');
await mkdir(demoDir, { recursive: true });

const tokenFile = path.join(demoDir, 'ingest-token.txt');
const token = existsSync(tokenFile) ? (await import('node:fs/promises')).readFile(tokenFile, 'utf8').then((s) => s.trim()) : randomBytes(24).toString('base64url');
await writeFile(tokenFile, await token);

let dbUrl = process.env.DATABASE_URL;
let stopPg: (() => Promise<void>) | undefined;
if (!dbUrl) {
  const { default: EmbeddedPostgres } = await import('embedded-postgres');
  const dataDir = path.join(demoDir, 'pg');
  const pg = new EmbeddedPostgres({
    databaseDir: dataDir,
    user: 'causeway',
    password: 'causeway',
    port: 54320,
    persistent: true,
    initdbFlags: ['--encoding=UTF8', '--locale=C'],
    onLog: () => {},
  });
  if (!existsSync(path.join(dataDir, 'PG_VERSION'))) await pg.initialise();
  await pg.start();
  await pg.createDatabase('causeway').catch(() => {});
  dbUrl = 'postgres://causeway:causeway@127.0.0.1:54320/causeway';
  stopPg = () => pg.stop();
  console.log('[dev] embedded PostgreSQL on :54320, data in .demo/pg/');
}

const env = {
  ...process.env,
  DATABASE_URL: dbUrl,
  INGEST_TOKEN: await token,
  PORT: '4318',
  HOST: '127.0.0.1',
  SETTLE_MS: '2000',
  RETENTION_DAYS: '7',
};
const tsx = path.join(root, 'node_modules', 'tsx', 'dist', 'cli.mjs');
const run = (script: string, args: string[] = []) =>
  spawn(process.execPath, [tsx, path.join(root, script), ...args], { cwd: root, env, stdio: 'inherit' });

const migrate = spawn(process.execPath, [tsx, path.join(root, 'src/cli.ts'), 'migrate'], { cwd: root, env, stdio: 'inherit' });
await new Promise<void>((res, rej) => migrate.on('exit', (c) => (c === 0 ? res() : rej(new Error(`migrate exited ${c}`)))));

const children = [run('src/index.ts')];
await new Promise((r) => setTimeout(r, 1500));
if (!process.argv.includes('--no-simulate')) children.push(run('demo/simulate.ts', ['--backfill', '2', '--every', '3000']));

console.log(`\n  Console:      http://127.0.0.1:4318/`);
console.log(`  OTLP:         http://127.0.0.1:4318/v1/traces`);
console.log(`  Ingest token: ${await token}\n`);

const shutdown = async () => {
  for (const c of children) c.kill();
  await stopPg?.();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
