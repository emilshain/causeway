export interface Config {
  port: number;
  host: string;
  databaseUrl: string;
  /** Raw span partitions older than this are dropped. */
  retentionDays: number;
  /** A workflow with no new span for this long is analysed. */
  settleMs: number;
  /** Optional bearer token required on the OTLP and API endpoints. */
  ingestToken?: string;
  /** Hosts that egress tools may call without raising a data-egress anomaly. */
  egressAllowlist: string[];
}

export function loadConfig(env = process.env): Config {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) throw new Error('DATABASE_URL is required (npm run dev starts an embedded PostgreSQL for you)');
  return {
    port: Number(env.PORT ?? 4318),
    host: env.HOST ?? '127.0.0.1',
    databaseUrl,
    retentionDays: Number(env.RETENTION_DAYS ?? 14),
    settleMs: Number(env.SETTLE_MS ?? 3000),
    ingestToken: env.INGEST_TOKEN || undefined,
    egressAllowlist: (env.EGRESS_ALLOWLIST ?? 'api.internal.example,search.internal.example')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean),
  };
}
