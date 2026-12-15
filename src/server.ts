import { createReadStream } from 'node:fs';
import { stat } from 'node:fs/promises';
import http from 'node:http';
import path from 'node:path';
import { gunzipSync } from 'node:zlib';
import { timingSafeEqual } from 'node:crypto';
import type { Analyzer } from './analyzer.js';
import type { Collector } from './collector.js';
import type { Config } from './config.js';
import type { Db } from './db.js';
import { decodeRequest, OtlpError } from './otlp.js';
import { attributionFor, listWorkflows, overview, windowMinutes, workflowDetail } from './queries.js';

const UI_DIR = path.resolve(import.meta.dirname, '..', 'ui');
const MAX_BODY = 16 * 1024 * 1024;
const MIME: Record<string, string> = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.svg': 'image/svg+xml' };

class HttpError extends Error {
  constructor(public status: number, message: string) { super(message); }
}

const json = (res: http.ServerResponse, status: number, body: unknown) => {
  const data = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(data), 'cache-control': 'no-store' });
  res.end(data);
};

async function readBody(req: http.IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const c of req) {
    size += (c as Buffer).length;
    if (size > MAX_BODY) throw new HttpError(413, 'request body over 16 MB');
    chunks.push(c as Buffer);
  }
  const raw = Buffer.concat(chunks);
  if (req.headers['content-encoding'] === 'gzip') {
    try { return gunzipSync(raw, { maxOutputLength: MAX_BODY * 4 }); } catch { throw new HttpError(400, 'invalid gzip body'); }
  }
  return raw;
}

export function createServer(cfg: Config, db: Db, collector: Collector, analyzer: Analyzer) {
  const sse = new Set<http.ServerResponse>();
  const broadcast = (event: string, data: unknown) => {
    const msg = `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
    for (const res of sse) res.write(msg);
  };
  analyzer.on('settled', (e) => broadcast('settled', e));
  let pendingSpans = 0;
  collector.on('batch', (e: { spans: number }) => { pendingSpans += e.spans; });
  const tick = setInterval(() => {
    broadcast('ingest', { spans: pendingSpans, stats: collector.stats });
    pendingSpans = 0;
    for (const res of sse) res.write(': keepalive\n\n');
  }, 2000);

  const authorized = (req: http.IncomingMessage) => {
    if (!cfg.ingestToken) return true;
    const got = Buffer.from(String(req.headers.authorization ?? ''));
    const want = Buffer.from(`Bearer ${cfg.ingestToken}`);
    return got.length === want.length && timingSafeEqual(got, want);
  };

  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://local');
    const p = url.pathname;
    try {
      if (p === '/healthz') return json(res, 200, { ok: true, collector: collector.stats });

      if (p === '/v1/traces') {
        if (req.method !== 'POST') throw new HttpError(405, 'POST OTLP/HTTP JSON to /v1/traces');
        if (!authorized(req)) throw new HttpError(401, 'missing or wrong bearer token');
        const type = String(req.headers['content-type'] ?? '');
        if (type.includes('protobuf')) throw new HttpError(415, 'this collector accepts OTLP/HTTP JSON; set OTEL_EXPORTER_OTLP_TRACES_PROTOCOL=http/json');
        if (collector.queueFull) {
          res.setHeader('retry-after', '2');
          throw new HttpError(503, 'collector queue is full');
        }
        let body: unknown;
        try { body = JSON.parse((await readBody(req)).toString('utf8')); } catch (e) { if (e instanceof HttpError) throw e; throw new HttpError(400, 'body is not valid JSON'); }
        const spans = decodeRequest(body);
        const r = collector.submit(spans);
        // OTLP partial success: the request is accepted, rejected spans are counted and explained.
        return json(res, 200, r.rejected ? { partialSuccess: { rejectedSpans: String(r.rejected), errorMessage: r.reasons.join('; ') } } : {});
      }

      if (p.startsWith('/api/')) {
        if (!authorized(req)) throw new HttpError(401, 'missing or wrong bearer token');
        if (p === '/api/stream') {
          res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-store', connection: 'keep-alive' });
          res.write('retry: 3000\n\n');
          sse.add(res);
          req.on('close', () => sse.delete(res));
          return;
        }
        if (req.method !== 'GET') throw new HttpError(405, 'GET only');
        const windowMin = windowMinutes(url.searchParams.get('window'));
        if (p === '/api/overview') return json(res, 200, await overview(db, windowMin));
        if (p === '/api/workflows') {
          return json(res, 200, await listWorkflows(db, {
            windowMin,
            q: url.searchParams.get('q')?.slice(0, 100) || undefined,
            anomalous: url.searchParams.get('anomalous') === '1',
            sort: url.searchParams.get('sort') ?? undefined,
            limit: Number(url.searchParams.get('limit') ?? 100) || 100,
          }));
        }
        const m = p.match(/^\/api\/workflows\/([0-9a-f]{32})(?:\/attribution\/([0-9a-f]{16}))?$/);
        if (m) {
          const body = m[2] ? await attributionFor(db, m[1]!, m[2]) : await workflowDetail(db, m[1]!);
          if (!body) throw new HttpError(404, m[2] ? 'no such span in this workflow' : 'no such workflow');
          return json(res, 200, body);
        }
        throw new HttpError(404, 'no such endpoint');
      }

      if (req.method !== 'GET' && req.method !== 'HEAD') throw new HttpError(405, 'method not allowed');
      const rel = p === '/' ? 'index.html' : decodeURIComponent(p).replace(/^\/+/, '');
      const file = path.resolve(UI_DIR, rel);
      if (!file.startsWith(UI_DIR + path.sep)) throw new HttpError(404, 'not found');
      const st = await stat(file).catch(() => null);
      if (!st?.isFile()) throw new HttpError(404, 'not found');
      res.writeHead(200, { 'content-type': MIME[path.extname(file)] ?? 'application/octet-stream', 'content-length': st.size, 'cache-control': 'no-cache' });
      if (req.method === 'HEAD') return res.end();
      createReadStream(file).pipe(res);
    } catch (err) {
      const status = err instanceof HttpError ? err.status : err instanceof OtlpError ? 400 : 500;
      if (status === 500) console.error('[http]', req.method, p, err);
      if (!res.headersSent) json(res, status, { error: status === 500 ? 'internal error' : (err as Error).message });
      else res.end();
    }
  });
  server.on('close', () => { clearInterval(tick); for (const r of sse) r.end(); });
  return server;
}
