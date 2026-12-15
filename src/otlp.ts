// OTLP/HTTP JSON decoding (opentelemetry-proto ExportTraceServiceRequest, JSON mapping) and
// normalisation of agent spans using the OpenTelemetry GenAI and MCP semantic conventions.
import { createHash } from 'node:crypto';
import { priceFor } from './pricing.js';

export type SpanCategory = 'llm' | 'agent' | 'handoff' | 'tool' | 'retrieval' | 'other';
export type AttrValue = string | number | boolean | null | AttrValue[] | { [k: string]: AttrValue };

export interface OtlpAnyValue {
  stringValue?: string;
  boolValue?: boolean;
  intValue?: string | number;
  doubleValue?: number;
  arrayValue?: { values?: OtlpAnyValue[] };
  kvlistValue?: { values?: OtlpKeyValue[] };
  bytesValue?: string;
}
export interface OtlpKeyValue { key: string; value?: OtlpAnyValue }
export interface OtlpSpan {
  traceId: string;
  spanId: string;
  parentSpanId?: string;
  name: string;
  kind?: number | string;
  startTimeUnixNano: string | number;
  endTimeUnixNano: string | number;
  attributes?: OtlpKeyValue[];
  events?: { timeUnixNano?: string | number; name: string; attributes?: OtlpKeyValue[] }[];
  links?: { traceId: string; spanId: string; attributes?: OtlpKeyValue[] }[];
  status?: { code?: number | string; message?: string };
}
export interface OtlpTraceRequest {
  resourceSpans?: {
    resource?: { attributes?: OtlpKeyValue[] };
    scopeSpans?: { scope?: { name?: string }; spans?: OtlpSpan[] }[];
  }[];
}

export interface SpanLink { traceId: string; spanId: string; attributes: Record<string, AttrValue> }

export interface NormalizedSpan {
  traceId: string;
  spanId: string;
  parentSpanId: string | null;
  name: string;
  kind: SpanCategory;
  otelKind: number;
  service: string;
  agent: string | null;
  model: string | null;
  tool: string | null;
  mcpServer: string | null;
  startMs: number;
  endMs: number;
  durationMs: number;
  status: number;
  statusMessage: string | null;
  inputTokens: number;
  outputTokens: number;
  costUsd: number;
  promptHash: string | null;
  promptExcerpt: string | null;
  argsHash: string | null;
  sensitivity: string | null;
  egress: boolean;
  destination: string | null;
  /** `<side>:<key>`; joins the two halves of an A2A or MCP hop whose context was not propagated. */
  correlation: { key: string; side: 'client' | 'server' } | null;
  attributes: Record<string, AttrValue>;
  events: { timeMs: number; name: string; attributes: Record<string, AttrValue> }[];
  links: SpanLink[];
}

const HEX32 = /^[0-9a-f]{32}$/;
const HEX16 = /^[0-9a-f]{16}$/;
const SPAN_KINDS: Record<string, number> = {
  SPAN_KIND_UNSPECIFIED: 0, SPAN_KIND_INTERNAL: 1, SPAN_KIND_SERVER: 2, SPAN_KIND_CLIENT: 3, SPAN_KIND_PRODUCER: 4, SPAN_KIND_CONSUMER: 5,
};
const STATUS: Record<string, number> = { STATUS_CODE_UNSET: 0, STATUS_CODE_OK: 1, STATUS_CODE_ERROR: 2 };

export class OtlpError extends Error {}

/** OTLP JSON encodes ids as hex; some exporters send base64 (the protobuf bytes mapping). Accept both. */
export function normId(id: unknown, len: 16 | 32): string | null {
  if (typeof id !== 'string' || !id) return null;
  const lower = id.toLowerCase();
  if ((len === 32 ? HEX32 : HEX16).test(lower)) return /^0+$/.test(lower) ? null : lower;
  try {
    const hex = Buffer.from(id, 'base64').toString('hex');
    if (hex.length === len && !/^0+$/.test(hex)) return hex;
  } catch {}
  return null;
}

export function anyValue(v: OtlpAnyValue | undefined): AttrValue {
  if (!v) return null;
  if (v.stringValue !== undefined) return v.stringValue;
  if (v.boolValue !== undefined) return v.boolValue;
  if (v.intValue !== undefined) return Number(v.intValue);
  if (v.doubleValue !== undefined) return Number(v.doubleValue);
  if (v.arrayValue) return (v.arrayValue.values ?? []).map(anyValue);
  if (v.kvlistValue) return attrs(v.kvlistValue.values);
  if (v.bytesValue !== undefined) return v.bytesValue;
  return null;
}

export function attrs(kvs: OtlpKeyValue[] | undefined): Record<string, AttrValue> {
  const out: Record<string, AttrValue> = {};
  for (const kv of kvs ?? []) if (kv && typeof kv.key === 'string') out[kv.key] = anyValue(kv.value);
  return out;
}

const nanoToMs = (n: string | number): number => {
  if (typeof n === 'number') return n / 1e6;
  if (typeof n !== 'string' || !/^\d+$/.test(n)) return NaN;
  // Keep precision: split off the last 6 digits instead of parsing a 19-digit number as a double.
  return n.length <= 6 ? Number(n) / 1e6 : Number(n.slice(0, -6)) + Number(n.slice(-6)) / 1e6;
};

const str = (v: AttrValue | undefined): string | null => (v === undefined || v === null || v === '' ? null : String(v));
const num = (v: AttrValue | undefined): number => {
  const n = typeof v === 'number' ? v : typeof v === 'string' ? Number(v) : NaN;
  return Number.isFinite(n) && n > 0 ? n : 0;
};
const first = (a: Record<string, AttrValue>, ...keys: string[]) => {
  for (const k of keys) if (a[k] !== undefined && a[k] !== null && a[k] !== '') return a[k];
  return undefined;
};
const sha = (s: string) => createHash('sha256').update(s).digest('hex').slice(0, 16);

const EGRESS_TOOL = /(^|[._-])(http|fetch|webhook|post|email|mail|send|upload|slack|sms|publish|notify)([._-]|$)/i;

export function classify(name: string, a: Record<string, AttrValue>, otelKind: number): SpanCategory {
  const op = str(first(a, 'gen_ai.operation.name'));
  if (op === 'chat' || op === 'text_completion' || op === 'generate_content' || op === 'embeddings') return 'llm';
  if (op === 'execute_tool' || a['mcp.method.name'] === 'tools/call') return 'tool';
  if (op === 'create_agent' || op === 'invoke_agent') {
    // invoke_agent as a CLIENT span is the caller's side of a hand-off to another agent.
    return otelKind === 3 ? 'handoff' : 'agent';
  }
  if (a['a2a.task.id'] !== undefined || a['a2a.method'] !== undefined) return otelKind === 2 ? 'agent' : 'handoff';
  if (a['gen_ai.request.model'] !== undefined || a['gen_ai.usage.input_tokens'] !== undefined) return 'llm';
  if (a['gen_ai.tool.name'] !== undefined || a['mcp.method.name'] !== undefined) return 'tool';
  if (op === 'retrieval' || (a['db.system'] !== undefined && a['gen_ai.data_source.id'] !== undefined)) return 'retrieval';
  if (a['gen_ai.agent.name'] !== undefined && /agent/i.test(name)) return 'agent';
  return 'other';
}

export function normalizeSpan(s: OtlpSpan, resource: Record<string, AttrValue>): NormalizedSpan {
  const traceId = normId(s.traceId, 32);
  const spanId = normId(s.spanId, 16);
  if (!traceId || !spanId) throw new OtlpError(`span "${s?.name}" has an invalid traceId or spanId`);
  const startMs = nanoToMs(s.startTimeUnixNano);
  const endMs0 = nanoToMs(s.endTimeUnixNano);
  if (!Number.isFinite(startMs)) throw new OtlpError(`span ${spanId} has an invalid startTimeUnixNano`);
  const endMs = Number.isFinite(endMs0) && endMs0 >= startMs ? endMs0 : startMs;
  const a = attrs(s.attributes);
  const otelKind = typeof s.kind === 'string' ? (SPAN_KINDS[s.kind] ?? 0) : Number(s.kind ?? 0);
  const kind = classify(String(s.name ?? ''), a, otelKind);
  const service = str(resource['service.name']) ?? '';

  const model = str(first(a, 'gen_ai.response.model', 'gen_ai.request.model'));
  const inputTokens = num(first(a, 'gen_ai.usage.input_tokens', 'gen_ai.usage.prompt_tokens', 'llm.usage.prompt_tokens'));
  const outputTokens = num(first(a, 'gen_ai.usage.output_tokens', 'gen_ai.usage.completion_tokens', 'llm.usage.completion_tokens'));
  const explicitCost = num(first(a, 'gen_ai.usage.cost', 'causeway.cost_usd'));
  const costUsd = explicitCost || (kind === 'llm' && model ? priceFor(model, inputTokens, outputTokens) : 0);

  // The prompt itself is optional (opt-in content capture); a hash is enough to spot repeats.
  const promptRaw = first(a, 'gen_ai.input.messages', 'gen_ai.prompt', 'causeway.prompt');
  const promptText = promptRaw === undefined ? null : typeof promptRaw === 'string' ? promptRaw : JSON.stringify(promptRaw);
  const promptHash = str(a['causeway.prompt.hash']) ?? (promptText ? sha(promptText) : null);
  const promptExcerpt = promptText ? promptText.replace(/\s+/g, ' ').slice(0, 280) : null;

  const tool = kind === 'tool' ? str(first(a, 'gen_ai.tool.name', 'mcp.tool.name')) ?? String(s.name).replace(/^(execute_tool|tools\/call)\s+/, '') : null;
  const argsRaw = first(a, 'gen_ai.tool.call.arguments', 'mcp.tool.arguments', 'causeway.tool.args');
  const argsHash = str(a['causeway.args.hash']) ?? (argsRaw !== undefined ? sha(typeof argsRaw === 'string' ? argsRaw : JSON.stringify(argsRaw)) : null);

  const destination = str(first(a, 'server.address', 'url.full', 'causeway.destination'));
  let destHost = destination;
  try { if (destination && destination.includes('://')) destHost = new URL(destination).hostname; } catch {}
  const egressAttr = a['causeway.egress'];
  const egress = kind === 'tool' && (egressAttr === true || egressAttr === 'true' || (egressAttr === undefined && !!tool && EGRESS_TOOL.test(tool)));

  const taskId = str(first(a, 'a2a.task.id'));
  const mcpReq = str(first(a, 'mcp.request.id', 'jsonrpc.request.id'));
  const mcpSession = str(first(a, 'mcp.session.id'));
  let correlation: NormalizedSpan['correlation'] = null;
  if (taskId) correlation = { key: `a2a:${taskId}`, side: otelKind === 2 || kind === 'agent' ? 'server' : 'client' };
  else if (mcpReq && mcpSession) correlation = { key: `mcp:${mcpSession}:${mcpReq}`, side: otelKind === 2 ? 'server' : 'client' };

  const statusCode = typeof s.status?.code === 'string' ? (STATUS[s.status.code] ?? 0) : Number(s.status?.code ?? 0);

  return {
    traceId,
    spanId,
    parentSpanId: normId(s.parentSpanId, 16),
    name: String(s.name ?? '').slice(0, 512),
    kind,
    otelKind,
    service,
    agent: str(first(a, 'gen_ai.agent.name', 'a2a.agent.name')) ?? (kind === 'agent' ? service || null : null),
    model,
    tool,
    mcpServer: str(first(a, 'mcp.server.name', 'gen_ai.tool.server', 'server.name')),
    startMs,
    endMs,
    durationMs: endMs - startMs,
    status: statusCode === 2 || a['error.type'] !== undefined ? 2 : statusCode,
    statusMessage: s.status?.message || str(a['error.type']),
    inputTokens,
    outputTokens,
    costUsd,
    promptHash,
    promptExcerpt,
    argsHash,
    sensitivity: str(first(a, 'causeway.data.sensitivity', 'data.classification')),
    egress,
    destination: destHost,
    correlation,
    attributes: a,
    events: (s.events ?? []).map((e) => ({ timeMs: nanoToMs(e.timeUnixNano ?? s.startTimeUnixNano), name: String(e.name), attributes: attrs(e.attributes) })),
    links: (s.links ?? [])
      .map((l) => ({ traceId: normId(l.traceId, 32), spanId: normId(l.spanId, 16), attributes: attrs(l.attributes) }))
      .filter((l): l is SpanLink => !!l.traceId && !!l.spanId),
  };
}

export function decodeRequest(body: unknown): NormalizedSpan[] {
  if (!body || typeof body !== 'object' || !Array.isArray((body as OtlpTraceRequest).resourceSpans)) {
    throw new OtlpError('expected an OTLP ExportTraceServiceRequest with resourceSpans');
  }
  const out: NormalizedSpan[] = [];
  for (const rs of (body as OtlpTraceRequest).resourceSpans!) {
    const resource = attrs(rs?.resource?.attributes);
    for (const ss of rs?.scopeSpans ?? []) for (const sp of ss?.spans ?? []) out.push(normalizeSpan(sp, resource));
  }
  return out;
}
