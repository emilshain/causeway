// USD per million tokens [input, output]. Matched by longest prefix of the model id, so dated
// variants (gpt-4.1-2025-04-14) resolve to their family. Override with PRICING_JSON.
const DEFAULT_PRICES: Record<string, [number, number]> = {
  'gpt-4.1-nano': [0.1, 0.4],
  'gpt-4.1-mini': [0.4, 1.6],
  'gpt-4.1': [2, 8],
  'gpt-4o-mini': [0.15, 0.6],
  'gpt-4o': [2.5, 10],
  'o3': [2, 8],
  'o4-mini': [1.1, 4.4],
  'claude-opus-4': [15, 75],
  'claude-sonnet-4': [3, 15],
  'claude-haiku-4': [1, 5],
  'claude-3-5-haiku': [0.8, 4],
  'gemini-2.5-pro': [1.25, 10],
  'gemini-2.5-flash': [0.3, 2.5],
};

let prices = DEFAULT_PRICES;
if (process.env.PRICING_JSON) {
  try {
    prices = { ...DEFAULT_PRICES, ...JSON.parse(process.env.PRICING_JSON) };
  } catch {
    console.warn('[pricing] PRICING_JSON is not valid JSON; using defaults');
  }
}
const keys = () => Object.keys(prices).sort((a, b) => b.length - a.length);

export function priceFor(model: string, inputTokens: number, outputTokens: number): number {
  const id = model.toLowerCase().replace(/^.*\//, '');
  const key = keys().find((k) => id.startsWith(k));
  if (!key) return 0;
  const [i, o] = prices[key]!;
  return (inputTokens * i + outputTokens * o) / 1e6;
}
