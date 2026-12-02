// Per-chunk overhead of Papaya streaming capture (TypeScript), real SDK streams, in-memory fetch.
// Same method as bench_py.py: N-chunk stream served from memory, plain vs wrapped client,
// alternating paired runs, per-chunk difference, median + bootstrap 95% CI.
import OpenAI from "openai";
import Anthropic from "@anthropic-ai/sdk";
import { readFileSync } from "node:fs";
import { Papaya } from "../../papaya-ai/src/index.ts";

const version = (name: string): string => JSON.parse(readFileSync(new URL(`./node_modules/${name}/package.json`, import.meta.url), "utf8")).version;

// [chunks, runs]: the 100k row checks that per-chunk cost stays flat on very long streams.
const SIZES: Array<[number, number]> = [[2000, Number(process.argv[2] ?? 40)], [100_000, 10]];
const enc = new TextEncoder();
const openaiBody = (N: number) => enc.encode([
  ...Array.from({ length: N }, (_, i) => ({ id: "c", object: "chat.completion.chunk", created: 0, model: "gpt-x", choices: [{ index: 0, delta: { content: `tok${i} ` }, finish_reason: null }] })),
  { id: "c", object: "chat.completion.chunk", created: 0, model: "gpt-x", choices: [{ index: 0, delta: {}, finish_reason: "stop" }] },
  { id: "c", object: "chat.completion.chunk", created: 0, model: "gpt-x", choices: [], usage: { prompt_tokens: 10, completion_tokens: N, total_tokens: N + 10 } },
].map(c => `data: ${JSON.stringify(c)}\n\n`).join("") + "data: [DONE]\n\n");
const anthropicBody = (N: number) => enc.encode([
  { type: "message_start", message: { id: "m", type: "message", role: "assistant", model: "claude-x", content: [], stop_reason: null, usage: { input_tokens: 10, output_tokens: 1 } } },
  { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } },
  ...Array.from({ length: N }, (_, i) => ({ type: "content_block_delta", index: 0, delta: { type: "text_delta", text: `tok${i} ` } })),
  { type: "content_block_stop", index: 0 }, { type: "message_delta", delta: { stop_reason: "end_turn" }, usage: { output_tokens: N } }, { type: "message_stop" },
].map(e => `event: ${e.type}\ndata: ${JSON.stringify(e)}\n\n`).join(""));
const serve = (body: Uint8Array) => (async () => new Response(new ReadableStream({
  start(controller) { for (let i = 0; i < body.length; i += 4096) controller.enqueue(body.subarray(i, i + 4096)); controller.close(); },
}), { status: 200, headers: { "content-type": "text/event-stream" } })) as typeof fetch;

const realFetch = globalThis.fetch;
globalThis.fetch = (async () => new Response("{\"accepted\":1,\"rejected\":0}", { status: 202, headers: { "content-type": "application/json" } })) as typeof fetch;
const papaya = Papaya.init({ apiKey: "papaya-bench", endpoint: "https://papaya.example/api/v1/ingest/traces", capture: "full" });
const subjects = (N: number): Record<string, [any, any, (client: any) => Promise<AsyncIterable<unknown>>]> => {
  const rawOpenAI = new OpenAI({ apiKey: "sk-test", baseURL: "http://bench/v1", fetch: serve(openaiBody(N)), maxRetries: 0 });
  const rawAnthropic = new Anthropic({ apiKey: "sk-test", baseURL: "http://bench", fetch: serve(anthropicBody(N)), maxRetries: 0 });
  return {
    "openai chat.completions (stream: true)": [rawOpenAI, papaya.openai(rawOpenAI), c => c.chat.completions.create({ model: "gpt-x", messages: [{ role: "user", content: "hi" }], stream: true })],
    "anthropic messages (stream: true)": [rawAnthropic, papaya.anthropic(rawAnthropic), c => c.messages.create({ model: "claude-x", max_tokens: N, messages: [{ role: "user", content: "hi" }], stream: true })],
  };
};
const timed = async (client: any, call: (client: any) => Promise<AsyncIterable<unknown>>) => {
  const start = performance.now(); let count = 0;
  for await (const _ of await call(client)) count++;
  return [performance.now() - start, count] as const;
};
const median = (values: number[]) => { const s = [...values].sort((a, b) => a - b), m = s.length >> 1; return s.length % 2 ? s[m]! : (s[m - 1]! + s[m]!) / 2; };
let seed = 7; const random = () => (seed = (seed * 1103515245 + 12345) % 2 ** 31) / 2 ** 31;
const bootstrap = (values: number[], rounds = 10000) => {
  const medians = Array.from({ length: rounds }, () => median(values.map(() => values[Math.floor(random() * values.length)]!))).sort((a, b) => a - b);
  return [medians[Math.floor(0.025 * rounds)]!, medians[Math.floor(0.975 * rounds)]!];
};
const round = (value: number) => Math.round(value * 1000) / 1000;
const results: Record<string, unknown> = {};
for (const [N, RUNS] of SIZES) for (const [name, [plain, wrapped, call]] of Object.entries(subjects(N))) {
  for (let i = 0; i < 3; i++) { await timed(plain, call); await timed(wrapped, call); }
  await papaya.flush();
  const deltas: number[] = [], plainPerChunk: number[] = []; let chunks = 0;
  for (let run = 0; run < RUNS; run++) {
    const order: Array<[any, "plain" | "wrapped"]> = run % 2 ? [[wrapped, "wrapped"], [plain, "plain"]] : [[plain, "plain"], [wrapped, "wrapped"]];
    const measured: Record<string, number> = {};
    for (const [client, label] of order) { const [ms, count] = await timed(client, call); measured[label] = ms; chunks = count; }
    deltas.push((measured.wrapped! - measured.plain!) / chunks * 1000);
    plainPerChunk.push(measured.plain! / chunks * 1000);
    if (run % 10 === 9) await papaya.flush();
  }
  const [low, high] = bootstrap(deltas);
  results[`${name}, ${N} chunks`] = {
    chunks, runs: RUNS,
    plain_us_per_chunk_median: round(median(plainPerChunk)),
    overhead_us_per_chunk_median: round(median(deltas)),
    overhead_us_per_chunk_ci95: [round(low!), round(high!)],
    overhead_pct_of_sdk_cost: Math.round(10000 * median(deltas) / median(plainPerChunk)) / 100,
  };
}
await papaya.flush();
globalThis.fetch = realFetch;
console.log(JSON.stringify({ node: process.version, openai: version("openai"), anthropic: version("@anthropic-ai/sdk"), results }, null, 2));
