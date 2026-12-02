// Premise check for @papaya-ai/tracing 0.1.5 (TS): streamed calls on every wrapped path. Local mock server, no network.
import { createServer } from "node:http";
import { gunzipSync } from "node:zlib";
import { Papaya } from "../../papaya-ai/src/index.ts";
import { PapayaCallbackHandler } from "../../papaya-ai/src/langchain.ts";
import OpenAI from "openai";
import Anthropic from "@anthropic-ai/sdk";
import { GoogleGenAI } from "@google/genai";
import { BedrockRuntimeClient, ConverseStreamCommand } from "@aws-sdk/client-bedrock-runtime";
import { EventStreamCodec } from "@smithy/core/event-streams";
import { toUtf8, fromUtf8 } from "@smithy/core/serde";
import { streamText } from "ai";
import { NodeHttpHandler } from "@smithy/node-http-handler";
import { MockLanguageModelV4, convertArrayToReadableStream } from "ai/test";

const sse = (evs: unknown[], named = false) => evs.map((e: any) => (named ? `event: ${e.type}\n` : "") + `data: ${JSON.stringify(e)}\n\n`).join("");
const codec = new EventStreamCodec(toUtf8, fromUtf8);
const frame = (type: string, body: unknown) => Buffer.from(codec.encode({ headers: { ":event-type": { type: "string", value: type }, ":message-type": { type: "string", value: "event" }, ":content-type": { type: "string", value: "application/json" } }, body: fromUtf8(JSON.stringify(body)) }));
const routes: Array<[string, string, Buffer | string]> = [];
const server = createServer((req, res) => { let b = ""; req.on("data", c => b += c); req.on("end", () => {
  const r = routes.find(([k]) => req.url!.includes(k)); if (!r) { res.writeHead(404); res.end(); return; }
  res.writeHead(200, { "content-type": r[1] }); res.end(r[2]); }); });
await new Promise<void>(r => server.listen(0, "127.0.0.1", r));
const base = `http://127.0.0.1:${(server.address() as any).port}`;

routes.push(["/chat/completions", "text/event-stream", sse([
  { id: "c", object: "chat.completion.chunk", created: 0, model: "gpt-x", choices: [{ index: 0, delta: { role: "assistant", content: "Hel" }, finish_reason: null }] },
  { id: "c", object: "chat.completion.chunk", created: 0, model: "gpt-x", choices: [{ index: 0, delta: { content: "lo" }, finish_reason: "stop" }] },
  { id: "c", object: "chat.completion.chunk", created: 0, model: "gpt-x", choices: [], usage: { prompt_tokens: 11, completion_tokens: 2, total_tokens: 13 } }]) + "data: [DONE]\n\n"]);
const resp = { id: "resp_1", object: "response", created_at: 0, model: "gpt-x", status: "completed", output: [{ type: "message", id: "m", role: "assistant", status: "completed", content: [{ type: "output_text", text: "Hello", annotations: [] }] }], usage: { input_tokens: 4, output_tokens: 1, total_tokens: 5 } };
const msgItem = { type: "message", id: "m", role: "assistant", status: "in_progress", content: [] as any[] };
routes.push(["/responses", "text/event-stream", sse([{ type: "response.created", sequence_number: 0, response: { ...resp, status: "in_progress", output: [] } },
  { type: "response.output_item.added", sequence_number: 1, output_index: 0, item: msgItem },
  { type: "response.content_part.added", sequence_number: 2, item_id: "m", output_index: 0, content_index: 0, part: { type: "output_text", text: "", annotations: [] } },
  { type: "response.output_text.delta", sequence_number: 3, item_id: "m", output_index: 0, content_index: 0, delta: "Hello" },
  { type: "response.output_text.done", sequence_number: 4, item_id: "m", output_index: 0, content_index: 0, text: "Hello" },
  { type: "response.content_part.done", sequence_number: 5, item_id: "m", output_index: 0, content_index: 0, part: { type: "output_text", text: "Hello", annotations: [] } },
  { type: "response.output_item.done", sequence_number: 6, output_index: 0, item: resp.output[0] },
  { type: "response.completed", sequence_number: 7, response: resp }], true)]);
routes.push(["/v1/messages", "text/event-stream", sse([
  { type: "message_start", message: { id: "m", type: "message", role: "assistant", model: "claude-x", content: [], stop_reason: null, usage: { input_tokens: 11, output_tokens: 1 } } },
  { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } }, { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "Hello" } },
  { type: "content_block_stop", index: 0 }, { type: "message_delta", delta: { stop_reason: "end_turn" }, usage: { output_tokens: 2 } }, { type: "message_stop" }], true)]);
routes.push([":streamGenerateContent", "text/event-stream", sse([
  { candidates: [{ content: { parts: [{ text: "Hel" }], role: "model" }, index: 0 }], modelVersion: "gemini-x", usageMetadata: { promptTokenCount: 7, totalTokenCount: 7 } },
  { candidates: [{ content: { parts: [{ text: "lo" }], role: "model" }, finishReason: "STOP", index: 0 }], modelVersion: "gemini-x", usageMetadata: { promptTokenCount: 7, candidatesTokenCount: 2, totalTokenCount: 9 } }])]);
routes.push(["/converse-stream", "application/vnd.amazon.eventstream", Buffer.concat([frame("messageStart", { role: "assistant" }), frame("contentBlockDelta", { contentBlockIndex: 0, delta: { text: "Hello" } }), frame("contentBlockStop", { contentBlockIndex: 0 }), frame("messageStop", { stopReason: "end_turn" }), frame("metadata", { usage: { inputTokens: 5, outputTokens: 1, totalTokens: 6 }, metrics: { latencyMs: 10 } })])]);

const sent: any[] = []; const realFetch = globalThis.fetch;
const papayaFetch = (async (_u: any, init: any) => { let b = init?.body; if (b && typeof b !== "string") { b = Buffer.from(b); try { b = gunzipSync(b); } catch {} b = b.toString(); } sent.push(JSON.parse(b)); return new Response("{}", { status: 202 }); }) as typeof fetch;
globalThis.fetch = (async (u: any, init: any) => String(u).startsWith(base) ? realFetch(u, init) : papayaFetch(u, init)) as typeof fetch;
const papaya = Papaya.init({ apiKey: "ppy_test", capture: "full" });
const log: string[] = [];
const oa = papaya.openai(new OpenAI({ apiKey: "sk-test", baseURL: base }));
let t = ""; for await (const c of await oa.chat.completions.create({ model: "gpt-x", messages: [{ role: "user", content: "hi" }], stream: true, stream_options: { include_usage: true } })) t += c.choices[0]?.delta?.content ?? ""; log.push(`openai chat create app text: ${t}`);
const helper = oa.chat.completions.stream({ model: "gpt-x", messages: [{ role: "user", content: "hi" }], stream_options: { include_usage: true } }); log.push(`openai chat.completions.stream() final: ${(await helper.finalChatCompletion()).choices[0]!.message.content}`);
t = ""; for await (const e of await oa.responses.create({ model: "gpt-x", input: "hi", stream: true })) t += e.type === "response.output_text.delta" ? e.delta : ""; log.push(`openai responses app text: ${t}`);
log.push(`openai responses.stream() final: ${(await oa.responses.stream({ model: "gpt-x", input: "hi" }).finalResponse()).output_text}`);
const an = papaya.anthropic(new Anthropic({ apiKey: "sk-test", baseURL: base }));
t = ""; for await (const e of await an.messages.create({ model: "claude-x", max_tokens: 10, messages: [{ role: "user", content: "hi" }], stream: true })) if (e.type === "content_block_delta" && e.delta.type === "text_delta") t += e.delta.text; log.push(`anthropic create app text: ${t}`);
log.push(`anthropic messages.stream() finalText: ${await an.messages.stream({ model: "claude-x", max_tokens: 10, messages: [{ role: "user", content: "hi" }] }).finalText()}`);
const gm = papaya.gemini(new GoogleGenAI({ apiKey: "test", httpOptions: { baseUrl: base } }));
t = ""; for await (const c of await gm.models.generateContentStream({ model: "gemini-x", contents: "hi" })) t += c.text ?? ""; log.push(`gemini app text: ${t}`);
const br = papaya.bedrock(new BedrockRuntimeClient({ region: "us-east-1", endpoint: base, credentials: { accessKeyId: "x", secretAccessKey: "y" }, requestHandler: new NodeHttpHandler() }));
const out = await br.send(new ConverseStreamCommand({ modelId: "anthropic.claude-x", messages: [{ role: "user", content: [{ text: "hi" }] }] }));
const evs: string[] = []; for await (const e of out.stream!) evs.push(Object.keys(e).filter(k => (e as any)[k])[0]!); log.push(`bedrock app events: ${evs.join(",")}`);
const model = new MockLanguageModelV4({ provider: "mock", modelId: "vercel-x", doStream: async () => ({ stream: convertArrayToReadableStream([
  { type: "stream-start", warnings: [] }, { type: "text-start", id: "1" }, { type: "text-delta", id: "1", delta: "Hel" }, { type: "text-delta", id: "1", delta: "lo" }, { type: "text-end", id: "1" },
  { type: "finish", finishReason: { unified: "stop", raw: "stop" }, usage: { inputTokens: { total: 14, noCache: 14, cacheRead: 0, cacheWrite: 0 }, outputTokens: { total: 2, text: 2, reasoning: 0 } } }] as any) }) });
const vr = papaya.vercel({ streamText }).streamText({ model, prompt: "hi" }); t = ""; for await (const d of vr.textStream) t += d; log.push(`vercel streamText app text: ${t}`);
console.log(log.join("\n"));
await papaya.flush();
for (const b of sent) for (const tr of b.traces ?? []) for (const sp of tr.spans ?? []) if (sp.kind === "llm") console.log(`${sp.name.padEnd(42)} usage=${JSON.stringify(sp.usage)} ${sp.startedAt.slice(-9)}..${sp.endedAt?.slice(-9)} out=${JSON.stringify(sp.outputPayload?.value)?.slice(0, 80)}`);
server.close();
