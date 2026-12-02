import { BaseChatModel } from "@langchain/core/language_models/chat_models";
import { AIMessage, AIMessageChunk } from "@langchain/core/messages";
import { ChatGenerationChunk } from "@langchain/core/outputs";
import { Papaya } from "../../papaya-ai/src/index.ts";
import { PapayaCallbackHandler } from "../../papaya-ai/src/langchain.ts";
class StreamingFake extends BaseChatModel {
  _llmType() { return "streaming-fake"; }
  async _generate() { return { generations: [{ text: "Hello", message: new AIMessage("Hello") }] }; }
  async *_streamResponseChunks(_m: any, _o: any, runManager?: any) {
    for (const [i, t] of ["Hel", "lo"].entries()) {
      await new Promise(r => setTimeout(r, 50));
      const chunk = new ChatGenerationChunk({ text: t, message: new AIMessageChunk({ content: t, usage_metadata: i === 1 ? { input_tokens: 5, output_tokens: 2, total_tokens: 7 } : undefined }) });
      await runManager?.handleLLMNewToken(t, undefined, undefined, undefined, undefined, { chunk });
      yield chunk;
    }
  }
}
const sent: any[] = [];
globalThis.fetch = (async (_u: any, init: any) => { sent.push(JSON.parse(String(init.body))); return new Response("{}", { status: 202 }); }) as typeof fetch;
const papaya = Papaya.init({ apiKey: "ppy_test", capture: "full" });
const cb = new PapayaCallbackHandler(papaya, { workflowKey: "lc" });
let t = ""; for await (const c of await new StreamingFake({}).stream("hi", { callbacks: [cb] })) t += c.content; console.log("app:", t);
await papaya.flush();
for (const b of sent) for (const tr of b.traces) for (const sp of tr.spans) console.log(sp.kind, sp.name, JSON.stringify(sp.usage), JSON.stringify(sp.outputPayload?.value)?.slice(0, 100), sp.startedAt.slice(-9), sp.endedAt?.slice(-9));
