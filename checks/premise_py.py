"""Premise check for papaya-ai 0.1.5 (Python): streamed calls on paths not yet verified."""
import asyncio, gzip, json, sys
sys.path.insert(0, sys.argv[1] if len(sys.argv) > 1 else ".")
from mockserver import MockServer, eventstream_frame
from papaya_ai import Papaya
import papaya_ai, openai, anthropic, boto3
from google import genai

sent = []
def transport(url, headers, body):
    try: body = gzip.decompress(body)
    except Exception: pass
    sent.append(json.loads(body)); return 202, '{"accepted":1,"rejected":0}'

srv = MockServer()
sse = lambda events: "".join(f"data: {json.dumps(e)}\n\n" for e in events)
# Gemini
g = [{"candidates": [{"content": {"parts": [{"text": "Hel"}], "role": "model"}, "index": 0}], "modelVersion": "gemini-x", "responseId": "r1",
      "usageMetadata": {"promptTokenCount": 7, "totalTokenCount": 7}},
     {"candidates": [{"content": {"parts": [{"text": "lo"}], "role": "model"}, "finishReason": "STOP", "index": 0}], "modelVersion": "gemini-x", "responseId": "r1",
      "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2, "totalTokenCount": 9}}]
srv.route(":streamGenerateContent", sse(g))
# Bedrock converse_stream
frames = b"".join([eventstream_frame("messageStart", {"role": "assistant"}),
    eventstream_frame("contentBlockDelta", {"contentBlockIndex": 0, "delta": {"text": "Hello"}}),
    eventstream_frame("contentBlockStop", {"contentBlockIndex": 0}),
    eventstream_frame("messageStop", {"stopReason": "end_turn"}),
    eventstream_frame("metadata", {"usage": {"inputTokens": 5, "outputTokens": 1, "totalTokens": 6}, "metrics": {"latencyMs": 10}})])
srv.route("/converse-stream", frames, "application/vnd.amazon.eventstream")
# OpenAI Responses
resp = {"id": "resp_1", "object": "response", "created_at": 0, "model": "gpt-x", "status": "completed", "output": [
    {"type": "message", "id": "msg_1", "role": "assistant", "status": "completed", "content": [{"type": "output_text", "text": "Hello", "annotations": []}]}],
    "usage": {"input_tokens": 4, "output_tokens": 1, "total_tokens": 5, "input_tokens_details": {"cached_tokens": 0}, "output_tokens_details": {"reasoning_tokens": 0}},
    "parallel_tool_calls": True, "tool_choice": "auto", "tools": []}
ev = [{"type": "response.created", "sequence_number": 0, "response": {**resp, "status": "in_progress", "output": [], "usage": None}},
      {"type": "response.output_text.delta", "sequence_number": 1, "item_id": "msg_1", "output_index": 0, "content_index": 0, "delta": "Hello", "logprobs": []},
      {"type": "response.completed", "sequence_number": 2, "response": resp}]
srv.route("/responses", "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in ev))

p = Papaya(api_key="ppy_test", capture="full", transport=transport)
gm = p.gemini(genai.Client(api_key="test", http_options={"base_url": srv.url}))
print("gemini app text:", "".join(c.text or "" for c in gm.models.generate_content_stream(model="gemini-x", contents="hi")))
async def agem():
    out = ""
    async for c in await gm.aio.models.generate_content_stream(model="gemini-x", contents="hi"):
        out += c.text or ""
    return out
print("gemini async app text:", asyncio.run(agem()))
br = p.bedrock(boto3.client("bedrock-runtime", region_name="us-east-1", endpoint_url=srv.url, aws_access_key_id="x", aws_secret_access_key="y"))
r = br.converse_stream(modelId="anthropic.claude-x", messages=[{"role": "user", "content": [{"text": "hi"}]}])
print("bedrock app events:", [list(e)[0] for e in r["stream"]])
oa = p.openai(openai.OpenAI(api_key="sk-test", base_url=srv.url))
s = oa.responses.create(model="gpt-x", input="hi", stream=True)
print("openai responses app events:", [e.type for e in s])
p.flush()
for b in sent:
    for tr in b.get("traces", []):
        for sp in tr.get("spans", []):
            if sp.get("kind") == "llm":
                print(f"{sp['name']:<52} usage={sp.get('usage')} dur={sp['startedAt'][-9:]}..{sp['endedAt'][-9:]} output={json.dumps(sp.get('outputPayload', {}).get('value'))[:90]}")
srv.close()
print("papaya-ai", papaya_ai.__version__ if hasattr(papaya_ai, "__version__") else "?", "openai", openai.__version__, "anthropic", anthropic.__version__, "boto3", boto3.__version__, "google-genai", genai.__version__)
