import json, time
from typing import Any, Iterator
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage, AIMessageChunk
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from papaya_ai import Papaya
from papaya_ai.integrations.langchain import PapayaCallbackHandler

class StreamingFake(BaseChatModel):
    @property
    def _llm_type(self): return "streaming-fake"
    def _generate(self, messages, stop=None, run_manager=None, **kw):
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="Hello", usage_metadata={"input_tokens": 5, "output_tokens": 2, "total_tokens": 7}))])
    def _stream(self, messages, stop=None, run_manager=None, **kw) -> Iterator[ChatGenerationChunk]:
        for i, t in enumerate(["Hel", "lo"]):
            time.sleep(0.05)
            chunk = ChatGenerationChunk(message=AIMessageChunk(content=t, usage_metadata={"input_tokens": 5, "output_tokens": 2, "total_tokens": 7} if i == 1 else None))
            if run_manager: run_manager.on_llm_new_token(t, chunk=chunk)
            yield chunk

sent = []
p = Papaya(api_key="ppy_test", capture="full", transport=lambda u, h, b: (sent.append(json.loads(b)), (202, "{}"))[1])
cb = PapayaCallbackHandler(p, workflow_key="lc")
print("app:", "".join(c.content for c in StreamingFake().stream("hi", config={"callbacks": [cb]})))
p.flush()
for b in sent:
    for tr in b["traces"]:
        for sp in tr["spans"]:
            print(sp["kind"], sp["name"], "usage=", sp.get("usage"), "out=", json.dumps(sp.get("outputPayload", {}).get("value"))[:120], sp["startedAt"][-9:], sp.get("endedAt", "")[-9:])
