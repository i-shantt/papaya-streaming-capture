"""Derive the non-streamed equivalent of each recorded stream with the provider SDKs' own accumulators."""
import json, pathlib, sys, traceback
from openai.lib.streaming.chat import ChatCompletionStreamState
from openai.types.chat import ChatCompletionChunk
from anthropic.lib.streaming._messages import accumulate_event
from anthropic.types import RawMessageStreamEvent
from anthropic._models import construct_type_unchecked

root = pathlib.Path(sys.argv[1])
def events(path):
    out = []
    for block in path.read_text().replace("\r\n", "\n").split("\n\n"):
        data = [l[5:].strip() for l in block.split("\n") if l.startswith("data:")]
        if data and data[0] != "[DONE]":
            out.append(json.loads("\n".join(data)))
    return out
def strip(v):
    if isinstance(v, dict): return {k: strip(x) for k, x in v.items() if x is not None}
    if isinstance(v, list): return [strip(x) for x in v]
    return v
for p in sorted((root / "openai-chat").glob("*.sse")):
    st = ChatCompletionStreamState()
    for e in events(p): st.handle_chunk(ChatCompletionChunk.model_validate(e))
    c = st.current_completion_snapshot.model_dump(mode="json")
    for ch in c["choices"]:
        ch["message"].pop("parsed", None)
        for tc in ch["message"].get("tool_calls") or []: tc["function"].pop("parsed_arguments", None)
    c["object"] = "chat.completion"
    (p.with_suffix(".response.json")).write_text(json.dumps(strip(c), indent=2) + "\n"); print("ok", p.name)
for p in sorted((root / "anthropic").glob("*.sse")):
    snap, bufs = None, {}
    try:
        for e in events(p):
            if e.get("type") in ("ping", "error"): continue
            ev = construct_type_unchecked(type_=RawMessageStreamEvent, value=e)
            snap = accumulate_event(event=ev, current_snapshot=snap, json_bufs=bufs)
        m = snap.model_dump(mode="json")
        for b in m["content"]: b.pop("parsed_output", None)
        m.pop("parsed_output", None)
        (p.with_suffix(".response.json")).write_text(json.dumps(strip(m), indent=2) + "\n"); print("ok", p.name)
    except Exception as err:
        print("SDK accumulator raised for", p.name, "->", type(err).__name__, str(err)[:120])
