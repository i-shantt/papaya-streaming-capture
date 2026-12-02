"""Per-chunk overhead of Papaya streaming capture (Python), real SDK streams, in-memory transport.

For each provider: a stream of N text-delta chunks is served from memory (no
sockets), then fully iterated through (a) the plain SDK client and (b) the
Papaya-wrapped client. Runs alternate; per-chunk overhead is the paired
difference divided by N. Reports median and a bootstrap 95% CI of the median.
"""
import json
import random
import os
import statistics
import sys
import time

import anthropic
import httpx2
import openai

sys.path.insert(0, os.environ.get("PAPAYA_SRC", "papaya-ai/packages/papaya-ai-python/src"))
from papaya_ai import Papaya  # noqa: E402

# (chunks, runs): the 100k row checks that per-chunk cost stays flat on very long streams.
SIZES = [(2000, int(sys.argv[1]) if len(sys.argv) > 1 else 40), (100_000, 10)]


def openai_body(N):
    chunks = [{"id": "c", "object": "chat.completion.chunk", "created": 0, "model": "gpt-x",
               "choices": [{"index": 0, "delta": {"content": f"tok{i} "}, "finish_reason": None}]} for i in range(N)]
    chunks.append({"id": "c", "object": "chat.completion.chunk", "created": 0, "model": "gpt-x",
                   "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
    chunks.append({"id": "c", "object": "chat.completion.chunk", "created": 0, "model": "gpt-x", "choices": [],
                   "usage": {"prompt_tokens": 10, "completion_tokens": N, "total_tokens": N + 10}})
    return ("".join(f"data: {json.dumps(c)}\n\n" for c in chunks) + "data: [DONE]\n\n").encode()


def anthropic_body(N):
    events = [{"type": "message_start", "message": {"id": "m", "type": "message", "role": "assistant", "model": "claude-x", "content": [],
                                                   "stop_reason": None, "usage": {"input_tokens": 10, "output_tokens": 1}}},
              {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}]
    events += [{"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": f"tok{i} "}} for i in range(N)]
    events += [{"type": "content_block_stop", "index": 0},
               {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": N}},
               {"type": "message_stop"}]
    return "".join(f"event: {e['type']}\ndata: {json.dumps(e)}\n\n" for e in events).encode()


def transport(body):
    # Serve the body in 4 KiB pieces, like a network read loop would.
    def handler(request):
        pieces = [body[i:i + 4096] for i in range(0, len(body), 4096)]
        return httpx2.Response(200, headers={"content-type": "text/event-stream"}, content=iter(pieces))
    return httpx2.MockTransport(handler)


papaya = Papaya.init(api_key="papaya-bench", capture="full", transport=lambda *_: (202, '{"accepted":1,"rejected":0}'))


def subjects(N):
    raw_openai = openai.OpenAI(api_key="sk-test", base_url="http://bench/v1", http_client=httpx2.Client(transport=transport(openai_body(N))))
    raw_anthropic = anthropic.Anthropic(api_key="sk-test", base_url="http://bench", http_client=httpx2.Client(transport=transport(anthropic_body(N))))
    return {
        "openai chat.completions (stream=True)": (raw_openai, papaya.openai(raw_openai),
            lambda c: c.chat.completions.create(model="gpt-x", messages=[{"role": "user", "content": "hi"}], stream=True)),
        "anthropic messages (stream=True)": (raw_anthropic, papaya.anthropic(raw_anthropic),
            lambda c: c.messages.create(model="claude-x", max_tokens=N, messages=[{"role": "user", "content": "hi"}], stream=True)),
    }


def timed(client, call):
    start = time.perf_counter()
    count = sum(1 for _ in call(client))
    elapsed = time.perf_counter() - start
    return elapsed, count


def bootstrap_median_ci(values, rounds=10000, seed=7):
    rng = random.Random(seed)
    medians = sorted(statistics.median(rng.choices(values, k=len(values))) for _ in range(rounds))
    return medians[int(0.025 * rounds)], medians[int(0.975 * rounds)]


results = {}
for N, RUNS in SIZES:
    for name, (plain, wrapped, call) in subjects(N).items():
        for _ in range(3):  # warm-up
            timed(plain, call); timed(wrapped, call)
        papaya.flush()
        deltas, plain_per_chunk = [], []
        for run in range(RUNS):
            order = [(plain, "plain"), (wrapped, "wrapped")]
            if run % 2:
                order.reverse()
            measured = {}
            for client, label in order:
                measured[label], count = timed(client, call)
            deltas.append((measured["wrapped"] - measured["plain"]) / count * 1e6)
            plain_per_chunk.append(measured["plain"] / count * 1e6)
            if run % 10 == 9:
                papaya.flush()
        low, high = bootstrap_median_ci(deltas)
        results[f"{name}, {N} chunks"] = {
            "chunks": count, "runs": RUNS,
            "plain_us_per_chunk_median": round(statistics.median(plain_per_chunk), 3),
            "overhead_us_per_chunk_median": round(statistics.median(deltas), 3),
            "overhead_us_per_chunk_ci95": [round(low, 3), round(high, 3)],
            "overhead_pct_of_sdk_cost": round(100 * statistics.median(deltas) / statistics.median(plain_per_chunk), 2),
        }
papaya.flush()
print(json.dumps({"python": sys.version.split()[0], "openai": openai.__version__, "anthropic": anthropic.__version__, "results": results}, indent=2))
