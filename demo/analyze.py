"""Before/after table for the live demo runs (run_015.json vs run_patched.json)."""
import json
import statistics
import sys
from datetime import datetime

# claude-haiku-5-5 list prices, USD per million tokens (prompts <= 100K tokens).
PRICE_IN, PRICE_OUT, PRICE_CACHE_READ, PRICE_CACHE_WRITE = 0.10, 0.50, 0.01, 0.125


def at(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def cost(inp, out, cache_read=0, cache_write=0):
    return (inp * PRICE_IN + out * PRICE_OUT + cache_read * PRICE_CACHE_READ + cache_write * PRICE_CACHE_WRITE) / 1e6


def summarize(path):
    data = json.load(open(path))
    truth = data["truth"]
    spans = [span for trace in data["traces"] for span in trace["spans"] if span["kind"] == "llm"]
    with_usage = [span for span in spans if span.get("usage", {}).get("inputTokens") is not None]
    with_output = [span for span in spans if isinstance(span.get("outputPayload", {}).get("value"), dict)
                   and span["outputPayload"]["value"].get("content")]
    tool_calls_captured = sum(1 for span in with_output for block in span["outputPayload"]["value"]["content"] if block.get("type") == "tool_use")
    usage = lambda key: sum(span["usage"].get(key, 0) for span in with_usage)
    durations = [(at(span["endedAt"]) - at(span["startedAt"])) * 1000 for span in spans]
    ttft = [span["attributes"]["stream"]["timeToFirstTokenMs"] for span in spans if "timeToFirstTokenMs" in span.get("attributes", {}).get("stream", {})]
    roots = [trace["spans"][0] for trace in data["traces"]]
    true_cost = cost(sum(t["input_tokens"] for t in truth), sum(t["output_tokens"] for t in truth),
                     sum(t["cache_read_input_tokens"] for t in truth), sum(t["cache_creation_input_tokens"] for t in truth))
    return {
        "label": data["label"],
        "model calls (SDK ground truth)": len(truth),
        "LLM spans captured": len(spans),
        "spans with usage": f"{len(with_usage)}/{len(spans)}",
        "spans with reconstructed output": f"{len(with_output)}/{len(spans)}",
        "tool calls in captured output / in ground truth": f"{tool_calls_captured}/{sum(len(t['tool_calls']) for t in truth)}",
        "input tokens captured / ground truth": f"{usage('inputTokens')}/{sum(t['input_tokens'] for t in truth)}",
        "output tokens captured / ground truth": f"{usage('outputTokens')}/{sum(t['output_tokens'] for t in truth)}",
        "token cost Papaya can compute (USD)": round(cost(usage("inputTokens"), usage("outputTokens"), usage("cacheReadInputTokens"), usage("cacheCreationInputTokens")), 6),
        "actual token cost from SDK usage (USD)": round(true_cost, 6),
        "median recorded LLM span duration (ms)": round(statistics.median(durations), 1),
        "median app-side call duration (ms)": round(statistics.median(t["app_duration_ms"] for t in truth), 1),
        "median recorded time to first token (ms)": round(statistics.median(ttft), 1) if ttft else None,
        "median app-side time to first text (ms)": round(statistics.median(t["app_ttft_ms"] for t in truth if t["app_ttft_ms"] is not None), 1),
        "stream end states": sorted({span.get("attributes", {}).get("stream", {}).get("end", "-") for span in spans}),
        "span statuses": sorted({span["status"] for span in spans}),
        "traces / roots success": f"{len(roots)} / {sum(root['status'] == 'success' for root in roots)}",
        "example output (first span)": json.dumps(spans[0].get("outputPayload", {}).get("value"))[:160],
    }


before, after = summarize(sys.argv[1]), summarize(sys.argv[2])
width = max(map(len, before))
print(f"{'':{width}}  {before['label']:<34} {after['label']}")
for key in before:
    if key == "label":
        continue
    print(f"{key:{width}}  {str(before[key]):<34} {after[key]}")
json.dump({"before": before, "after": after}, open("summary.json", "w"), indent=1)
