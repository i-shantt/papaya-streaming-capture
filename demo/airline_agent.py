"""Streaming, tool-using airline support agent (tau2-airline style) traced with Papaya.

Runs the same small task set with whatever papaya-ai is importable (0.1.5 from
PyPI, or the streaming-capture branch) and writes the captured traces plus the
SDK-reported ground truth to a JSON file. Traces go to a local capture
transport; nothing is sent to Papaya.

usage: python airline_agent.py <label> <out.json>
"""
import json
import pathlib
import sys
import time

import os

import anthropic
import papaya_ai
from papaya_ai import Papaya

MODEL = "claude-haiku-5-5"


def api_key() -> str:
    key = os.environ.get("ANTHROPIC_API_KEY")
    if not key:
        raise SystemExit("set ANTHROPIC_API_KEY")
    return key


# ---- a tiny airline backend -------------------------------------------------
DB = {
    "reservations": {
        "ZFA04Y": {"user_id": "mia_li_3668", "flights": [{"flight_number": "HAT170", "date": "2024-05-16", "origin": "SFO", "destination": "JFK"}],
                   "cabin": "economy", "insurance": True, "status": "confirmed"},
        "4WQ150": {"user_id": "chen_jackson_3290", "flights": [{"flight_number": "HAT223", "date": "2024-05-20", "origin": "DFW", "destination": "LAX"}],
                   "cabin": "basic_economy", "insurance": False, "status": "confirmed"},
        "M20IZO": {"user_id": "noah_kim_1207", "flights": [{"flight_number": "HAT087", "date": "2024-05-18", "origin": "ORD", "destination": "SEA"}],
                   "cabin": "business", "insurance": False, "status": "confirmed"},
    },
    "flights": {
        "HAT170": {"2024-05-16": {"status": "delayed", "delay_minutes": 95}},
        "HAT223": {"2024-05-20": {"status": "on time"}},
        "HAT087": {"2024-05-18": {"status": "cancelled"}},
        "HAT301": {"2024-05-18": {"status": "on time", "origin": "ORD", "destination": "SEA", "seats_business": 2}},
    },
}

TOOLS = [
    {"name": "get_reservation_details", "description": "Look up a reservation by its 6-character id.",
     "input_schema": {"type": "object", "properties": {"reservation_id": {"type": "string"}}, "required": ["reservation_id"]}},
    {"name": "get_flight_status", "description": "Status of a flight on a date (YYYY-MM-DD).",
     "input_schema": {"type": "object", "properties": {"flight_number": {"type": "string"}, "date": {"type": "string"}},
                      "required": ["flight_number", "date"]}},
    {"name": "search_direct_flights", "description": "Direct flights between two airports on a date.",
     "input_schema": {"type": "object", "properties": {"origin": {"type": "string"}, "destination": {"type": "string"}, "date": {"type": "string"}},
                      "required": ["origin", "destination", "date"]}},
    {"name": "cancel_reservation", "description": "Cancel a reservation. Only allowed if the policy permits it.",
     "input_schema": {"type": "object", "properties": {"reservation_id": {"type": "string"}, "reason": {"type": "string"}},
                      "required": ["reservation_id", "reason"]}},
]
for tool in TOOLS:
    tool["eager_input_streaming"] = True

POLICY = ("You are an airline customer service agent. Use the tools to look things up; never guess. "
          "Policy: basic_economy reservations cannot be cancelled unless the airline cancelled the flight. "
          "Reservations with insurance may be cancelled for health or weather reasons. "
          "Business reservations may always be cancelled. Keep answers short. "
          "The user has already confirmed any action they ask for.")

TASKS = [
    "Hi, I'm Mia (mia_li_3668). Is my flight on reservation ZFA04Y on time?",
    "This is Chen Jackson. Please cancel reservation 4WQ150, I changed my plans.",
    "Noah Kim here, reservation M20IZO. My flight got cancelled - what are my options for the same day? Then cancel my reservation.",
    "Can you check the status of HAT223 on 2024-05-20 and HAT087 on 2024-05-18?",
    "Mia again, reservation ZFA04Y. I'm sick and can't fly. Please cancel it.",
]


def run_tool(name: str, args: dict) -> dict:
    if name == "get_reservation_details":
        found = DB["reservations"].get(args.get("reservation_id", ""))
        return found or {"error": "reservation not found"}
    if name == "get_flight_status":
        return DB["flights"].get(args.get("flight_number", ""), {}).get(args.get("date", ""), {"error": "no such flight"})
    if name == "search_direct_flights":
        return {"flights": [{"flight_number": number, **info} for number, dates in DB["flights"].items() for date, info in dates.items()
                            if date == args.get("date") and info.get("origin") == args.get("origin") and info.get("destination") == args.get("destination")]}
    if name == "cancel_reservation":
        found = DB["reservations"].get(args.get("reservation_id", ""))
        if not found:
            return {"error": "reservation not found"}
        found["status"] = "cancelled"
        return {"ok": True, "reservation_id": args["reservation_id"]}
    return {"error": f"unknown tool {name}"}


def main(label: str, out: str) -> None:
    captured = []

    def transport(_endpoint, _headers, body):
        captured.append(json.loads(body.decode("utf-8")))
        return 202, '{"accepted":1,"rejected":0}'

    papaya = Papaya.init(api_key="papaya-local-demo", endpoint="https://papaya.invalid/api/v1/ingest/traces", capture="full", transport=transport)
    client = papaya.anthropic(anthropic.Anthropic(api_key=api_key(), max_retries=2))
    truth = []  # what the SDK itself reports for every model call (ground truth)
    for index, task in enumerate(TASKS):
        messages = [{"role": "user", "content": task}]
        with papaya.run({"workflowKey": "airline_support", "sessionId": f"task-{index}"}):
            for turn in range(6):
                started = time.perf_counter()
                first_text = None
                if index % 2 == 0:
                    # Style 1: the messages.stream() helper, printing text as it streams.
                    with client.messages.stream(model=MODEL, max_tokens=1024, system=POLICY, tools=TOOLS, messages=messages) as stream:
                        for _text in stream.text_stream:
                            first_text = first_text or time.perf_counter()
                        final = stream.get_final_message()
                else:
                    # Style 2: raw events from messages.create(stream=True), accumulated by the app.
                    from anthropic.lib.streaming._messages import accumulate_event
                    snapshot, buffers = None, {}
                    for event in client.messages.create(model=MODEL, max_tokens=1024, system=POLICY, tools=TOOLS, messages=messages, stream=True):
                        if event.type == "content_block_delta" and first_text is None:
                            first_text = time.perf_counter()
                        snapshot = accumulate_event(event=event, current_snapshot=snapshot, json_bufs=buffers)
                    final = snapshot
                ended = time.perf_counter()
                usage = final.usage
                truth.append({"task": index, "turn": turn, "stop_reason": final.stop_reason,
                              "input_tokens": usage.input_tokens, "output_tokens": usage.output_tokens,
                              "cache_read_input_tokens": usage.cache_read_input_tokens or 0,
                              "cache_creation_input_tokens": usage.cache_creation_input_tokens or 0,
                              "tool_calls": [block.name for block in final.content if block.type == "tool_use"],
                              "app_ttft_ms": None if first_text is None else round((first_text - started) * 1000, 1),
                              "app_duration_ms": round((ended - started) * 1000, 1)})
                messages.append({"role": "assistant", "content": [block.model_dump(exclude_none=True) for block in final.content]})
                if final.stop_reason != "tool_use":
                    break
                results = [{"type": "tool_result", "tool_use_id": block.id, "content": json.dumps(run_tool(block.name, block.input))}
                           for block in final.content if block.type == "tool_use"]
                messages.append({"role": "user", "content": results})
    papaya.flush()
    traces = [trace for batch in captured for trace in batch["traces"]]
    pathlib.Path(out).write_text(json.dumps({"label": label, "papaya_ai": getattr(papaya_ai, "__version__", "?"),
                                             "papaya_ai_file": papaya_ai.__file__, "anthropic": anthropic.__version__,
                                             "truth": truth, "traces": traces}, indent=1))
    print(f"{label}: {len(truth)} model calls, {len(traces)} traces -> {out}")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
