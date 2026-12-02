# Capture streamed provider responses (TypeScript + Python)

> **Code:** branch [`streaming-capture`](https://github.com/i-shantt/papaya-ai/tree/streaming-capture) on a fork of [Papaya-AI-Inc/papaya-ai](https://github.com/Papaya-AI-Inc/papaya-ai), four commits on top of `0e159d9` (v0.1.5). The same series is in [`patches/`](patches/) (`git am` applies it to `main`).
> This repo holds the write-up (below, written as the PR description), the live demo ([`demo/`](demo/)) and the benchmark and premise scripts ([`checks/`](checks/)). To run the checks, clone the fork next to them as `papaya-ai/`, check out `streaming-capture`, and set `ANTHROPIC_API_KEY` for the demo.


0.1.5 added provider usage fidelity for wrapped SDK calls. Streamed responses
aren't captured yet in 0.1.5. The wrapper finishes the span when the call
returns, and for a streamed call that happens before the model has produced
anything. This branch gives streamed calls the same fidelity in both SDKs.

## The gap in 0.1.5

```python
client = papaya.anthropic(anthropic.Anthropic())
with client.messages.stream(model="claude-haiku-5-5", max_tokens=512, messages=msgs) as stream:
    for text in stream.text_stream:
        print(text, end="")
# 0.1.5 span: no usage, outputPayload = "<...MessageStreamManager object at 0x...>",
#             endedAt about 1 ms after startedAt
```

The helper case ends after about 1 ms because no request has been sent yet.
For `create(stream=True)`, the span ends when the response headers arrive, so
it records roughly the time to headers. In both cases there's no output and
no usage. The same applies on every wrapped streaming path in both SDKs (see
Coverage). The LangChain/LangGraph callback handlers already capture streamed
calls, so they're unchanged.

## What changes

A streamed call's span now carries what the equivalent non-streamed span
carries, plus stream timing:

- `outputPayload`: the non-streamed response shape, rebuilt from the chunks
  the app read. That covers text, refusals, thinking and signatures,
  citations, server tool blocks, and tool calls with their JSON arguments
  reassembled. Capture modes and redaction apply as usual.
- `usage`: what the provider reported in the stream, normalized by the
  existing helpers. Nothing is estimated.
- `endedAt`: when the stream finished.
- `attributes.stream`: `timeToFirstChunkMs`, `timeToFirstTokenMs`, `chunks`,
  `finishReason`, and `end`.

| `end` | status | when |
|---|---|---|
| `completed` | success | read to the end, with the provider's end-of-response event |
| `truncated` | partial | read to the end without that event |
| `closed` / `aborted` / `cancelled` | partial | the app stopped early, called `abort()` (TS), or its task was cancelled (Python) |
| `abandoned` | partial | dropped without being read to the end or closed (noticed at GC) |
| `open` | partial | still open when `papaya.close()` ran |
| `failed` | failed | provider error mid-stream (the same exception reaches the app) |
| `not_sent` | unknown | Python stream manager created but never entered |

The app gets back the object the provider SDK returned, observed in place.
Papaya doesn't read ahead, buffer, or send requests of its own. If a hook
can't be installed (frozen object, read-only attribute), the call is recorded
as in 0.1.5. This is covered by tests that freeze the hook points. Bookkeeping
errors become a `stream_reconstruction_failed` diagnostic and never reach the
stream.

Lifecycle: an implicit trace ends when its stream ends. If a `papaya.run()`
scope exits while one of its streams is still open, the trace is exported
when that stream ends or is dropped, or when `close()` runs. `close()` /
`aclose()` finish any open stream span as `open` and export the trace.

Small API notes:

- In TS, streamed calls return the SDK's own `APIPromise`, so `.withResponse()`
  and `.asResponse()` work on them. Non-streamed calls behave as in 0.1.5,
  where the wrapper returns a plain promise; I can extend this to them in a
  follow-up. `.asResponse()` gives the raw body to the app, which Papaya
  doesn't read, so that span ends `abandoned` with no output.
- Python wraps `*StreamManager` objects in a proxy. `isinstance` passes, but
  `type(manager)` is the proxy class.

## Coverage

| Path | Python | TS |
|---|---|---|
| OpenAI `chat.completions.create(stream=True)` (with or without `include_usage`), `.stream()` | sync + async | yes |
| OpenAI `responses.create(stream=True)`, `responses.stream()` | sync + async | yes |
| Anthropic `messages.create(stream=True)`, `messages.stream()` | sync + async | yes |
| Gemini `generate_content_stream` / `generateContentStream` | sync + async | yes |
| Bedrock `converse_stream`, `invoke_model_with_response_stream` (Anthropic bodies) | yes | yes |
| Vercel AI SDK `streamText` | n/a | yes |

## Tests

- An edge-case list (`scripts/fixtures/streaming/edge-cases.json`, 49 cases)
  is committed before the implementation. Five of the cases were added after
  a first review. A case counts as covered only once a test exercising it has
  passed. Both suites check this, and Python only checks it on a full run.
- The real provider SDKs run against a local HTTP server with no network.
  Each streamed span must equal the span recorded for the equivalent
  non-streamed response. Some of those equivalents were derived with the
  SDKs' own accumulators (`derive_expected.py`, committed), and the rest
  were written by hand. The fixtures README lists which is which.
- Sources:
  - OpenAI chat recordings from openai-python's tests;
  - anthropic-sdk-python's stream fixtures;
  - four live `claude-haiku-5-5` recordings;
  - hand-written Responses, Gemini and Bedrock streams, written to the
    documented formats.
- The lifecycle and transparency tests cover:
  - stopping early, mid-stream errors, cancellation, `abort()`;
  - GC of never-iterated streams, including freeing by reference counting
    alone with `gc.disable()`;
  - streams outliving their run, and streams still open at `close()`;
  - hooks that can't be installed;
  - object identity, chunk-for-chunk equality and request counts against the
    unwrapped client, and no read-ahead;
  - capture modes and byte limits.
- Results:
  - `npm run typecheck` is clean.
  - `npm test` passes, with 27/27 in `test/streaming.test.ts` on Node 24.
  - `npm pack --dry-run` is OK.
  - Python passes 119/119 on 3.13 (current SDKs) and on 3.9.6 (openai 2.48,
    anthropic 0.125, google-genai 1.47), with no ResourceWarnings under
    `-X dev`.
  - Build, twine check, and the wheel smoke test pass.

## Overhead and demo

Per-chunk cost against the unwrapped stream: real SDK streams served from
memory, alternating paired runs, median with a bootstrap 95% CI.

| | chunks | SDK cost / chunk | Papaya overhead / chunk | 95% CI |
|---|---|---|---|---|
| Python, openai `chat.completions` | 2,000 | 59.2 µs | 4.47 µs | [4.06, 4.70] |
| Python, openai `chat.completions` | 100,000 | 52.7 µs | 4.00 µs | [-0.05, 7.04] |
| Python, anthropic `messages` | 2,000 | 16.4 µs | 2.48 µs | [2.35, 2.57] |
| Python, anthropic `messages` | 100,000 | 13.6 µs | 2.86 µs | [1.07, 3.78] |
| TS, openai `chat.completions` | 2,000 | 3.23 µs | 0.47 µs | [0.42, 0.60] |
| TS, openai `chat.completions` | 100,000 | 3.46 µs | 0.31 µs | [-0.04, 0.57] |
| TS, anthropic `messages` | 2,000 | 3.30 µs | 0.47 µs | [0.40, 0.56] |
| TS, anthropic `messages` | 100,000 | 3.54 µs | 0.46 µs | [0.26, 0.58] |

The 2,000-chunk rows use 200 paired runs for Python and 40 for TS. The
100,000-chunk rows use 10 paired runs each and are there to show that the
per-chunk cost stays flat on very long streams. The machine was under other
load during these runs, so absolute times are inflated (the SDK's own
per-chunk cost was about 2x what I measured on a quiet machine). Compare
the overhead to the SDK cost in the same row.

Models emit tokens milliseconds apart, so this is far below anything an app
would notice. Time to first chunk is unchanged.

I also ran a live A/B on `claude-haiku-5-5`: a streaming tool-using airline
agent, 5 tasks and 14 model calls, with traces going to a local transport.

- 0.1.5 recorded usage and output on 0/14 spans and a median span of 1.0 ms
  (the app saw 924 ms).
- This branch recorded 14/14, all 11 tool calls, and token counts equal to
  the SDK's (15,414 in / 1,896 out). Its median span was 909.5 ms (the app
  saw 910 ms), with a median time to first token of 709 ms.

## Limitations

- Python finishes the span for a dropped stream when the stream is garbage
  collected, at the next safe point (the next wrapped call, `flush()` or
  `close()`). openai's `Stream` holds a reference cycle of its own, so for it
  that means the cyclic GC. `with` / `close()` finish it immediately.
- A held, unread stream keeps its trace until it ends or is dropped, or until
  `close()` runs. There's no maximum age yet. One would be easy to add if you
  want it.
- The hooks use SDK internals that have been stable across major versions:
  Stainless `_iterator` / `iterator`, the helpers' `_emit`, and Vercel's
  `_steps` / `_totalUsage` / `_finishReason`. Each is feature-detected, and
  a hook that can't be installed falls back to 0.1.5 behavior. An internal
  whose meaning changes but still installs could produce wrong stream data,
  though the app stream itself is never affected. A CI job against minimum
  and latest provider SDKs would catch that.
- Vercel `streamText` records the AI SDK's `timeToFirstOutputMs` and `steps`
  instead of chunk timing. Bedrock invoke streams are reconstructed only for
  Anthropic bodies. `papaya.fetch()` streaming bodies are still returned
  unread.

The four commits are fixtures, Python, TypeScript and docs. If smaller reviews
are easier, I can open the Python part first, with the shared fixtures, and
the TypeScript part after it.
