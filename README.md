# ModelMesh

**A small LLM gateway in Go whose behavior under failure is specified, tested, and measured.**

ModelMesh sits between your applications and OpenAI-compatible LLM providers. It exposes
one OpenAI-style endpoint and routes each model alias to a list of provider models, in
order or ranked by speed, price, or quality. It handles retries, failover, circuit
breaking, rate limits, and streaming with explicit, tested rules for what the client sees
when something breaks.

It is a single binary built only on the Go standard library. Everything in this repository
(development, every test, the benchmarks, the comparison with other gateways, and the
demo) runs locally against a fault-injecting mock provider, with no account at any
provider.

```
client ──► modelmesh ──► provider A   (fails before the first byte?  → invisible failover to B)
                     └─► provider B   (fails after the first byte?   → explicit in-band error, never a silent retry)
```

## Why it exists

Every gateway retries. The hard part with streaming is deciding *when* a retry is still
safe. ModelMesh's rule is the **commit point**:

- **Before the first byte** reaches the client, a provider failure can be retried or
  failed over without the client seeing it. A request the provider rejects as invalid,
  such as a 400, is not retried: the client gets that error.
- **After the first byte,** nothing is retried, because that would duplicate tokens and
  double-bill. The failure is reported as a final SSE error event, and the stream closes
  without `[DONE]`.

Every row of that contract is in [docs/failure-semantics.md](docs/failure-semantics.md),
and each row maps to a test.

## Measured highlights

Measured on ModelMesh alone on 2026-11-18 (2-vCPU VM, Go 1.24.7); speed, failover and
overload are compared below. Method, raw data, limitations and that day's speed runs are in
[docs/benchmarks.md](docs/benchmarks.md), with a later test of network delay and dead
provider connections on a simulated network.

| What | Result |
|---|---|
| 4,500 clients disconnecting mid-stream | Upstream requests still active afterwards: **0**; goroutines **7 → 7** |
| ~4,000 concurrent open streams | ~4.1 goroutines and ~80 KB RSS per stream |

The benchmarks also *changed* the code. The fault scenario exposed a circuit-breaker bug,
the black-hole scenario exposed a retry-budget rule that blocked healthy failover, and a
memory profile led to pooling stream buffers. The details are in
[docs/benchmarks.md](docs/benchmarks.md#what-the-measurements-changed).

## Compared with LiteLLM and Bifrost

LiteLLM v1.112.1 and Bifrost v2.8.0, both open source, were measured beside ModelMesh on
2026-12-05, on another machine (a 6-core desktop, in Docker, Go 1.27.3): the same mock
providers, the same load, and one CPU for each gateway. Medians of 5 rounds:

| What | ModelMesh | LiteLLM | Bifrost |
|---|---|---|---|
| Gateway CPU per 64-token stream, instant mock, 10 streams/s | 0.58 ms | 37.2 ms | 2.66 ms |
| Added first-token latency, same load | +0.34 ms | +25 ms | +1.8 ms |
| Capacity run on one CPU, realistic streams: streams/s (CPU used) | 458/s (76%) | 14/s (78%) | 124/s (79%) |
| Memory when idle | 10 MB | 1,061 MB | 219 MB |
| Provider failing 20% before streaming and 4% mid-stream, 10 streams/s: client success (direct: 73.3%) | 96.5% | 96.3% | 96.3% |
| Dead primary provider (never answers), 10 streams/s: median wait for the first token | 52 ms | 2,087 ms | 2,053 ms |
| 4× more streams offered than a limit of 60 | 25% served, the rest get an immediate 503 | 25% served, the rest get an immediate 503 | all served: no limit on open streams |

With realistic streams at 10 streams/s (the mock waits 200 to 300 ms before the first
token, then sends 100 tokens at 50 per second), LiteLLM added 21 ms to a first-token wait
of about 250 ms; ModelMesh and Bifrost added less than the mock's own jitter.

In the dead-provider row only ModelMesh skips the dead provider: Bifrost's circuit breaker
is an Enterprise feature, and LiteLLM's cooldown does not trigger at this load with its
defaults. [docs/comparison.md](docs/comparison.md) has the method, the limitations and every
test, with the raw results beside it; `scripts/compare.sh` reruns it. Its ModelMesh numbers
differ from those in [docs/benchmarks.md](docs/benchmarks.md): other Go versions and
methods, and mostly another machine.

## Quick start

Requires Go 1.24 or newer; the code has no other dependencies. The `make` targets also
need `make`, and the demo needs bash, curl, and jq.

```sh
git clone https://github.com/surajdataknight/modelmesh.git modelmesh && cd modelmesh
make test        # unit + integration tests (use `make race` for the race detector)
make demo        # scripted tour: failover, breaker, in-band errors, cancellation, shutdown
```

Without `make`, use `go test ./...`, `scripts/demo.sh` (it builds first) and, in place of
`make build`, `go build -o bin/ ./cmd/...`. On Windows, run the demo in WSL: its last step
sends SIGTERM, which Windows does not deliver to programs.

To run it by hand:

```sh
make build
bin/mockllm -listen 127.0.0.1:9001 -ttft 150ms -tps 40 &
bin/mockllm -listen 127.0.0.1:9002 -ttft 150ms -tps 40 &
MODELMESH_API_KEYS=dev:sk-dev-local-key bin/modelmesh -config configs/local.json
```

Then, in a second terminal:

```sh
curl -N localhost:8080/v1/chat/completions \
  -H 'Authorization: Bearer sk-dev-local-key' \
  -d '{"model":"fast","messages":[{"role":"user","content":"hello"}],"stream":true}'

curl -X PUT localhost:9001/_mock/profile -d '{"error_rate":1}'   # break provider A; requests keep working
```

Run the first `curl` again: the answer now comes from mock-b. To stop, press Ctrl-C in the
first terminal, then `kill %1 %2` there to stop the two mocks.

Open http://localhost:9090/ to watch it: the status page shows each breaker, the failover
counts, a chart of the last minute and the last 50 requests, refreshed every second.
To break mock-a with a button instead of `curl`, open http://localhost:9001/: healthy,
fail, slow (first token after 3 s) or hang.

`fast` is a model alias defined in `configs/local.json`: requests go to mock-a (`:9001`)
first and fail over to mock-b (`:9002`).

Below, three clients stream requests to `fast` while Fail is pressed on mock-a's page:
mock-b takes over every answer, every request still succeeds, and mock-a's breaker opens.
After Healthy, mock-a answers again once its breaker lets a probe through (2× speed).

![mock-a's page with Fail pressed above the gateway status page, where answers move from mock-a to mock-b and back](docs/failover.gif)

The same setup runs in containers with Docker Compose, and the `curl` commands above work
unchanged:

```sh
docker compose up --build -d   # gateway on :8080, mocks on :9001 and :9002
docker compose down            # stop and remove the containers
```

The gateway alone is published as an image for Intel/AMD and ARM,
`ghcr.io/surajdataknight/modelmesh`: see
[Container image](docs/operations.md#container-image).

OpenAI SDKs work for Chat Completions: set `base_url` to `http://localhost:8080/v1` and
use a ModelMesh key, here `sk-dev-local-key`, as the API key.

To use your own providers and aliases, edit a copy of `configs/local.json`. Every field is
described in [docs/configuration.md](docs/configuration.md).

## Features

- **API:** an OpenAI Chat Completions subset, streaming and non-streaming. ModelMesh
  rewrites the model alias, asks for usage on streams, and passes every other field on
  with its value unchanged ([docs/api.md](docs/api.md)).
- **Routing:** each alias maps to a list of targets, each a model on a provider.
  - Tried in order, or ranked for each request by a goal: `fastest` (a wait learned from
    each target's answers and its load), `cheapest` (the price of this request), or
    `best` (a quality you set). A target that has gone silent is tried last
    ([Routing goals](docs/configuration.md#routing-goals)).
  - A target can have request fields of its own, such as `max_tokens`, for the ones the
    client left out.
  - Failover to a target not yet tried is immediate, also when it is another model on a
    provider already tried.
  - With `hedge_after`, a target that is slow to begin its answer gets a second one beside
    it, and the first to begin answers alone ([Hedging](docs/configuration.md#hedging)).
  - Retrying a target that already failed waits a full-jitter backoff and is limited by
    a retry budget, so a failing provider can't set off a retry storm.
- **Reliability:**
  - first-token, idle, attempt, and overall request deadlines; a target can set its own
    first three, for a slow model such as a reasoning model;
  - a circuit breaker per model on each provider, with half-open probes;
  - a cooldown on 429 per model on each provider, honoring the wait the provider asks for;
    a model whose daily limit is used up is skipped for up to 24 hours;
  - per-provider and global concurrency limits with immediate load shedding;
  - a per-key token bucket.
- **Streaming:**
  - one goroutine reads and writes each stream, with no channels (`net/http` adds about
    three more);
  - backpressure through TCP flow control;
  - rolling per-write deadlines that cut off clients who stop reading;
  - flush coalescing that never holds back a complete event;
  - client disconnects propagated upstream in under 1 ms (measured in tests);
  - upstream connections reused after `[DONE]`.
- **Accounting:** usage is always requested upstream for streams, and the extra usage
  chunk is stripped unless the client asked for it. Estimates are labelled as
  estimates. An optional price table gives a cost estimate.
- **Switch reasons:** a response header names each model that was passed over and why
  (`busy`, `slow`, `full`, `used up`, `resting`, `failed`;
  [docs/api.md](docs/api.md#why-another-model-answered)).
- **Observability:** a JSON access log with no prompts or keys, Prometheus metrics,
  pprof, provider and request status endpoints, and a live status page
  ([docs/operations.md](docs/operations.md)).
- **Operations:**
  - validated JSON config that reports every error at once and rejects unknown fields
    ([docs/configuration.md](docs/configuration.md));
  - secrets taken from the environment or a key file, never from the config file;
  - an optional `hide_upstream` setting that keeps the provider and upstream model names
    from clients;
  - `/healthz` and `/readyz` endpoints;
  - graceful drain of in-flight streams on SIGTERM;
  - Dockerfile, published container image, Compose file, and CI.

## Architecture

```mermaid
flowchart LR
    C[Client] --> A[auth · per-key limit · admission]
    A --> R[router: goal ranking · cooldown · breaker · retry budget]
    R --> S[stream proxy: commit point · watchdog · in-band errors]
    S --> P1[provider A]
    S --> P2[provider B]
    S -.-> M[logs on stdout · metrics, status page, pprof on 127.0.0.1]
```

`internal/` is split into a few packages:

| Package | Contents |
|---|---|
| `config` | Configuration loading and validation |
| `api` | The OpenAI dialect: request validation and rewriting, chunk inspection |
| `sse` | Zero-allocation SSE parser |
| `resilience` | Breaker, cooldown, retry budget, backoff, limiters (with clock injection) |
| `provider` | Upstream transport and each provider's concurrency limit |
| `gateway` | Handlers, routing, streaming, server lifecycle, status page |
| `metrics` | Prometheus text format |
| `mock` | The fault-injecting provider |

## Testing

- **Size:** 174 tests (46 of them gateway failure-matrix and lifecycle tests) and 90%
  statement coverage. All tests pass under `go test -race`, repeatedly.
- **No fakes of `net/http`:** gateway tests run the real handler against real HTTP
  servers over loopback: `mockllm`, or a small handler where a test needs an answer the
  mock cannot give.
- **Deterministic time:** the breaker, cooldown, retry budget, and token bucket take an
  injected clock, so their tests never sleep.
- **Sensitive regression tests:** every regression test for a bug found during
  development was checked to *fail* against the buggy code.
- **Coverage:** pre- and post-commit faults (stall, cut, malformed JSON, provider error
  event, hang), a provider connection that dies silently, 429 cooldown and daily limits,
  breaker open, half-open and close, retry budget, hedging, switch reasons, routing goals
  and a silent target tried last, client disconnect, slow consumer, slow upload, overload,
  graceful shutdown and grace expiry, streams longer than every server timeout, connection
  reuse, tool calls (plain, streamed and after a failover), goroutine leaks, and header
  hygiene (provider keys are sent upstream and client keys never are).

## What has been validated against what

| Upstream | Status |
|---|---|
| `mockllm` (this repo) | All tests and benchmarks |
| Ollama 0.40.19 (`llama3.2:1b`) | Plain and streamed answers, and failover to `mock-a` while Ollama is stopped, with `configs/ollama.json` as it is. With 0.40.22, tool calls: plain and streamed, the turn that sends the tool's result back, and failover from a provider that is down |
| llama.cpp server b12823 (`llama3.2:1b`) | The same checks, with a copy of `configs/ollama.json` that points at the server |
| vLLM 0.34.0 (`Qwen2.5-0.5B-Instruct`) | The same checks, with a copy of `configs/ollama.json`; also the breaker opening while vLLM restarted and closing after one trial request |
| Hosted OpenAI-compatible APIs | NVIDIA (`moonshotai/kimi-k3.1-pro`) and Groq (`openai/gpt-oss-20b`), 2026-12-14: see [below](#hosted-apis) |
| Docker image / Compose | Built and run with Docker 29.9.3 and Compose 5.7.0: failover, streaming, `/metrics`, the Prometheus profile (3.16.0), non-root containers, the health check, and long streams draining on stop ([Shutdown](docs/operations.md#shutdown)). The published `v1.0.0` image answered requests on Intel/AMD; on ARM, emulated, only that it starts was checked |

### Hosted APIs

The check covered plain and streamed answers, with and without the usage chunk; tool calls,
plain and streamed, and the turn that sends the tool's result back; and failover from a
provider that is down, and to `mock-a` after a wrong model name or a wrong key.

Groq passed all of it in one run. NVIDIA passed over two runs, as it sometimes answered 429
(passed on to the client) or 503 (retried). Groq puts `usage` on its last answer chunk even
when the client did not ask, and the gateway passes it on.

The gateway has since moved to HTTP/1.1 only for providers. Groq passed all of it again
that way on 2026-12-24; NVIDIA has not been checked again.

Hosted APIs are optional, never needed for development, and may charge; the checks ran on
free-tier keys. `configs/hosted-optional.json` sets up the Groq model with `mock-a` as the
fallback.

## Limitations and future work

1. **Second API dialect:** an Anthropic Messages adapter, which would introduce a
   provider interface.
2. **Routing limits:** goals compare list prices only (no prompt-cache or batch prices),
   and only streams are watched for a silent target.
3. **HTTP/2 to upstreams:** would remove two goroutines per open stream, but needs a check
   that notices when the shared connection has died.
4. **OpenTelemetry tracing:** this would be the first dependency, if justified.
5. **Hot config reload, and key rotation without restart.**
6. **Multi-instance deployments:** state is per instance, so a fleet of N replicas
   multiplies per-key limits by N.

## License

[GNU Affero General Public License v3.0](LICENSE) (`AGPL-3.0-only`).
Copyright (c) 2026 surajdataknight.
