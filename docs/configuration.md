# Configuration

ModelMesh reads one JSON file (`-config path`). Fields not listed in the file take the
defaults below. **Unknown fields are rejected**, so a typo fails at startup. All
validation errors are reported together. `modelmesh -check -config file.json` validates
the file and exits.

Secrets never go in the file:

- client API keys come from the environment variable named by `auth.keys_env`, or from
  `auth.keys_file`;
- provider keys come from the environment variable named by each provider's
  `api_key_env`.

Durations are strings such as `"250ms"`, `"30s"`, or `"5m"`.

## Reference

| Field | Default | Meaning |
|---|---|---|
| `listen` | `":8080"` | Public listener |
| `admin_listen` | `"127.0.0.1:9090"` | Metrics, pprof, provider and request status, the status page. `""` disables it. A warning is logged if it is not loopback. |
| `log_level` | `"info"` | `debug`, `info`, `warn`, or `error`. At `info`, one JSON access-log line per request (no prompts or responses). |
| `hide_upstream` | `false` | `true` keeps clients from learning which provider and upstream model answered: no `X-ModelMesh-Provider` and `X-ModelMesh-Upstream-Model` headers, the answer's `model` set to the alias the client sent, and a provider's 4xx body or in-stream error event replaced by the gateway's own error (same status). Other fields a provider puts in its answers, such as `id` and `system_fingerprint`, still pass. Logs and metrics still name the provider. Each answer and stream event is decoded and re-encoded (keys sorted): about 6 µs per event, measured, against about 0.6 µs to inspect it. |
| `tls.cert_file`, `tls.key_file` | — | Enable HTTPS on the public listener |
| `auth.mode` | `"api_keys"` | `api_keys`, or `none`, which must be set explicitly and is logged as a warning |
| `auth.keys_env` | `"MODELMESH_API_KEYS"` | Comma-separated keys, each optionally `name:key`. Names appear in logs. Keys must be at least 16 characters. |
| `auth.keys_file` | — | One key (or `name:key`) per line; `#` at the start of a line or after a space starts a comment. Overrides `keys_env`. |
| `limits.max_body_bytes` | `1048576` | Request body limit (413 above it) |
| `limits.max_response_bytes` | `8388608` | Limit for non-streaming upstream bodies |
| `limits.max_event_bytes` | `1048576` | Limit for one upstream SSE event |
| `limits.max_concurrent_requests` | `2048` | Admitted requests, streams included. Above it: immediate 503. |
| `limits.admission_wait` | `"0s"` | Time to wait for a slot before shedding. 0 sheds immediately. |
| `limits.per_key_rps`, `limits.per_key_burst` | `0`, = rps | Token bucket per API key; 0 disables it |
| `timeouts.request` | `"5m"` | Overall deadline, full stream included |
| `timeouts.first_token` | `"30s"` | Streaming: from sending upstream to receiving the first event |
| `timeouts.idle` | `"30s"` | Streaming: longest wait for the next upstream event; time spent writing to the client is not counted |
| `timeouts.attempt` | `"2m"` | Non-streaming: one upstream attempt |
| `timeouts.client_write` | `"10s"` | One write to the client; ends streams to clients that stop reading |
| `timeouts.body_read` | `"10s"` | Reading the request body (408 above it); also closes the connection of a request answered without reading its body |
| `timeouts.read_header` | `"10s"` | Reading request headers |
| `timeouts.idle_conn` | `"2m"` | Keep-alive idle timeout |
| `timeouts.shutdown_grace` | `"30s"` | Drain time on SIGTERM |
| `timeouts.shutdown_delay` | `"5s"` | On SIGTERM, how long `/readyz` answers 503 while requests are still accepted, before the listener closes and `shutdown_grace` starts. `0` closes the listener at once. |
| `retry.max_attempts` | `3` | Total upstream attempts per request (1–10) |
| `retry.base_backoff`, `retry.max_backoff` | `"100ms"`, `"2s"` | Full-jitter backoff, used only when repeating an already-tried target (the same model on the same provider) |
| `retry.budget_ratio` | `0.2` | Repeat attempts allowed per request, on average |
| `retry.budget_min_per_second` | `5` | Retry-budget floor for low traffic |
| `retry.default_cooldown` | `"1s"` | Cooldown after a 429 without `Retry-After` (each model on each provider has its own) |
| `retry.max_cooldown` | `"1m"` | Cap on any `Retry-After` |
| `breaker.failure_threshold` | `5` | Consecutive failures that open a breaker (each model on each provider has its own). Streams that break after their first event are counted on their own: this many that started one after another open it too ([details](failure-semantics.md#upstream-failures-after-the-commit-point-streams)) |
| `breaker.open_duration` | `"10s"` | Time before a half-open probe |
| `breaker.half_open_probes` | `1` | Concurrent probes while half-open |
| `providers[].name` | required | `[A-Za-z0-9][A-Za-z0-9._:/-]*`, unique |
| `providers[].base_url` | required | Including the API prefix, e.g. `http://127.0.0.1:11434/v1`. No embedded credentials. |
| `providers[].api_key_env` | — | Environment variable holding the provider key. Startup fails if it is set but empty. |
| `providers[].max_concurrent` | `256` | In-flight attempts to this provider; also its idle-connection pool size |
| `providers[].price_per_1k_prompt`, `price_per_1k_completion` | — | USD per 1K tokens for every target of this provider that has no price of its own. Used for `modelmesh_estimated_cost_usd_total` and the `cheapest` goal. Write `0` for a free provider; a missing price is explained under [Routing goals](#routing-goals). A price per 1M tokens divided by 1000 gives the price per 1K ($2.50 per 1M = `0.0025`). |
| `models[].name` | required | Public alias that clients send as `model` |
| `models[].goal` | — | `fastest`, `cheapest`, or `best`: rank the targets for each request ([Routing goals](#routing-goals)). Without it the targets are tried in the order listed. |
| `models[].request_goals` | — | Goals a client may ask for by name: each one adds the model `<name>:<goal>`, listed by `/v1/models` |
| `models[].targets[]` | required | `{ "provider": …, "model": … }`. Without a goal the first is preferred and the rest are failover. |
| `models[].targets[].price_per_1k_prompt`, `price_per_1k_completion` | the provider's | This target's own price, for a provider that serves models at different prices |
| `models[].targets[].quality` | — | A whole number, higher is better, that ranks targets for `best`. Set it on every target of a model or on none. |
| `models[].targets[].timeouts` | the global ones | `{ "first_token": …, "idle": …, "attempt": … }`: this target's own timeouts, for a model slower than the others, such as a reasoning model that thinks before its first token. A field left out keeps the global value. `timeouts.request` still bounds the whole request. |

## Routing goals

Without a `goal`, a model's targets are tried in the order listed. With one, they are
ranked again for each request; every target stays in the list, behind the better ones, as
failover. A target in 429 cooldown, with its breaker open, or at `max_concurrent` is
passed over as before.

| Goal | Ranks by | Equal ones by |
|---|---|---|
| `fastest` | Expected wait | List order |
| `cheapest` | Price of this request | Expected wait |
| `best` | `quality`, highest first | Expected wait |

- **Expected wait** is learned per target (provider and model) from its own answers:
  streams by the time to the first event, non-streaming requests by the time per output
  token. A reading's weight halves every 10 s, so recent answers count most, and a timeout
  counts as the time waited. A target that has had no answers for a while looks faster
  (its number halves every 20 s), so it is tried again. Requests already in flight to a
  target raise its expected wait by an amount learned from its own answers, and so does a
  request to it that is overdue. A reading includes the time the target takes to read the
  prompt, so a target that has just answered long prompts looks slower than it is for short
  ones until those readings fade: on a test machine, a 1B model sent its first token after
  0.02 s for a 79-token prompt and after 2.45 s for one of about 20,000 tokens.
- **Price of a request** = the prompt's tokens × the prompt price + the model's average
  answer length × the completion price. The prompt's tokens are estimated from its text,
  as described under [Token accounting](failure-semantics.md#token-accounting). The average answer length is learned from the model's
  answers; it starts at 256 tokens. Only list prices are compared: prompt caching, batch
  discounts, and service tiers are not seen.
- **A missing price** counts as free when the provider's `base_url` is on this machine or
  a private network (a loopback or private address, `host.docker.internal`, or a host name
  without a dot), and as unknown otherwise. Under `cheapest`, a target with an unknown
  price is tried after every target with a known one.
- **A silent target is tried last.** A target is silent when a stream to it has waited
  longer than 5 s, or 10 times its usual time to the first event if that is longer, and
  nothing has come back from it since. It returns to its place as soon as anything comes
  back from it or that stream ends. Nothing is cut: requests already sent to it wait for
  their own timeout. Only streams are watched.

```json
{
  "name": "chat",
  "goal": "cheapest",
  "request_goals": ["fastest", "best"],
  "targets": [
    { "provider": "ollama", "model": "llama3.2:1b", "quality": 1 },
    { "provider": "hosted", "model": "small-model", "quality": 2,
      "price_per_1k_prompt": 0.00015, "price_per_1k_completion": 0.0006 },
    { "provider": "hosted", "model": "large-model", "quality": 3,
      "price_per_1k_prompt": 0.0025, "price_per_1k_completion": 0.01 }
  ]
}
```

Clients send `chat` for the cheapest target, and `chat:fastest` or `chat:best` for the
others. Metrics count all three under `chat`; the access log adds a `goal` field. A goal
that is not listed is not a model name (404).

At startup, and with `-check`, ModelMesh warns about settings that are valid but
probably mistakes: under `cheapest`, a target with an unknown price next to priced ones,
a model where no target has a known price, or two models of one provider that share only
the provider's price; under `best`, a model where no target has a `quality`.

**Local models and `timeouts.first_token`:** a local server that loads a model on first
use (such as Ollama) sends nothing until the model is in memory, and giving up during the
load stops the load. Keep `first_token` above the slowest model load: a 9B model loaded
from disk took 30 s on a test machine, and `configs/ollama.json` uses 120 s. If only some
models are that slow, set `first_token` on their targets instead
(`models[].targets[].timeouts`) and keep the global one short.

## Example files

| File | Use |
|---|---|
| `configs/local.json` | Two local `mockllm` instances with failover: the default development setup |
| `configs/bench.json` | Benchmark settings used by `scripts/bench.sh` |
| `configs/ollama.json` | A local Ollama model with a mock fallback (needs Ollama installed) |
| `configs/hosted-optional.json` | **Optional, and hosted APIs may charge**: Groq's `openai/gpt-oss-20b` (key in `GROQ_API_KEY`) with a mock fallback. Never needed for development or tests. |

## Deployment notes

- Behind a load balancer, use `/readyz` for readiness and `/healthz` for liveness. Keep
  `timeouts.shutdown_delay` longer than the load balancer takes to act on a failed
  readiness check (its check interval times the failures it waits for).
- Under a container memory limit, consider setting `GOMEMLIMIT` a little below the limit.
  At thousands of open streams, memory is mostly goroutine stacks and garbage-collector
  headroom (see `docs/benchmarks.md`).
- `GOMAXPROCS` follows cgroup CPU limits automatically from Go 1.25 onwards. On 1.24, set
  it explicitly in CPU-limited containers.
