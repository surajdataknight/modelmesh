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

## Example files

| File | Use |
|---|---|
| `configs/local.json` | Two local `mockllm` instances with failover: the default development setup |
| `configs/compose.json` | Used by `docker-compose.yml`; the image's default config |
| `configs/bench.json` | Benchmark settings used by `scripts/bench.sh` and `scripts/bench-network.sh` |
| `configs/ollama.json` | A local Ollama model with a mock fallback (needs Ollama installed) |
| `configs/hosted-optional.json` | **Optional, and hosted APIs may charge**: Groq's `openai/gpt-oss-20b` (key in `GROQ_API_KEY`) with a mock fallback. Never needed for development or tests. |

## Reference

| Field | Default | Meaning |
|---|---|---|
| `listen` | `":8080"` | Public listener |
| `admin_listen` | `"127.0.0.1:9090"` | Metrics, pprof, provider and request status, the status page. `""` disables it. A warning is logged if it is not loopback. |
| `log_level` | `"info"` | `debug`, `info`, `warn`, or `error`. At `info`, one JSON access-log line per request (no prompts or responses). |
| `hide_upstream` | `false` | `true` keeps clients from learning which provider and upstream model answered ([Hiding the upstream](#hiding-the-upstream)) |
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
| `timeouts.first_token` | `"30s"` | Streaming: from sending upstream to receiving the first event. Keep it above a local model's slowest load ([why](operations.md#with-a-real-local-model-optional)). |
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
| `retry.default_cooldown` | `"1s"` | Cooldown after a 429 that does not say how long to wait (each model on each provider has its own) |
| `retry.max_cooldown` | `"1m"` | Cap on the wait a provider asks for, except after a daily limit |
| `retry.daily_cooldown` | `"1h"` | Cooldown after a 429 that says a [daily limit](failure-semantics.md#daily-limits) is used up but not for how long. At most 24h. |
| `breaker.failure_threshold` | `5` | Consecutive failures that open a breaker (each model on each provider has its own). Streams that break after their first event are counted separately and open it too ([details](failure-semantics.md#upstream-failures-after-the-commit-point-streams)) |
| `breaker.open_duration` | `"10s"` | Time before a half-open probe |
| `breaker.half_open_probes` | `1` | Concurrent probes while half-open |
| `providers[].name` | required | `[A-Za-z0-9][A-Za-z0-9._:/-]*`, unique |
| `providers[].base_url` | required | Including the API prefix, e.g. `http://127.0.0.1:11434/v1`. No embedded credentials. |
| `providers[].api_key_env` | — | Environment variable holding the provider key. Startup fails if it is set but empty. |
| `providers[].max_concurrent` | `256` | In-flight attempts to this provider, each on its own connection (HTTP/1.1); also its idle-connection pool size |
| `providers[].price_per_1k_prompt`, `price_per_1k_completion` | — | USD per 1K tokens for every target of this provider that has no price of its own. Used for `modelmesh_estimated_cost_usd_total` and the `cheapest` goal. Write `0` for a free provider; a missing price is explained under [Routing goals](#routing-goals). A price per 1M tokens divided by 1000 gives the price per 1K ($2.50 per 1M = `0.0025`). |
| `models[].name` | required | Public alias that clients send as `model` |
| `models[].goal` | — | `fastest`, `cheapest`, or `best`: rank the targets for each request ([Routing goals](#routing-goals)). Without it the targets are tried in the order listed. |
| `models[].request_goals` | — | Goals a client may ask for by name: each one adds the model `<name>:<goal>`, listed by `/v1/models` |
| `models[].hedge_after` | `"0s"` | How long a target may take to begin its answer before a second one is asked beside it ([Hedging](#hedging)). 0 never asks two. |
| `models[].targets[]` | required | `{ "provider": …, "model": … }`. Without a goal the first is preferred and the rest are failover. |
| `models[].targets[].price_per_1k_prompt`, `price_per_1k_completion` | the provider's | This target's own price, for a provider that serves models at different prices |
| `models[].targets[].quality` | — | A whole number, higher is better, that ranks targets for `best`. Set it on every target of a model or on none. |
| `models[].targets[].timeouts` | the global ones | `{ "first_token": …, "idle": …, "attempt": … }` for this target, e.g. a reasoning model that thinks before its first token. A field left out keeps the global value; `timeouts.request` still bounds the whole request. |
| `models[].targets[].params` | — | Request fields sent to this target only, e.g. `{ "max_tokens": 8192 }`. They fill in what the client left out: a field the client sends, even as `null`, wins. `max_tokens` and `max_completion_tokens` count as one field. `model`, `messages`, `stream` and `stream_options` are refused, because the gateway sets them. |

## Hiding the upstream

With `hide_upstream: true`:

- the `X-ModelMesh-Provider`, `X-ModelMesh-Upstream-Model` and `X-ModelMesh-Moves` headers
  are not sent;
- the answer's `model` is the alias the client sent;
- a provider's 4xx body or in-stream error event is replaced by the gateway's own error
  (same status).

Other fields a provider puts in its answers, such as `id` and `system_fingerprint`, still
pass. Logs and metrics still name the provider. The cost: each answer and stream event is
decoded and re-encoded (keys sorted), about 6 µs per event, measured, against about 0.6 µs
to inspect it.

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
  - Streams are timed to the first event, non-streaming requests per output token.
  - Recent answers count most (a reading's weight halves every 10 s), and a timeout counts
    as the time waited.
  - Requests already in flight to a target, and one that is overdue, raise its expected
    wait by an amount learned from its own answers.
  - A target with no answers for a while looks faster (its number halves every 20 s), so
    it is tried again.
  - A reading includes the time to read the prompt, so a target that has just answered long
    prompts looks slower than it is for short ones until those readings fade. On a test
    machine, a 1B model sent its first token after 0.02 s for a 79-token prompt and after
    2.45 s for one of about 20,000 tokens.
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

## Hedging

With `hedge_after` on a model, a target that is slow to begin its answer gets a second one
beside it, and the client gets the answer of the first to begin:

```json
{ "name": "chat", "hedge_after": "3s", "targets": [
    { "provider": "hosted", "model": "large-model" },
    { "provider": "hosted", "model": "small-model" } ] }
```

- **One answer.** The winner gives the whole answer; nothing of the other one is sent.
- **A stream begins with its first text or tool call.** Many models send an empty event at
  once and the text much later, so events before the text are held back until a target has
  begun or no second one can win any more. That includes a reasoning model's thoughts.
- **A non-streaming answer begins when all of it is there.** Set `hedge_after` above the
  time a normal answer takes, or most requests go to two targets.
- **The second target** is the next in the request's order that has not been asked yet, is
  not cooling down, has no open breaker and has a free slot. There is at most one per
  request. It counts toward `retry.max_attempts` and spends a token of the retry budget,
  so hedging cannot double the load when a provider slows down under heavy traffic.
- **The slow target is not cut off when it loses.** It goes on, unseen, within its own
  timeouts: until its whole non-streaming answer, or until a stream sends text, a tool call
  or, after an empty first event, one more event. That is how its circuit breaker tells a
  slow model from one that never answers. A second target that loses is cancelled.
- **It costs more.** Both providers may charge for the request and count it toward a daily
  limit. The tokens of the one that lost are in no metric, so `modelmesh_tokens_total` and
  the estimated cost are too low with hedging.

## Startup warnings

At startup, and with `-check`, ModelMesh warns about settings that are valid but probably
mistakes: a `hedge_after` with no second target to ask; under `cheapest`, a target with an
unknown price next to priced ones, a model where no target has a known price, or two
models of one provider that share only the provider's price; under `best`, a model where
no target has a `quality`.
