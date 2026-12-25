# API

ModelMesh exposes a **subset** of the OpenAI Chat Completions API. Point an OpenAI SDK at
`http://<host>:8080/v1` and use a ModelMesh key as the API key.

```python
from openai import OpenAI
client = OpenAI(base_url="http://127.0.0.1:8080/v1", api_key="sk-dev-local-key")
for chunk in client.chat.completions.create(
        model="fast", messages=[{"role": "user", "content": "hi"}], stream=True):
    print(chunk.choices[0].delta.content or "", end="")
```

## Endpoints

| Method and path | Auth | Purpose |
|---|---|---|
| `POST /v1/chat/completions` | Bearer key | Chat completion, streaming or not |
| `GET /v1/models` | Bearer key | Lists the configured model **aliases**, and the `<alias>:<goal>` names added by `request_goals` |
| `GET /healthz` | none | Liveness (always 200 while the process runs) |
| `GET /readyz` | none | Readiness (503 while shutting down: for `timeouts.shutdown_delay`, before the listener closes) |

Admin listener (`admin_listen`, loopback by default):

| Path | Purpose |
|---|---|
| `GET /` | [Status page](operations.md#status-page): the two `/admin` endpoints below, drawn as tables and refreshed every second |
| `GET /metrics` | [Prometheus metrics](operations.md#metrics) |
| `GET /admin/providers` | Provider state now |
| `GET /admin/requests` | Counts since start, and the last 50 requests |
| `/debug/pprof/*` | Go profiling |

`/admin/providers` gives, for each provider, the breaker state of each model (`breakers`),
the seconds left in each model's 429 cooldown (`cooldown_seconds`) and the in-flight
requests; and the retry-budget balance.

`/admin/requests` gives, since start:

- `models`: requests, successes, retries and failovers per configured model (the same
  counters as `/metrics`);
- `answers`: answers given, per configured provider;
- `requests`: the last 50 finished requests, newest first, with model, outcome, status,
  provider, attempts, retries, failovers, time to first byte, duration, tokens, cost and
  error code. Never prompt or answer text.

## What the gateway guarantees, and what it passes through

ModelMesh **acts on** these request fields:

| Field | Behavior |
|---|---|
| `model` | Required, non-empty string. Must be a configured alias, or the response is 404. Rewritten to the target's upstream model name. |
| `messages` | Required, non-empty array of objects, each with a non-empty string `role`. Content is **not** validated by the gateway. |
| `stream` | Optional boolean. |
| `stream_options.include_usage` | Optional; allowed only when `stream` is true. The gateway always requests usage upstream, and strips the usage chunk unless the client asked for it. |

**Every other field** (`temperature`, `max_tokens`, `tools`, `response_format`, vendor
extensions, …) is forwarded with its value unchanged. The body is encoded again, so
spacing, key order, and string escapes may differ from what the client sent. Whether a
field works depends on the upstream. The gateway doesn't claim universal compatibility.

A target can add fields of its own (`params` in the [configuration](configuration.md#reference)).
They fill in what the client left out and never replace a field it sent. `max_tokens` and
`max_completion_tokens` count as one field here.

## Not supported

- The Responses, Assistants, Embeddings, Images, Audio, Realtime, and legacy Completions
  APIs.
- Translation between dialects. Every upstream must speak OpenAI Chat Completions.
- Request or response caching, guardrails, and prompt storage.

## Response headers

| Header | Meaning |
|---|---|
| `X-Request-Id` | The client's value, if it is a valid ID of up to 64 characters (`[A-Za-z0-9._-]`); otherwise generated. Forwarded upstream. |
| `X-ModelMesh-Provider` | The provider that served the response (not sent with `hide_upstream`) |
| `X-ModelMesh-Upstream-Model` | The upstream model name used (not sent with `hide_upstream`) |
| `X-ModelMesh-Moves` | The models passed over for this answer and why, in order ([below](#why-another-model-answered)); absent when there are none (not sent with `hide_upstream`; successful answers only) |
| `X-ModelMesh-Attempts` | Upstream attempts made, including failed ones and a second target asked by [`hedge_after`](configuration.md#hedging) (successful answers only) |
| `Retry-After` | On 429 responses, and on 503 `gateway_overloaded` and `no_available_provider` |

### Why another model answered

`X-ModelMesh-Moves: large-model|slow, small-model|used up` means that `large-model` was
too slow and `small-model` was not asked, because its daily limit is used up. Each model is
listed once, with its first reason:

| Reason | The model |
|---|---|
| `busy` | could not be reached, answered with a server error (408, a 5xx other than 504, or an error inside a 200), or its provider has no free slot (`max_concurrent`) |
| `slow` | had not begun its answer after `hedge_after`, ran into `first_token`, `idle` or `attempt`, or its provider answered 504 |
| `full` | is over a rate limit that is not a daily one |
| `used up` | is over its [daily limit](failure-semantics.md#daily-limits), or its account is out of credit |
| `resting` | has an open circuit breaker |
| `failed` | failed in another way: refused the gateway's key, is unknown to the provider, or sent a broken answer |

A model that failed once and then gave the answer itself is not listed.

## Errors

Errors before the [commit point](failure-semantics.md) (before any of the answer has been
sent) use the OpenAI error envelope:

```json
{"error": {"message": "…", "type": "upstream_error", "param": null, "code": "upstream_error"}}
```

| Status | `code` | When |
|---|---|---|
| 400 | `invalid_request` | Invalid JSON or invalid `model` / `messages` / `stream` / `stream_options` (`param` names the field) |
| 401 | `missing_api_key`, `invalid_api_key` | Authentication |
| 404 | `model_not_found` | Unknown alias |
| 404 | `not_found` | Unknown path |
| 408 | `body_read_timeout` | Request body slower than `timeouts.body_read` |
| 413 | `request_too_large` | Body over `limits.max_body_bytes` |
| 429 | `rate_limit_exceeded` | Per-key rate limit |
| 429 | `upstream_rate_limited` | Every target is cooling down after a 429 |
| 429 | `insufficient_quota` | Every target is cooling down because its [daily limit](failure-semantics.md#daily-limits), or its account's credit, is used up |
| 4xx | (the upstream's own JSON body; `upstream_rejected_request` when that body is not JSON, or with `hide_upstream`) | Upstream rejected the request as invalid; forwarded, not retried |
| 502 | `upstream_error`, `upstream_unreachable`, `upstream_interrupted`, `upstream_malformed_response`, `upstream_auth_failed`, `upstream_model_not_found` | Upstream failure after all attempts (`upstream_auth_failed`: the provider refused the gateway's key, or the account or key is out of credit) |
| 502 | `upstream_response_too_large` | Non-streaming upstream body over `limits.max_response_bytes`; not retried |
| 503 | `gateway_overloaded` | Over `limits.max_concurrent_requests` |
| 503 | `no_available_provider` | No target can be tried: each has an open breaker, is at capacity, or is cooling down after a 429 (if all are cooling down: 429) |
| 503 | `gateway_shutdown` | The shutdown grace period ended before the answer started |
| 504 | `upstream_timeout`, `upstream_stalled`, `request_timeout` | Timeouts |

Errors after the commit point (streams) arrive as one final SSE event with the same
envelope, and the stream closes **without** `[DONE]`. See
[failure-semantics.md](failure-semantics.md).
