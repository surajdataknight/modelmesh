# Operations

## Running locally

Build, start the two mocks and the gateway, and send a request as in the README's
[Quick start](../README.md#quick-start). `make run-mocks` runs both mocks in one terminal.

Change mock behavior live, for example to make mock-a fail 30% of the time:

```sh
curl -X PUT localhost:9001/_mock/profile -d '{"error_rate":0.3}'
curl localhost:9001/_mock/stats
```

Or open the mock's own page, http://127.0.0.1:9001/: its buttons switch it between
healthy, fail (an HTTP error for every request), slow (first token after 3 s) and hang
(never answers), each applied to the profile it started with, and it shows the counters
of `/_mock/stats`. `PUT /_mock/fault` with `{"fault":"hang"}` (or `none`, `fail`, `slow`)
does the same from a script.

## Status page

Watch it live on the status page at http://127.0.0.1:9090/ (admin listener): each
model's circuit breaker and 429 cooldown, in-flight calls per provider, the retry budget,
request and failover counts per model, a chart of the last minute (answers per second
by provider, failed requests per second), and the last 50 requests. It reads
`/admin/providers` and `/admin/requests` ([api.md](api.md)).

### With a real local model (optional)

[Ollama](https://ollama.com) serves an OpenAI-compatible API on `:11434/v1`.

1. Install it and pull a small model (`ollama pull llama3.2:1b`).
2. Run `make build`, then `make run-mocks` in one terminal (the fallback) and, in another:

   ```sh
   MODELMESH_API_KEYS=dev:sk-dev-local-key bin/modelmesh -config configs/ollama.json
   ```

3. Send the [Quick start](../README.md#quick-start) request with `"model":"local"`. It goes
   to Ollama first and falls back to mock-a.

Use a local model: Ollama's cloud models need a sign-in. A small model on CPU is slow, which
is fine for a realism check but not for benchmarks: those use the mock, so that they measure
the gateway and not the model.

**Local models and `timeouts.first_token`:** a local server that loads a model on first
use (such as Ollama) sends nothing until the model is in memory, and giving up during the
load stops the load. Keep `first_token` above the slowest model load: a 9B model loaded
from disk took 30 s on a test machine, and `configs/ollama.json` uses 120 s. If only some
models are that slow, set `first_token` on their targets instead
(`models[].targets[].timeouts`) and keep the global one short.

## Metrics

All metrics are on the admin listener at `/metrics`. Label values come only from
configuration or fixed enums, so cardinality is bounded.

| Metric | Type | Labels |
|---|---|---|
| `modelmesh_requests_total` | counter | `model`, `outcome` (`success`, `bad_request`, `model_not_found`, `rate_limited`, `overloaded`, `upstream_client_error`, `upstream_error`, `upstream_rate_limited`, `timeout`, `interrupted`, `client_closed`, `slow_client`, `shutdown`) |
| `modelmesh_request_duration_seconds` | histogram | `model`, `stream` |
| `modelmesh_time_to_first_byte_seconds` | histogram | `model` (TTFT, as seen by the client, for streams) |
| `modelmesh_upstream_attempts_total` | counter | `provider`, `result` (`unused`: another target answered first) |
| `modelmesh_upstream_first_event_seconds` | histogram | `provider` |
| `modelmesh_provider_skips_total` | counter | `provider`, `reason` (`cooldown`, `breaker_open`, `saturated`) |
| `modelmesh_failovers_total`, `modelmesh_retries_total` | counter | `model` |
| `modelmesh_hedges_total` | counter | `model` (second targets asked by `hedge_after`) |
| `modelmesh_retry_budget_exhausted_total` | counter | — |
| `modelmesh_retry_budget_tokens` | gauge | — |
| `modelmesh_load_shed_total` | counter | `reason` (`concurrency`, `key_rate_limit`) |
| `modelmesh_auth_failures_total` | counter | — |
| `modelmesh_inflight_requests`, `modelmesh_inflight_streams` | gauge | — |
| `modelmesh_provider_inflight` | gauge | `provider` |
| `modelmesh_breaker_state` | gauge | `provider`, `model` (0 closed, 1 half-open, 2 open) |
| `modelmesh_breaker_transitions_total` | counter | `provider`, `model`, `to` |
| `modelmesh_tokens_total` | counter | `model`, `provider`, `kind` (prompt/completion), `source` (reported/estimated) |
| `modelmesh_estimated_cost_usd_total` | counter | `model`, `provider` (only when prices are configured) |
| `go_goroutines`, `go_heap_objects_bytes`, `go_gc_cycles_total`, `go_heap_allocs_bytes_total` | gauge/counter | — |
| `process_cpu_seconds_total`, `process_resident_memory_bytes` | counter/gauge | Linux only |

`docker compose --profile observability up` starts a Prometheus server (Apache-2.0)
that scrapes the gateway.

## Logs

At `info`, ModelMesh writes one JSON line per request to stdout:

```json
{"time":"…","level":"INFO","msg":"request","request_id":"1b2b02c238ff70b0","model":"fast","stream":false,
 "outcome":"success","status":200,"attempts":2,"duration_ms":51.886,"key":"dev","provider":"mock-b",
 "upstream_model":"mock-small","ttfb_ms":51.88,"prompt_tokens":1,"completion_tokens":4,
 "usage_source":"reported","retries":0,"failovers":1}
```

Prompts, completions, and key values are never logged; the `key` field is the key's
configured name. A request to a model with a goal also has a `goal` field, and one that
asked a second target because the first was slow has `hedges`. Breaker
transitions are logged with `provider` and `model`, at `warn` when a breaker opens and
at `info` when it closes.
Rejected provider credentials (401/403) and a provider account or key that is out of
credit (402) are logged at `error`.

## Profiling

```sh
go tool pprof http://127.0.0.1:9090/debug/pprof/profile?seconds=20   # CPU
go tool pprof http://127.0.0.1:9090/debug/pprof/heap                 # memory
curl 'http://127.0.0.1:9090/debug/pprof/goroutine?debug=1' | head    # goroutines
```

## Security

### Included

- **Client authentication.** Bearer API keys, required unless `auth.mode` is explicitly
  `none`.
  - Keys must be at least 16 characters.
  - They are compared as SHA-256 digests in constant time, against every configured key.
  - They come from an environment variable or a file, never from the config file.
- **Provider credentials.** These come from environment variables only and are sent only
  to the configured base URL. The upstream client never follows redirects, and the
  client's own `Authorization` header is never forwarded; a test covers this.
- **No SSRF surface.** Upstream URLs come only from configuration, and clients cannot
  influence where the gateway connects.
- **Bounded inputs.** Request bodies (`max_body_bytes`), upstream events
  (`max_event_bytes`), non-streaming upstream bodies (`max_response_bytes`), header
  sizes, header and body read deadlines, and request IDs (validated before being echoed
  or forwarded) all have limits.
- **Abuse limits.** There is a per-key token bucket, a global concurrency limit with
  immediate shedding, and per-provider concurrency limits.
- **Admin isolation.** Metrics, pprof, provider and request status, and the status page
  are on a separate listener
  bound to `127.0.0.1` by default; a warning is logged otherwise.
- **TLS.** Optional native TLS (`tls.cert_file`, `tls.key_file`), served over HTTP/1.1
  only. Otherwise bind to localhost or terminate TLS in front of the gateway.

### Not included (future work)

- per-key model allow-lists;
- key rotation without restart;
- mTLS to providers;
- audit logging;
- tenant isolation (out of scope: ModelMesh is a single-team gateway).

## Shutdown

Send SIGTERM. For `timeouts.shutdown_delay` (default 5 s), `/readyz` answers 503 while
requests are still accepted, so a load balancer can see it and stop sending traffic.
Then the listener closes, and in-flight requests have `timeouts.shutdown_grace` to
finish. Streams still open after that receive a `gateway_shutdown` error event. A second
SIGTERM exits immediately.

Behind a load balancer, use `/readyz` for readiness and `/healthz` for liveness. Keep
`timeouts.shutdown_delay` longer than the load balancer takes to act on a failed readiness
check (its check interval times the failures it waits for).

In a container, set the runtime's stop timeout to at least `shutdown_delay` plus
`shutdown_grace` plus 3 seconds (to send the final events and close the admin listener), or
long streams are cut; Docker's default is shorter. `docker-compose.yml` sets
`stop_grace_period: 40s`; with `docker run`, pass `--stop-timeout 40` (more if you raise
either setting).

## Container image

`docker build .` builds the gateway image: `modelmesh` and the files in `configs/` on an
empty base, running as user 65532. The `mock` target (`docker build --target mock .`)
holds only `mockllm`, for the two mocks in `docker-compose.yml`.

Each release is also published for Intel/AMD and ARM. To run it with your own config,
`my.json` in the current folder:

```sh
docker run --rm --stop-timeout 40 -p 127.0.0.1:8080:8080 \
  -e MODELMESH_API_KEYS=dev:sk-dev-local-key \
  -v "$PWD/my.json:/etc/modelmesh/my.json:ro" \
  ghcr.io/surajdataknight/modelmesh:latest -config /etc/modelmesh/my.json
```

An address on `127.0.0.1` cannot be reached from outside the container. If the config sets
`listen` to one, as `configs/local.json` does, change it to `0.0.0.0:8080`. For the status
page, set `admin_listen` to `0.0.0.0:9090` and add `-p 127.0.0.1:9090:9090`. Pass each
provider's key with another `-e`.

The image has no shell or curl, so its health check runs
`modelmesh -probe http://127.0.0.1:8080/readyz` every 10 s; `-probe` exits 0 on a 200,
else 1. If the config listens on another port or uses TLS, set the check in Compose to
`["CMD", "/usr/local/bin/modelmesh", "-probe", "<url>"]`, for example the admin
listener's `/healthz`, which is always plain HTTP. `docker run --health-cmd` needs a shell,
so it does not work with this image.

Under a container memory limit, consider setting `GOMEMLIMIT` a little below the limit. At
thousands of open streams, memory is mostly goroutine stacks and garbage-collector headroom
(see [benchmarks.md](benchmarks.md#3-many-open-streams)). `GOMAXPROCS` follows cgroup CPU
limits automatically from Go 1.25 onwards; on 1.24, set it explicitly in CPU-limited
containers.
