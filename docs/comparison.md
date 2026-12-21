# Comparison with LiteLLM and Bifrost

ModelMesh, LiteLLM and Bifrost measured on the same machine, against the same mock
providers, under the same load, each gateway with one CPU. All numbers below were
**measured** on 2026-12-05. The raw results (one JSON line per run) and the summary of
every test are in
[`benchmark-results/2026-12-05-compare/`](benchmark-results/2026-12-05-compare/). To
rerun the comparison, or rebuild the summary from the raw results:

```sh
scripts/compare.sh                # everything, 5 rounds (~5.5 hours)
scripts/compare.sh quick          # 1 round of short runs (~25 minutes), to check the setup
scripts/compare.sh summary docs/benchmark-results/2026-12-05-compare
```

These are measurements of one machine, not universal performance claims. Each gateway
uses the logging and runtime settings its documentation gives for production, and all
three get the same timeouts and retries where they have the setting. What they still
differ in is listed under [Gateway settings](#gateway-settings). Read it and the
[limitations](#limitations) before quoting any number.

## Summary

Median of 5 rounds. "Added" is the gateway's time to first token minus that of the same
load sent straight to the mock.

| Test | ModelMesh | LiteLLM | Bifrost |
|---|---|---|---|
| Idle: CPU / memory | < 0.01% / 10 MB | 0.13% / 1,061 MB | 0.10% / 219 MB |
| Overhead, 10/s: TTFT added, CPU per request | +0.34 ms, 0.58 ms | +25 ms, 37.2 ms | +1.8 ms, 2.66 ms |
| Overhead, 200/s: TTFT added, CPU per request | +0.14 ms, 0.39 ms | not run | +1.3 ms, 2.10 ms |
| Capacity run on one CPU, instant mock: rate, CPU used | 2,145/s, 72% | 23/s, 80% | 408/s, 81% |
| Capacity run on one CPU, realistic streams: rate, CPU used | 458/s, 76% | 14/s, 78% | 124/s, 79% |
| Faults, 150/s: requests served | 97.0% | not run | 97.0% |
| Dead provider, 10/s: TTFT p50 | 52 ms | 2,087 ms | 2,053 ms |
| 4x overload, limit 60: served, TTFT p99 | 25% (rest 503), 53 ms | 25% (rest 503), 109 ms | 100% (no limit), 55 ms |
| 4x overload, limit 1,000: served, TTFT p50, memory | 25% (rest 503), 52 ms, 119 MB | not run | 61%, 10.9 s, 2,929 MB |

## Environment and method

| | |
|---|---|
| Machine | Intel Core i5-12400F (6 cores, 12 threads), Windows 11, Docker Desktop 29.9.3 (WSL2, 6 CPUs, 6.2 GB) |
| Versions | ModelMesh at `0249587` (Go 1.27.3, `CGO_ENABLED=0`); LiteLLM v1.112.1 and Bifrost v2.8.0, both from their published images, pinned by digest in `scripts/compare.sh` |
| Isolation | All containers share one network namespace with no outside access (`--network none`): gateways reach only the mocks |
| Placement | Docker `--cpuset-cpus`: the gateway alone on CPU 5; both mocks on CPUs 0-1; `loadgen` on 2-3; the measuring helper on 4 |
| Load | `loadgen`, **open loop**: requests start on a fixed schedule whatever the server does, and every latency is measured from the scheduled start (no coordinated omission) |
| Baseline | Every set of gateway runs is paired with the same load sent **directly to the mock**, in the same round |
| Repetitions | 5 rounds. Each run starts fresh mocks and a fresh gateway, warms it up for 10 s, then measures 60 s. The gateway order rotates each round. Tables show the median, with [min-max] in `summary.md` |
| Gateway CPU | The gateway container's cgroup CPU time over the run (`usage_usec`: every process and thread), divided by the requests served |
| Gateway memory | Peak resident memory (`VmHWM`), summed over the gateway container's processes |
| TTFT | Time to the first SSE event the client receives |
| Correctness | Before the runs, 200 streams through each gateway were compared word for word with what the mock sent: all correct for all three |

Load levels: **light**, 10 requests per second, for all three gateways; **heavy**, for
ModelMesh and Bifrost only, at a rate that keeps Bifrost under about 60% of its CPU (200/s;
realistic streams 60/s; faults 150/s). LiteLLM has no heavy level: at about 37 ms of CPU
per request it would need about 7 CPUs for 200/s. Its own limit is measured under
[capacity](#3-capacity-on-one-cpu) instead.

## Gateway settings

The config files are in [`configs/compare/`](../configs/compare/).

| | ModelMesh | LiteLLM | Bifrost |
|---|---|---|---|
| Process | one | `proxy` (the image default), 1 worker | one |
| Logging | `info`: one JSON line per request | `LITELLM_LOG=ERROR`, `json_logs`: none per request | `info`, `LOG_STYLE=json`: one line per request |
| Stores | none | none (no database) | SQLite config store (needed to check keys), log store off |
| API key check | yes | yes (master key) | yes (virtual key) |
| Go runtime | defaults | n/a | `GOGC=200`, as its production guide advises |
| First-token limit | 2 s | 2 s | 2 s on the first provider (routing rule); see below for the last |
| Limit on gaps between events | 5 s | 2 s (the same setting) | 5 s |
| Whole-request limit | 2 min | no such setting for streams | no such setting for streams |
| Retries | one try per provider, then the fallback | the same (`num_retries: 0`) | the same (`max_retries: 0`) |
| Dead-provider handling | breaker: 5 failures, open 5 s | cooldown, defaults | none in the open-source build |
| Overload limit | `max_concurrent_requests` | `max_in_flight_requests_per_worker`, no queue | no limit on open streams; `drop_excess_requests: true` |
| Stream size vs direct | the same | 13% smaller | about 3x (`extra_fields` in every chunk, the default) |

### Differences that could not be removed

- **Limits.** LiteLLM has one setting (`stream_timeout`) for the first token and for every
  later gap, so both are 2 s. Bifrost's first-token limit (`ttft_timeout_ms`) exists only
  on routing-rule targets and never cuts the last provider tried; there its 5 s idle limit
  also covers the wait for the first token. Only ModelMesh stops a stream at 2 minutes:
  LiteLLM's `timeout` did not cut a 150 s stream in a separate check, and Bifrost's
  `default_request_timeout_in_seconds` covers only the wait for the response headers. No
  test here comes near 2 minutes.
- **Retries.** LiteLLM retries a provider twice by default; that is turned off here so all
  three try each provider once.
- **Dead provider.** Bifrost's circuit breaker is an Enterprise feature; the open-source
  build has none. LiteLLM's cooldown is on, but see
  [the dead-provider test](#5-dead-provider) for why it never triggers here.
- **Overload.** Bifrost limits workers per provider, but a worker hands an open stream
  back and takes the next request, so open streams are not limited.
  `drop_excess_requests` only rejects what overflows its queue.
- **Logging.** ModelMesh and Bifrost write one line per request at their production
  level, LiteLLM none.
- **Key check.** Bifrost checks virtual keys only with its config store on. In a separate
  short check that cost it about 16% more CPU per request and 33 MB.
- **Stream size.** Bifrost adds `extra_fields` to every chunk by default. Its
  `extra_fields_placement: headers` brings streams down to 1.3x direct size; in a separate
  short check it made no measurable difference to CPU, latency or memory.
- **LiteLLM mode.** LiteLLM's `gateway` mode measured the same speed and CPU as `proxy`
  in a separate short check, with 8 MB less memory.

## 1. Gateway overhead (instant mock, 64-token streams)

The mock answers instantly, so almost everything measured is gateway work plus loopback
networking.

| Rate | | TTFT p50 | TTFT p99 | Total p99 | CPU per request | Busy | Peak memory |
|---|---|---|---|---|---|---|---|
| 10/s | direct | 1.11 ms | 1.6 ms | 2 ms | | | |
| | ModelMesh | 1.45 ms | 2.1 ms | 2 ms | 0.58 ms | 0.6% | 13 MB |
| | LiteLLM | 26.15 ms | 37.6 ms | 47 ms | 37.2 ms | 36.6% | 1,060 MB |
| | Bifrost | 2.90 ms | 4.3 ms | 5 ms | 2.66 ms | 2.6% | 218 MB |
| 200/s | direct | 0.82 ms | 1.5 ms | 2 ms | | | |
| | ModelMesh | 0.96 ms | 1.6 ms | 2 ms | 0.39 ms | 7.6% | 14 MB |
| | Bifrost | 2.13 ms | 4.9 ms | 6 ms | 2.10 ms | 41.3% | 232 MB |

- At the same load, Bifrost uses about 4.6x and LiteLLM about 64x the CPU per request of
  ModelMesh (10/s); at 200/s Bifrost uses about 5.4x.
- CPU per request falls as the rate rises (fixed work is spread over more requests), so
  compare gateways only at the same rate.
- Every request succeeded in every run.

## 2. Realistic streams

The mock waits 200 to 300 ms before the first token, then sends 100 tokens at 50 per
second (about 2.3 s per stream).

| Rate | | TTFT p50 | TTFT p99 | Total p99 | CPU per request | Busy | Peak memory |
|---|---|---|---|---|---|---|---|
| 10/s | direct | 248.5 ms | 300.2 ms | 2,353 ms | | | |
| | ModelMesh | 247.5 ms | 300.5 ms | 2,349 ms | 3.26 ms | 3.1% | 14 MB |
| | LiteLLM | 269.6 ms | 338.8 ms | 2,392 ms | 59.6 ms | 56.6% | 1,069 MB |
| | Bifrost | 248.1 ms | 301.2 ms | 2,354 ms | 9.92 ms | 9.4% | 209 MB |
| 60/s | direct | 250.9 ms | 300.3 ms | 2,351 ms | | | |
| | ModelMesh | 251.8 ms | 300.6 ms | 2,345 ms | 1.80 ms | 10.3% | 26 MB |
| | Bifrost | 253.0 ms | 301.8 ms | 2,347 ms | 6.63 ms | 37.8% | 264 MB |

- With real first-token delays, ModelMesh and Bifrost add less than the mock's own
  jitter at these rates; LiteLLM adds about 21 ms at the median and 39 ms at p99.

## 3. Capacity on one CPU

The rate at which each gateway keeps its CPU about 80% busy: estimated from the CPU per
request measured above (with the idle CPU taken out), measured once for 30 s at that rate
(CPU per request falls as load rises), then run for 5 rounds at the calibrated rate.
"Per full CPU" is the rate divided by the share of the CPU used, a straight-line estimate.

| | Rate | Busy | TTFT p99 (direct) | Peak memory | Per full CPU |
|---|---|---|---|---|---|
| **Instant mock** | | | | | |
| ModelMesh | 2,145/s | 72% | 2.4 ms (1.5) | 15 MB | ~2,970/s |
| LiteLLM | 23/s | 80% | 41.1 ms (1.6) | 1,061 MB | ~29/s |
| Bifrost | 408/s | 81% | 24.5 ms (1.4) | 297 MB | ~505/s |
| **Realistic streams** | | | | | |
| ModelMesh | 458/s | 76% | 304.6 ms (300.2) | 127 MB | ~600/s |
| LiteLLM | 14/s | 78% | 377.8 ms (299.9) | 1,072 MB | ~18/s |
| Bifrost | 124/s | 79% | 341.0 ms (300.3) | 384 MB | ~158/s |

- Every request succeeded in every capacity run.
- ModelMesh's instant-mock run reached only 72%: its CPU per request kept falling as the
  rate rose (0.34 ms at 2,145/s), so its 80% point is about 2,370/s by the same estimate,
  not measured. One of its 5 rounds had a TTFT p99 of 37 ms; the others 1.7-3.0 ms.
- At 458/s with 2.3 s streams, ModelMesh holds about 1,000 open streams.

## 4. Faults

mock-a fails 20% of requests with a 503 before the first token, cuts 2% of streams and
stalls another 2% after the first token. mock-b is healthy. The model has mock-a first and
mock-b as its fallback.

| Rate | | Served | Lost | TTFT p99 | CPU per request | Peak memory |
|---|---|---|---|---|---|---|
| 10/s | direct (mock-a) | 73.3% | 503s, cuts, stalls | 52.4 ms | | |
| | ModelMesh | 96.5% | 50 cut + 55 stalled | 52.8 ms | 2.68 ms | 14 MB |
| | LiteLLM | 96.3% | 50 `500` + 60 `408` | 97.2 ms | 48.7 ms | 1,065 MB |
| | Bifrost | 96.3% | 110 error events | 53.5 ms | 6.90 ms | 222 MB |
| 150/s | direct (mock-a) | 76.8% | 503s, cuts, stalls | 52.3 ms | | |
| | ModelMesh | 97.0% | 635 cut + 710 stalled | 52.7 ms | 1.20 ms | 19 MB |
| | Bifrost | 97.0% | 1,345 error events | 59.3 ms | 4.05 ms | 247 MB |

- All three send every failure before the first token on to mock-b. What they lose are
  streams that break after the first token: none of them retries those, because the
  client has already received part of the answer.
- A stalled stream is cut after 5 s of silence by ModelMesh and Bifrost, after 2 s by
  LiteLLM (its single limit).
- At 10/s ModelMesh's breaker also skipped mock-a for some requests (550 of 600 sent
  there, against 600 for the others), so slightly fewer of its streams met a fault.
- The faults test was first run at 200/s, where Bifrost used 67% of its CPU, more than
  the ~60% this comparison allows for its heavy level; it was rerun at 150/s after the
  other tests. Both runs are in the raw results: `fault-heavy` is 200/s and
  `fault-heavy150` is 150/s. (`scripts/compare.sh` runs it at 150/s under the name
  `fault-heavy`.)

## 5. Dead provider

mock-a accepts connections and never answers. mock-b is healthy. The model has mock-a
first and mock-b as its fallback; the first-token limit is 2 s.

| Rate | | Sent to mock-a | TTFT p50 | TTFT p99 | Total p99 | Peak memory |
|---|---|---|---|---|---|---|
| 10/s | ModelMesh | 9 of 600 | 51.6 ms | 2,052 ms | 2,152 ms | 14 MB |
| | LiteLLM | 600 of 600 | 2,087 ms | 2,126 ms | 2,237 ms | 1,066 MB |
| | Bifrost | 600 of 600 | 2,053 ms | 2,055 ms | 2,155 ms | 223 MB |
| 200/s | ModelMesh | 9 of 12,000 | 51.3 ms | 52.5 ms | 163 ms | 50 MB |
| | Bifrost | 12,000 of 12,000 | 2,053 ms | 2,061 ms | 2,166 ms | 486 MB |

- **ModelMesh:** the breaker opens after 5 failures and lets one probe through after 5 s;
  the probe waits the 2 s limit and fails, so the breaker opens again. About 9 requests a
  minute pay the 2 s; the rest go straight to mock-b.
- **Bifrost:** with no breaker, every request waits 2 s on mock-a before its fallback.
- **LiteLLM:** its cooldown never triggers here. With `allowed_fails` unset, LiteLLM
  v1.112.1 cools down a model group with a single deployment only when every request in
  the current minute failed **and** there were at least 1,000 of them
  (`SINGLE_DEPLOYMENT_TRAFFIC_FAILURE_THRESHOLD`, `router_utils/cooldown_handlers.py`);
  10/s is 600 a minute. Setting `allowed_fails` would change this; it was not measured.

## 6. Load shedding

New 10-second streams arrive at about 4x what the limit admits. **Small:** limit 60, 24
new streams per second (about 240 open if all were admitted), all three gateways. **Big:**
limit 1,000, 400 per second (about 4,000 open), ModelMesh and Bifrost. CPU and memory are
measured while the open streams are steady.

| Level | | Served | Turned away or failed | TTFT p50 / p99 | Busy | Peak memory |
|---|---|---|---|---|---|---|
| Small | ModelMesh | 25% | 75% immediate 503 | 51.8 / 53.2 ms | 2.4% | 17 MB |
| | LiteLLM | 25% | 75% immediate 503 | 70.9 / 108.9 ms | 36.0% | 1,086 MB |
| | Bifrost | 100% | none (no limit) | 52.4 / 55.3 ms | 19.7% | 307 MB |
| Big | ModelMesh | 25% | 75% immediate 503 | 51.6 / 61.6 ms | 22.0% | 119 MB |
| | Bifrost | 61% | 34% error event in the stream, 5% not done in 30 s, 0.3% `502` | 10.9 s / 23.8 s | 99.9% | 2,929 MB |

- ModelMesh and LiteLLM were given the same limit and no queue, so excess requests get an
  immediate 503 and admitted streams keep their normal latency.
- Bifrost admits every stream. At the small level that costs it memory but nothing else;
  at the big level it runs out of its CPU, and first tokens take seconds.

## 7. Idle

60 s with no traffic, after a 10 s warm-up.

| | CPU | Peak memory |
|---|---|---|
| ModelMesh | < 0.01% | 10 MB |
| LiteLLM | 0.13% | 1,061 MB |
| Bifrost | 0.10% | 219 MB |

## Limitations

- **One machine.** Docker Desktop's 6 CPUs are threads of a 6-core CPU, so two of them may
  share a core. Interrupt work is counted against whichever process was running.
- **One CPU per gateway.** Nothing here says how each gateway spreads over many CPUs.
- **Run to run.** Rounds of the same test mostly fall within 10% of each other in CPU per
  request, a few further (each test's range is in `summary.md`); the same setup measured
  hours apart has differed by about 11%. Only numbers from this
  one session are compared, and they will not match [benchmarks.md](benchmarks.md) (other
  machine, other Go version).
- **Another program on the host.** From partway through the fourth round, another
  program ran on the Windows host, outside Docker. 12 of the 46 runs after it started differ by more than
  10% from the earlier rounds of the same test, against 15 of 119 among the earlier runs,
  in both directions. Medians of the first three rounds and of all five differ by at most
  12%. All capacity runs came after it started.
- **The rig was never the limit.** The busiest of the mock and load-generator CPUs was at
  most 41% busy, and a low-priority spinner on the gateway's CPU found no other work there before
  and after the runs.
- **Mocks, not models.** The providers are mocks that send fixed words at set speeds;
  real providers add their own delays and failures.
- **The tools come from this repository.** `loadgen` and `mockllm` are ModelMesh's own;
  all three gateways passed the same correctness check with them.
