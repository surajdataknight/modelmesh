# Failure semantics

This is ModelMesh's behavioral contract. The last column names the tests that pin each
row. They are in `internal/gateway/*_test.go`, except `TestInspectChunk` (`internal/api`),
`TestReaderEventTooLarge` (`internal/sse`), `TestSilentConnectionDoesNotBlockProvider` and
`TestKeepAliveFindsDeadConnections` (`internal/provider`), and `TestBreakerBrokenStreams` and
`TestBreakerProbeStream` (`internal/resilience`).

**Commit point**: the moment the gateway sends response headers and the first
upstream event (for streams) or the full validated body (for non-streaming requests).
Before it, failures are invisible to the client and may be retried or failed over. After
it, failures arrive in-band and are never retried.

`first_token`, `idle`, and `attempt` below are the target's own values where it sets them
(`models[].targets[].timeouts`), else the global ones (`TestTargetTimeoutsReplaceGlobalOnes`).

## Upstream failures before the commit point

| Failure | Gateway behavior | Breaker | Test |
|---|---|---|---|
| 5xx or 408 | Fail over immediately to the next untried target (another model on the same provider counts as untried); repeat a target only with backoff and budget | failure | `TestFailoverOn5xxBeforeCommit`, `TestSecondModelOnSameProviderIsFailover`, `TestRetriesAreBoundedByMaxAttempts` |
| 429 | That target (the model on that provider) cools down for the wait the provider gives (`Retry-After`, or `retryDelay` in Google's error body), capped at `max_cooldown`, and is skipped until then; fail over. Each model on a provider has its own cooldown, so the provider's other models are still tried | ignored | `TestRateLimitedProviderCoolsDownAndIsSkipped`, `TestRateLimitedModelLeavesOtherModelsAvailable`, `TestStalled429BodyFailsOver` |
| 429 that says a [daily limit](#daily-limits) is used up | As above, but the wait is not capped at `max_cooldown`: up to 24 hours, or `daily_cooldown` if the provider gives none | ignored | `TestQuotaIn429Body`, `TestUsedUpModelIsSkippedByFailover` |
| Every target is cooling down | `429 upstream_rate_limited` with `Retry-After` = smallest remaining cooldown; `429 insufficient_quota` if all of them have used up a daily limit | — | `TestAllProvidersRateLimitedReturns429WithRetryAfter`, `TestQuotaAcrossTargets` |
| No answer before `first_token` (streams) | Attempt cancelled (the provider sees the disconnect); fail over | failure | `TestFirstTokenTimeoutFailsOver` |
| No answer before `attempt` (non-streaming) | Attempt cancelled; fail over | failure | `TestTargetTimeoutsReplaceGlobalOnes/attempt` |
| Connection to the provider dies silently (for example, a firewall drops it) | The request on it times out as in the two rows above, and that connection is not used again. Providers are called over HTTP/1.1, so each open request has its own connection and the others are not affected. Idle connections that died with it are closed within 30 seconds; until then, a request sent on one times out too | failure | `TestSilentConnectionDoesNotBlockProvider`, `TestKeepAliveFindsDeadConnections` |
| Stream ends or is cut before its first event | Fail over | failure | `TestPreCommitStreamFaultsFailOver` |
| Stream answered with a 2xx that is not `text/event-stream` | Fail over; `502 upstream_malformed_response` if nothing else works | failure | `TestStreamAnsweredWithoutEventStreamFailsOver` |
| First event is not a valid, non-empty JSON object (invalid JSON, `null`, `{}`), is `[DONE]`, or is an error | Fail over | failure | `TestPreCommitStreamFaultsFailOver`, `TestInspectChunk` |
| Non-streaming body is cut off, is not a valid, non-empty JSON object (invalid JSON, `null`, `{}`), or is an error (`{"error":…}` with a 2xx status) | Fail over | failure | `TestNonStreamBrokenResponsesFailOver`, `TestNonStreamErrorAndNonObjectBodiesFailOver` |
| Non-streaming body larger than `max_response_bytes` | **Not retried**: `502 upstream_response_too_large` | ignored | `TestNonStreamTooLargeIsNotRetried` |
| 401 or 403 (bad provider credentials) | Logged at error level; fail over; that target is not tried again for this request; client gets `502 upstream_auth_failed` if nothing else works | failure | `TestAuthAndNotFoundAreNotRetriedOnSameTarget` |
| 402 (the provider account or key is out of credit) | As for 401 and 403, with its own line in the log; the provider's error body is not forwarded | failure | `TestOutOfCreditFailsOverAndIsLogged`, `TestAuthAndNotFoundAreNotRetriedOnSameTarget` |
| 404 (provider doesn't serve the model) | Fail over; that target is not tried again for this request; `502 upstream_model_not_found` if nothing else works | failure | `TestAuthAndNotFoundAreNotRetriedOnSameTarget` |
| Other 4xx (400, 413, 422, …) | **Not retried**: the provider's status and JSON body are forwarded unchanged (if the body is not JSON, or with `hide_upstream`, the gateway's own `upstream_rejected_request` error with that status) | ignored | `TestUpstreamClientErrorIsForwardedNotRetried`, `TestHideUpstream` |
| `max_attempts` reached | Error from the last failure (502 / 504 / 429) | — | `TestRetriesAreBoundedByMaxAttempts` |
| Retry budget empty | Stops retrying an already-tried target; failover is unaffected | — | `TestRetryBudgetPreventsRetryStorm`, `TestFailoverDoesNotSpendRetryBudget` |
| Breaker open | Target skipped with no attempt; after `open_duration`, one half-open probe. Each model on a provider has its own breaker, so the provider's other models are still tried | — | `TestCircuitBreakerOpensAndRecovers`, `TestHungModelLeavesOtherModelsAvailable`, `TestOtherModelSuccessesDoNotHideHungModel` |
| Provider at `max_concurrent` | Target skipped with no attempt and no breaker penalty | — | `TestProviderConcurrencyLimitSkipsToNextTarget` |
| No target can be attempted | `503 no_available_provider`, `Retry-After: 1` | — | `TestHungModelLeavesOtherModelsAvailable` |

The last failure decides the error, even when an earlier target answered 429. With one
target down and another rate limited, the client can get `502 upstream_unreachable`
with no `Retry-After`, although the other target only asked it to wait.

While a provider stays silent, a client that disconnects before `first_token` or `attempt`
runs out gets no failover, and the breaker does not count that attempt. Keep both shorter
than your clients' own timeout.

### Daily limits

Free plans often have a limit per day beside the one per minute, and answer 429 for both.
ModelMesh reads the error body to tell them apart. A daily limit is used up when:

- the error has a Google `quotaId` that contains `PerDay` (Google's message can be the
  same for every limit, so it is not used);
- or, without a `quotaId`, the error code is `insufficient_quota` (OpenAI: the account is
  out of credit) or the message contains "per day" (Groq).

A 429 that names no limit is treated as a short one. When a provider names a daily limit
but asks for a short wait, the model is asked again after that wait. Cooldowns are kept in
memory, so a restarted gateway asks a used up model once more.

### Hedging

With [`hedge_after`](configuration.md#hedging), a second target is asked beside one that is
slow. Everything in this table happens before the commit point.

| Event | Behavior | Breaker | Test |
|---|---|---|---|
| No text or tool call after `hedge_after` | The next target that can be asked is asked too; the first to begin its answer gives all of it | — | `TestHedgeAnswersFromTheFasterTarget`, `TestHedgeWaitsForTextNotTheFirstEvent`, `TestToolCallBeginsAnAnswer`, `TestHeldEventsAreNotLost` |
| No other target can be asked, `max_attempts` is reached, or the retry budget is empty | The slow target goes on alone | — | `TestHedgeSkipsTargetsThatCannotAnswer`, `TestHedgesSpendTheRetryBudget` |
| One of the two fails, also with a 400 | The other one goes on alone | as in the table above | `TestHedgeWithAFailingTarget` |
| Both fail | The walk goes on with the targets not asked yet; a 400 from either ends the request | as in the table above | `TestHedgeWithAFailingTarget` |
| The target asked first loses | It goes on, unseen, within its own timeouts: until its whole answer or, for a stream, until text, a tool call or, after an empty first event, one more event | success or failure, by how it ends | `TestHungTargetStillOpensItsBreaker`, `TestTargetThatHangsAfterItsFirstEventOpensItsBreaker`, `TestUnusedAnswerCountsOnTheBreaker` |
| The target asked second loses | Cancelled | ignored | `TestHeldEventsAreNotLost` |
| The client leaves, or `timeouts.request` ends | Both are cancelled | ignored | `TestClientGoneDuringARace`, `TestRequestDeadlineDuringARace` |
| SIGTERM | Targets that go on unseen are cancelled at once | ignored | `TestShutdownEndsUnseenAttempts` |

## Upstream failures after the commit point (streams)

The client receives one final event, then the stream closes **without** `data: [DONE]`:

```
data: {"error":{"message":"upstream stream stalled","type":"timeout_error","param":null,"code":"upstream_stalled"}}
```

| Failure | `code` | Retried? | Upstream | Breaker | Test |
|---|---|---|---|---|---|
| No event for `idle` (also right after the first event) | `upstream_stalled` | no | cancelled | failure | `TestMidStreamFaultsAreReportedInBandAndNotRetried/stall`, `TestEarlyStreamStallUsesIdleTimeout` |
| Connection cut, or EOF without `[DONE]` | `upstream_interrupted` | no | closed | failure | `…/cut` |
| Event that is not a valid, non-empty JSON object | `upstream_malformed_response` | no | closed | failure | `…/malformed`, `TestInspectChunk` |
| Provider sends an `{"error":…}` event | the provider's event is forwarded as-is (with `hide_upstream`, `upstream_error_event`) | no | closed | failure | `TestProviderErrorEventEndsTheStream`, `TestHideUpstream` |
| Event larger than `max_event_bytes` | `upstream_malformed_response` | no | closed | failure | `TestReaderEventTooLarge` |
| `timeouts.request` reached | `request_timeout` | no | cancelled | ignored | `TestRequestDeadlineEndsStreamInBand` |
| Shutdown grace period expires | `gateway_shutdown` | no | cancelled | ignored | `TestShutdownGraceExpiryEndsStreamsWithErrorEvent` |

A stream counts as a success for the breaker as soon as it starts, so the breaks above are
counted on their own (`TestBrokenStreamsOpenBreaker`, `TestBreakerBrokenStreams`):

- `failure_threshold` streams that started one after another and all broke open the
  breaker. Plain answers in between do not matter.
- A stream that ends cleanly restarts the count. One that its client left, or that
  `timeouts.request` or a shutdown ended, is left out of it.
- Streams are counted in the order they start, not the order they end. A broken stream ends
  sooner than a clean one, so counting by end would take a provider that breaks some of many
  parallel streams for a dead one (`TestSomeBrokenStreamsLeaveBreakerClosed`). With parallel
  streams, opening can take more broken ones in a row than `failure_threshold`, usually less
  than twice as many.
- If the stream of a half-open probe breaks, the breaker opens again at once
  (`TestBreakerProbeStream`).

## Client-side events

| Event | Behavior | Test |
|---|---|---|
| Client disconnects mid-stream | The attempt context is cancelled and the upstream connection is closed at once (under 1 ms in tests); all resources are released; outcome `client_closed` | `TestClientDisconnectCancelsUpstream` |
| Client stops reading (slow consumer) | The per-write deadline (`client_write`) expires, the stream ends, and upstream is cancelled. Memory stays bounded because nothing is buffered beyond one event; outcome `slow_client` | `TestSlowConsumerIsDisconnected` |
| Request body arrives too slowly | `408 body_read_timeout`, then the connection is closed; the 408 arrives even when `body_read` is longer than `client_write` | `TestSlowRequestBodyGets408`, `TestSlowRequestBody408ClosesConnection`, `TestSlowRequestBody408OutlivesClientWrite` |
| Body over `max_body_bytes` | `413 request_too_large` | `TestRequestValidation` |
| Body that cannot be read (broken chunked framing) | `400 invalid_request`, then the connection is closed | `TestBrokenRequestBodyGets400` |
| Invalid JSON, missing `model` or `messages`, bad `stream` | `400 invalid_request` with `param` | `TestRequestValidation` |
| Unknown model alias | `404 model_not_found` | `TestRequestValidation` |
| Missing or invalid API key | `401 missing_api_key` / `invalid_api_key` | `TestAuthenticationAndPerKeyRateLimit` |
| Per-key rate limit exceeded | `429 rate_limit_exceeded` with `Retry-After` | `TestAuthenticationAndPerKeyRateLimit` |
| Gateway at `max_concurrent_requests` | Waits up to `admission_wait` for a free slot (default `0s`: no wait); if none frees up, `503 gateway_overloaded`, `Retry-After: 1`; never reaches a provider | `TestOverloadIsShedImmediately`, `TestOverload503OutlivesClientWrite` |

## Gateway lifecycle

| Event | Behavior | Test |
|---|---|---|
| SIGTERM with streams in flight | `/readyz` answers 503 for `shutdown_delay` while requests are still served; then the listener closes; streams finish within `shutdown_grace` | `TestReadinessAnswers503BeforeListenerCloses`, `TestGracefulShutdownDrainsInFlightStreams` |
| Streams longer than every server timeout | Unaffected: only per-write and idle deadlines apply | `TestLongStreamOutlivesServerTimeouts` |
| Plain answer or error that takes longer than `client_write` to arrive | Still sent: `client_write` limits each write, not the wait for the provider | `TestSlowNonStreamAnswerOutlivesClientWrite`, `TestLateErrorAnswerOutlivesClientWrite` |
| Many requests across all failure modes | Goroutine count returns to baseline (7 → 7) | `TestNoGoroutineLeaksAcrossFailureModes` |
| Sequential requests to one provider | Connections are reused (1 connection for 10 requests, even when the upstream ends its response late) | `TestUpstreamConnectionsAreReused`, `TestConnectionReusedWhenTerminatorArrivesLate` |
| Event followed by half of the next | The complete event is flushed immediately | `TestEventIsNotHeldBehindPartialEvent` |

## Token accounting

- For streams, the gateway always sets `stream_options.include_usage=true` upstream. The
  extra usage chunk is removed unless the client asked for it
  (`TestStreamSuccessFiltersInjectedUsageChunk`).
- Provider-reported usage is counted as `source="reported"`.
- When there is none, for example a stream cut short or a provider that ignores
  `include_usage`, the gateway counts `source="estimated"`:
  - prompt tokens ≈ bytes of text / 4, plus 3 per message and 3 for the reply. The text
    is each message's text, name and tool calls, and the tool definitions; an escape
    such as `\u0928` counts as the text it stands for. Images, audio and files are not
    counted;
  - completion tokens ≈ bytes of the answer's text / 4: its `content`, or a tool call's
    `arguments`, summed over a stream's chunks (`TestEstimatedTokensCountTheText`).

  These are rough by design and never mixed with reported numbers.
