#!/usr/bin/env bash
# Benchmarks with a simulated network between the client, the gateway and an
# HTTPS mock provider. Everything runs locally and costs nothing.
#
#   scripts/bench-network.sh                 # both parts (~40 minutes)
#   scripts/bench-network.sh delay           # network delay on both hops, 5 rounds
#   scripts/bench-network.sh silent          # open provider connections go silent, 3 rounds
#   scripts/bench-network.sh summary DIR     # rebuild the summary from DIR/runs.jsonl
#   ROUNDS=1 scripts/bench-network.sh delay  # fewer rounds
#   GATEWAY=/path/to/modelmesh scripts/bench-network.sh silent  # another build of the gateway
#
# Linux only. No root needed where unprivileged user namespaces are allowed (some
# distributions restrict them): the script runs in its own user and network
# namespace, and tc netem delays or drops packets on that namespace's loopback.
# Needs Go, jq, curl, openssl and iproute2. CPU placement is as in bench.sh.
# See docs/benchmarks.md for the results and their limits.
set -euo pipefail
cd "$(dirname "$0")/.."

summary() { # runs.jsonl
  jq -rs '
    def med: sort | if length % 2 == 1 then .[(length - 1) / 2] else (.[length / 2 - 1] + .[length / 2]) / 2 end;
    def r2: . * 100 | round / 100;
    def show(f): map(f | select(. != null)) | if length == 0 then "-" else "\(med | r2) [\(min | r2)-\(max | r2)]" end;
    "median [min-max] over the rounds; times in ms",
    (map(select(.part == "delay")) | group_by([.net, .path])[] |
      "delay  \(.[0].net) \(.[0].path): ttft p50 \(show(.ttft_p50)), p99 \(show(.ttft_p99)); " +
      "total p50 \(show(.total_p50)), p99 \(show(.total_p99)); " +
      "cpu/request \(show(.cpu_ms)); peak rss MB \(show(.rss_mb)); ok \(map(.ok) | add)/\(map(.sent) | add); " +
      "connect gateway \(show(.connect_gateway)), provider \(show(.connect_provider))"),
    (map(select(.part == "delay")) | group_by(.net)[] | group_by(.round) |
      map((map(select(.path == "gateway"))[0]) as $g | (map(select(.path == "direct"))[0]) as $d | select($g and $d) |
        {p50: ($g.ttft_p50 - $d.ttft_p50), net: $g.net}) | "added  \(.[0].net): ttft p50 \(show(.p50))"),
    (map(select(.part == "silent")) | group_by(.rate)[] |
      "silent \(.[0].rate)/s: \(length) rounds; silenced \(show(.silenced)); failed before \(map(.failed_before) | add); " +
      "after: failed \(map(.failed) | add) of \(map(.requests) | add) (per round \(map(.failed) | join(", "))); " +
      "last failure s \(show(.last_failure_s)); answered after a wait of 5 s or more \(map(.waited) | add); " +
      "breaker openings \(map(.breaker_openings) | add); " +
      "errors \(map(.errors | to_entries[]) | group_by(.key) | map({(.[0].key): (map(.value) | add)}) | add // {} | tojson)")
  ' "$1"
}

if [ "${1:-}" = summary ]; then summary "${2:?usage: bench-network.sh summary DIR}/runs.jsonl"; exit; fi

if [ "${IN_NETNS:-}" != 1 ]; then # build outside, run inside
  go build -trimpath -o bin/ ./cmd/...
  IN_NETNS=1 exec unshare --user --map-root-user --net "$0" "$@"
fi

GATEWAY=${GATEWAY:-bin/modelmesh}
OUT="bench-results/$(date +%Y%m%d-%H%M%S)-network"
TMP=$(mktemp -d)
mkdir -p "$OUT"
KEY=sk-bench-local-key
export MODELMESH_API_KEYS="bench:$KEY" TZ=UTC
NCPU=$(nproc)
PIN_GW=(env) PIN_REST=(env)
if command -v taskset >/dev/null && [ "$NCPU" -ge 2 ]; then
  PIN_GW=(taskset -c "$((NCPU - 1))") PIN_REST=(taskset -c "0-$((NCPU - 2))")
fi
GW_PID='' MOCK_PID=''

stop_all() {
  for p in $GW_PID $MOCK_PID; do kill "$p" 2>/dev/null || true; wait "$p" 2>/dev/null || true; done
  GW_PID='' MOCK_PID=''
}
trap 'stop_all; rm -rf "$TMP"' EXIT

# ---- the network: port 8080 is the client-gateway hop, 9001 the provider's ----

ip link set lo mtu 1500 up
reset_net() { # client-gateway and provider round trips, in ms
  local d
  tc qdisc del dev lo root 2>/dev/null || true
  tc -batch - <<EOF
qdisc add dev lo root handle 1: prio bands 4 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
qdisc add dev lo parent 1:2 handle 20: netem limit 200000 delay $(($1 * 500))us
qdisc add dev lo parent 1:3 handle 30: netem limit 200000 delay $(($2 * 500))us
qdisc add dev lo parent 1:4 handle 40: netem limit 200000 loss 100%
EOF
  for d in sport dport; do
    tc filter add dev lo parent 1: prio 10 protocol ip u32 match ip $d 8080 0xffff flowid 1:2
    tc filter add dev lo parent 1: prio 10 protocol ip u32 match ip $d 9001 0xffff flowid 1:3
  done
}
silence_provider_connections() { # drops every packet of the connections open now; prints how many
  ss -tnH state established dport = :9001 | awk '{sub(/.*:/, "", $3); print $3}' >"$TMP/ports"
  awk '{
    f = "filter add dev lo parent 1: prio 1 protocol ip u32 match ip"
    print f, "sport", $1, "0xffff match ip dport 9001 0xffff flowid 1:4"
    print f, "dport", $1, "0xffff match ip sport 9001 0xffff flowid 1:4"
  }' "$TMP/ports" | tc -batch -
  wc -l <"$TMP/ports"
}

# ---- programs ----

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 2 -subj /CN=mock \
  -addext "subjectAltName=IP:127.0.0.1" -keyout "$TMP/key.pem" -out "$TMP/cert.pem" 2>/dev/null
export SSL_CERT_FILE="$TMP/cert.pem"
sed 's#http://127.0.0.1:9001#https://127.0.0.1:9001#' configs/bench.json >"$TMP/bench.json"
jq 'del(.timeouts, .retry, .breaker)' "$TMP/bench.json" >"$TMP/defaults.json"

get() { curl -s --cacert "$SSL_CERT_FILE" --noproxy '*' "$@"; }
wait_http() {
  for _ in $(seq 200); do get -o /dev/null "$1" && return 0; sleep 0.05; done
  echo "timeout waiting for $1" >&2; return 1
}
connect_ms() { get -o /dev/null -w '%{time_connect}' "$1" | awk '{print $1 * 1000}'; }
start_mock() { # realistic streams, about 2.2 s each
  "${PIN_REST[@]}" bin/mockllm -listen 127.0.0.1:9001 -tls-cert "$TMP/cert.pem" -tls-key "$TMP/key.pem" \
    -ttft 200ms -tps 50 -tokens 100 2>"$TMP/mock.log" & MOCK_PID=$!
  wait_http https://127.0.0.1:9001/healthz
}
start_gateway() { # config
  "${PIN_GW[@]}" "$GATEWAY" -config "$1" >"$TMP/gateway.log" 2>&1 & GW_PID=$!
  wait_http http://127.0.0.1:8080/healthz
}
# HTTP/1.1 for the direct runs too, as the gateway speaks it to providers.
loadgen() { GODEBUG=http2client=0 "${PIN_REST[@]}" bin/loadgen -key "$KEY" -json "$@" >"$TMP/load.json"; }
cpu_ticks() { awk '{print $14 + $15}' "/proc/$1/stat"; }
record() { tee -a "$OUT/runs.jsonl"; }

# ---- part 1: delay ----

# 97 requests/s, not 100: a request every 10 ms and a token every 20 ms would keep
# all streams in step, so their events would arrive in bursts.
delay_run() { # net client-gateway-ms provider-ms path round
  local rate=97 warm=6 dur=20 c0=0 cpu=null rss=null cg=null cp
  reset_net "$2" "$3"
  start_mock
  cp=$(connect_ms https://127.0.0.1:9001/healthz)
  if [ "$4" = gateway ]; then
    start_gateway "$TMP/bench.json"
    cg=$(connect_ms http://127.0.0.1:8080/healthz)
    c0=$(cpu_ticks "$GW_PID")
    loadgen -url http://127.0.0.1:8080/v1/chat/completions -model a-only -rate $rate -warmup ${warm}s -duration ${dur}s
    cpu=$(awk -v t=$(($(cpu_ticks "$GW_PID") - c0)) -v hz="$(getconf CLK_TCK)" -v n=$((rate * (warm + dur))) 'BEGIN {print t * 1000 / hz / n}')
    rss=$(awk '/VmHWM/{print $2 / 1024}' "/proc/$GW_PID/status")
  else
    loadgen -url https://127.0.0.1:9001/v1/chat/completions -model mock-small -rate $rate -warmup ${warm}s -duration ${dur}s
  fi
  stop_all
  jq -c --arg net "$1" --arg path "$4" --argjson round "$5" --argjson cpu "$cpu" --argjson rss "$rss" --argjson cg "$cg" --argjson cp "$cp" \
    '{part: "delay", net: $net, path: $path, round: $round, sent: .scheduled, ok: .completed_ok, errors,
      ttft_p50: .ttft.p50_ms, ttft_p99: .ttft.p99_ms, total_p50: .total.p50_ms, total_p99: .total.p99_ms,
      cpu_ms: $cpu, rss_mb: $rss, connect_gateway: $cg, connect_provider: $cp}' "$TMP/load.json" | record
}
part_delay() {
  local r net order p
  for r in $(seq "${ROUNDS:-5}"); do
    order="direct gateway"; [ $((r % 2)) = 0 ] && order="gateway direct"
    for net in "none 0 0" "near 2 30" "far 30 30"; do
      # shellcheck disable=SC2086
      for p in $order; do delay_run $net "$p" "$r"; done
    done
  done
}

# ---- part 2: silent connections ----

# After 10 s every open connection between the gateway and the provider goes
# silent, as when a firewall forgets it; new connections work. One target, no
# second provider, default timeouts, retries and breaker.
silent_run() { # rate round
  local load t0 silenced opened
  reset_net 2 30
  start_mock
  start_gateway "$TMP/defaults.json"
  loadgen -url http://127.0.0.1:8080/v1/chat/completions -model a-only -rate "$1" -duration 130s & load=$!
  sleep 10
  silenced=$(silence_provider_connections)
  t0=$(date +%s.%N)
  wait_http https://127.0.0.1:9001/healthz # the provider still answers new connections
  wait "$load"
  opened=$(get http://127.0.0.1:9090/metrics | awk '/^modelmesh_breaker_transitions_total.*to="open"/{n += $2} END {print n + 0}')
  stop_all
  jq -Rc 'fromjson? | select(.msg == "request")' "$TMP/gateway.log" |
    jq -sc --argjson t0 "$t0" --argjson rate "$1" --argjson round "$2" --argjson silenced "$silenced" --argjson opened "$opened" '
      map(. + {t: ((.time[0:19] + "Z" | fromdateiso8601) + ("0" + (.time[19:] | rtrimstr("Z")) | tonumber) - $t0), bad: (.outcome != "success")})
      | map(select(.t > 0)) as $after
      | {part: "silent", rate: $rate, round: $round, silenced: $silenced,
         failed_before: (map(select(.t <= 0 and .bad)) | length),
         requests: ($after | length), failed: ($after | map(select(.bad)) | length),
         last_failure_s: ($after | map(select(.bad) | .t) | max),
         waited: ($after | map(select((.bad | not) and .ttfb_ms >= 5000)) | length),
         errors: ($after | map(select(.bad) | .error_code // .outcome) | group_by(.) | map({(.[0]): length}) | add // {}),
         breaker_openings: $opened}' | record
}
part_silent() {
  local r rate
  for r in $(seq "${ROUNDS:-3}"); do
    for rate in 1 10 100; do silent_run "$rate" "$r"; done
  done
}

{
  echo "host: $(uname -srm), $NCPU CPUs, $(awk -F: '/model name/{print $2; exit}' /proc/cpuinfo | xargs)"
  echo "go: $(go version bin/modelmesh)"
  echo "gateway: $GATEWAY, $("$GATEWAY" -version)"
  echo "placement: ${PIN_GW[*]} for the gateway; ${PIN_REST[*]} for the mock and loadgen"
  echo "date: $(date -Iseconds)"
} | tee "$OUT/environment.txt"

[ $# -gt 0 ] || set -- delay silent
for part in "$@"; do "part_$part"; done
summary "$OUT/runs.jsonl" | tee "$OUT/summary.txt"
echo "results: $OUT"
