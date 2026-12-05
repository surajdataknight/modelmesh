#!/usr/bin/env bash
# Compares ModelMesh with LiteLLM and Bifrost on one machine: same mock
# providers, same load, same CPU for each gateway. Everything runs in Docker on
# a network with no outside access (pulling the images and two Bifrost data
# files is the only download); nothing here costs money.
#
#   scripts/compare.sh             # everything, 5 rounds (~5.5 hours)
#   scripts/compare.sh quick       # 1 round of short runs (~25 minutes), to check the setup
#   scripts/compare.sh summary DIR # rebuild DIR/summary.md from the runs in DIR
#   OUT=DIR scripts/compare.sh     # resume an interrupted run: finished runs are kept
#
# Needs Docker with at least 6 CPUs, plus Go, jq, curl and awk. Placement inside
# Docker: mocks on CPUs 0-1, the load generator on 2-3, helpers on 4, the
# gateway alone on 5. Every run starts fresh mocks and a fresh gateway, warms
# it up, then measures 60 s. See docs/comparison.md for the method.
set -uo pipefail # no -e: one failed run is reported and the others go on
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1 # git bash on windows: keep container paths as written

LITELLM=ghcr.io/berriai/litellm@sha256:2a7674629d3fe9307c7906a2d72488de6a875e27228fbe0332756753ec4d24b2 # v1.112.1
BIFROST=maximhq/bifrost@sha256:0aabbad1f76822d03071470fc1fdd05957392f5568080b74410f5a852123afc5          # v2.8.0
BIFROST_DATA=https://raw.githubusercontent.com/maximhq/bifrost/310ffd6e4a27231083399c5f206b5ef8265f95e4/examples/configs/withlocalpricingfiles
IMG=modelmesh-compare:local
MOCK_CPUS=0,1 LG_CPUS=2,3 AUX_CPU=4 GW_CPU=5
NET="--network container:cmp-mocka" # every container shares the mock's loopback-only network
DIRECT=http://127.0.0.1:9001/v1/chat/completions
ALL=(modelmesh litellm bifrost)

jq() { command jq "$@" | tr -d '\r'; } # jq.exe on windows writes CRLF

# ---- summary: medians over rounds, from the files each run leaves behind ----

collect() { # dir -> one JSON line per finished run
  local f b x
  for f in "$1"/*.done; do
    [ -e "$f" ] || continue
    b=${f%.done}
    {
      printf '"%s"\n' "$(basename "$b")"
      for x in lg mon; do jq -c . "$b.$x.json" 2>/dev/null | grep . || echo null; done
      for x in mock0 mock1; do if [ -s "$b.$x.json" ]; then jq -s -c . "$b.$x.json"; else echo null; fi; done
    } | jq -s -c '{name: .[0], lg: .[1], mon: .[2], mock0: .[3], mock1: .[4]}'
  done
}

JQ_LIB='
def median: sort | if length == 0 then null elif length % 2 == 1 then .[length / 2 | floor]
  else (.[length / 2 - 1] + .[length / 2]) / 2 end;
def fmt(d): if . == null then "-" else (. * pow(10; d) | round) / pow(10; d) | tostring end;
def mmr(f; d): [.[] | f | select(. != null)] as $v
  | if ($v | length) == 0 then "-" elif ($v | length) == 1 then ($v[0] | fmt(d))
    else "\($v | median | fmt(d)) [\($v | min | fmt(d))-\($v | max | fmt(d))]" end;
def busy: if .mon.cg_usage_us != null and .gw != "direct" then .mon.cg_usage_us / (.mon.window_s * 1e6) else null end;
def run: (.name | split("-")) as $p
  | . + {tag: ($p[:-2] | join("-")), gw: $p[-2], round: ($p[-1][1:] | tonumber)}
  | . + {busy: busy,
         hwm: (if .mon.procs != null then [.mon.procs[].vmhwm_kb] | add / 1024 else null end),
         cpu: (if busy != null and (.lg.completed_ok // 0) > 0 and (.tag | startswith("shed") | not)
               then .mon.cg_usage_us / 1000 / .lg.completed_ok else null end),
         a: (if .mock1 != null then .mock1[0].requests - .mock0[0].requests else null end),
         b: (if .mock1 != null then .mock1[1].requests - .mock0[1].requests else null end),
         rig: (if .mon.vcpu_busy != null
               then [.mon.vcpu_busy | to_entries[] | select(.key | IN($rig | split(",") | map("cpu" + .) | .[])) | .value] | max
               else null end)};
'

summary() { # dir -> dir/runs.jsonl, dir/summary.md (a dir with only runs.jsonl works too)
  local d=$1
  if ls "$d"/*.done >/dev/null 2>&1; then collect "$d" >"$d/runs.jsonl"; fi
  jq -s -r --arg rig "$MOCK_CPUS,$LG_CPUS" "$JQ_LIB"'
    def order: (.tag | split("-")) as $t
      | [(["idle", "over", "real", "fault", "brk", "shed"] | index($t[0]) // 9),
         (["light", "heavy", "small", "big", "cal", "cap"] | map(. as $l | $t[1] // "" | startswith($l)) | index(true) // 9),
         ($t[1] // "")];
    def errs: [.[] | .lg.errors // {} | to_entries[]] | group_by(.key)
      | map("\(.[0].key) \(map(.value) | add)") | join(", ") | if . == "" then "none" else . end;
    def ab: if any(.[]; .a != null) then "\(mmr(.a; 0)) / \(mmr(.b; 0))" else "-" end;
    [.[] | run] | group_by(.tag) | sort_by(.[0] | order) | map(
      .[0].tag as $tag | ($tag | startswith("shed")) as $shed |
      if $tag == "idle" then
        "## idle (no traffic)\n\n| gateway | n | busy (share of one core) | VmHWM MB |\n|---|---|---|---|\n"
        + (group_by(.gw) | map("| \(.[0].gw) | \(length) | \(mmr(.busy; 4)) | \(mmr(.hwm; 0)) |") | join("\n"))
      else
        "## \($tag)\n\n| gateway | n | served | errors (all rounds) | TTFT p50 ms | TTFT p99 ms | total p99 ms |"
        + (if $shed then "" else " CPU ms/req |" end) + " busy | VmHWM MB | mock a / b requests | rig max busy |\n|"
        + ("---|" * (if $shed then 11 else 12 end)) + "\n"
        + (group_by(.gw) | sort_by(.[0].gw as $g | ["direct", "modelmesh", "litellm", "bifrost"] | index($g) // 9) | map(
            "| \(.[0].gw) | \(length) | \(map(.lg.completed_ok // 0) | add)/\(map(.lg.scheduled // 0) | add) | \(errs)"
            + " | \(mmr(.lg.ttft.p50_ms; 2)) | \(mmr(.lg.ttft.p99_ms; 1)) | \(mmr(.lg.total.p99_ms; 0)) |"
            + (if $shed then "" else " \(mmr(.cpu; 3)) |" end)
            + " \(mmr(.busy; 3)) | \(mmr(.hwm; 0)) | \(ab) | \(mmr(.rig; 2)) |") | join("\n"))
      end) | "# Comparison runs: median [min-max] over the rounds\n\n" + join("\n\n")
  ' "$d/runs.jsonl" >"$d/summary.md"
}

# capacity: the rate at which each gateway would keep its core 80% busy.
# rate = (0.8 - idle busy) / (CPU per request with the idle CPU taken out),
# medians over the rounds, capped at 3000/s. From the heavy runs (LiteLLM: the
# light ones, it has no heavy level), or with "cal" from the calibration runs.
capacity() { # dir [cal]
  collect "$1" | jq -s -r --arg cal "${2:-}" --arg rig "" "$JQ_LIB"'
    [.[] | run] as $runs
    | ["over", "real"][] as $s | ["modelmesh", "litellm", "bifrost"][] as $g
    | ([$runs[] | select(.tag == "idle" and .gw == $g) | .busy] | median) as $idle
    | (if $cal != "" then "\($s)-cal" elif $g == "litellm" then "\($s)-light" else "\($s)-heavy" end) as $tag
    | [$runs[] | select(.tag == $tag and .gw == $g and .busy != null and (.lg.completed_ok // 0) > 0)
        | (.mon.cg_usage_us - $idle * .mon.window_s * 1e6) / .lg.completed_ok / 1e6] as $per
    | select($idle != null and ($per | length) > 0)
    | "\($s) \($g) \([[((0.8 - $idle) / ($per | median) | round), 1] | max, 3000] | min)"
  '
}

if [ "${1:-}" = summary ]; then
  summary "${2:?usage: compare.sh summary DIR}"
  echo "wrote $2/summary.md"
  exit 0
fi

# ---- setup ----

WHAT=${1:-all}
ROUNDS=5 DUR=60s WARMD=10s IDLED=60 SHEDD=40s SHEDW0=15 SHEDW=20 CALD=30s
if [ "$WHAT" = quick ]; then ROUNDS=1 DUR=5s WARMD=3s IDLED=5 SHEDD=12s SHEDW0=4 SHEDW=5 CALD=5s; fi
OUT=${OUT:-bench-results/compare-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$OUT"
mkdir "$OUT/.lock" 2>/dev/null || { echo "another run is using $OUT (if not, remove $OUT/.lock)" >&2; exit 1; }

cleanup() {
  docker rm -f -v cmp-gw cmp-mon cmp-filler cmp-mocka cmp-mockb >/dev/null 2>&1
  rmdir "$OUT/.lock" 2>/dev/null
}
trap cleanup EXIT

for t in docker go jq curl awk; do command -v "$t" >/dev/null || { echo "missing: $t" >&2; exit 1; }; done
ncpu=$(docker info --format '{{.NCPU}}')
[ "$ncpu" -ge 6 ] || { echo "Docker has $ncpu CPUs; this needs 6" >&2; exit 1; }

arch=$(docker info --format '{{.Architecture}}')
case $arch in x86_64 | amd64) arch=amd64 ;; aarch64 | arm64) arch=arm64 ;; esac
mkdir -p "$OUT/image/bin" "$OUT/bifrost"
CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -trimpath -o "$OUT/image/bin/" \
  ./cmd/modelmesh ./cmd/mockllm ./cmd/loadgen ./cmd/benchrig || exit 1
printf 'FROM scratch\nCOPY --chmod=755 bin/ /usr/local/bin/\nUSER 65532:65532\n' >"$OUT/image/Dockerfile"
docker build -q -t $IMG "$OUT/image" >/dev/null || exit 1
docker pull -q $LITELLM >/dev/null && docker pull -q $BIFROST >/dev/null || exit 1

# Bifrost will not start without its pricing data, which it fetches from the
# internet by default; these are the sample files from its repository.
for f in pricing.json model-parameters.json; do
  [ -s "$OUT/bifrost/$f" ] || curl -fsSL -o "$OUT/bifrost/$f" "$BIFROST_DATA/$f" || exit 1
done
(cd "$OUT/bifrost" && sha256sum -c --quiet - <<'EOF') || { echo "Bifrost data files changed" >&2; exit 1; }
63c5c7392802f03d7d004a0140babce141ce17afad87c22c785843e2a081fda5  pricing.json
c4af97bb2c471e62e16c5a631c918b889167840f129c7b9f155311d9771c6a44  model-parameters.json
EOF

# load shedding: the same limit for ModelMesh and LiteLLM, with no queue (an
# immediate 503); Bifrost has no limit on open streams, so it only drops what
# overflows its queue.
mkdir -p "$OUT/configs"
for n in 60 1000; do
  jq ".limits.max_concurrent_requests = $n" configs/compare/modelmesh.json >"$OUT/configs/modelmesh-shed$n.json"
done
awk '{print} /^  master_key: /{print "  max_in_flight_requests_per_worker: 60"; print "  max_queued_requests_per_worker: 0"}' \
  configs/compare/litellm.yaml >"$OUT/configs/litellm-shed60.yaml"
jq '.client.drop_excess_requests = true' configs/compare/bifrost.json >"$OUT/configs/bifrost-shed.json"

{
  echo "date: $(date '+%F %T %z')"
  echo "modelmesh: $(git rev-parse HEAD 2>/dev/null)$(git diff --quiet HEAD 2>/dev/null || echo ' (uncommitted changes)')"
  echo "go: $(go version), binaries built for linux/$arch"
  echo "litellm: $LITELLM"
  echo "bifrost: $BIFROST"
  echo "docker: $(docker version --format '{{.Server.Version}}'), $(docker info --format '{{.OperatingSystem}}, kernel {{.KernelVersion}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes')"
  echo "rounds: $ROUNDS, measured: $DUR"
} >"$OUT/environment.txt"

# ---- helpers ----

aux() { docker run --rm $NET --cpuset-cpus $AUX_CPU $IMG /usr/local/bin/benchrig "$@"; }
wait_port() { aux -wait "127.0.0.1:$1" -timeout "${2:-30}s" >/dev/null 2>&1; }

start_mocks() { # flags for both mocks [flags for mock b]
  docker rm -f -v cmp-gw cmp-mon cmp-filler cmp-mocka cmp-mockb >/dev/null 2>&1
  docker run -d --name cmp-mocka --network none --cpuset-cpus $MOCK_CPUS $IMG \
    /usr/local/bin/mockllm -listen 127.0.0.1:9001 $1 >/dev/null
  docker run -d --name cmp-mockb $NET --cpuset-cpus $MOCK_CPUS $IMG \
    /usr/local/bin/mockllm -listen 127.0.0.1:9002 ${2-$1} >/dev/null
  wait_port 9001 && wait_port 9002 || echo "FAIL mocks not listening"
}

mocks() { # scenario
  case $1 in
    over) start_mocks "-ttft 0 -tokens 64" ;;
    real) start_mocks "-ttft 200ms -ttft-jitter 100ms -tps 50 -tokens 100" "-ttft 0 -tokens 1" ;;
    fault) start_mocks "-ttft 50ms -tps 200 -tokens 50 -error-rate 0.2 -cut-rate 0.02 -stall-rate 0.02 -seed 7" \
      "-ttft 50ms -tps 200 -tokens 50" ;;
    brk) start_mocks "-hang-rate 1" "-ttft 50ms -tps 200 -tokens 20" ;;
    shed) start_mocks "-ttft 50ms -tps 10 -tokens 100" "-ttft 0 -tokens 1" ;;
  esac
}

model_for() { # gateway scenario: faults and breaker use the model with a fallback
  case $1-$2 in
    bifrost-fault | bifrost-brk) echo openai/fast ;;
    bifrost-*) echo openai/mock-small ;;
    *-fault | *-brk) echo fast ;;
    *) echo a-only ;;
  esac
}

start_gw() { # gateway [config] -> GW_URL GW_KEY GW_PORT
  local cfg=${2:-}
  docker rm -f -v cmp-gw >/dev/null 2>&1
  case $1 in
    modelmesh)
      docker create --name cmp-gw $NET --cpuset-cpus $GW_CPU -e MODELMESH_API_KEYS=bench:sk-bench-local-key \
        $IMG /usr/local/bin/modelmesh -config /modelmesh.json >/dev/null
      docker cp "${cfg:-configs/compare/modelmesh.json}" cmp-gw:/modelmesh.json >/dev/null
      GW_PORT=8080 GW_KEY=sk-bench-local-key ;;
    litellm) # proxy mode (the image default), one worker, error-level logs
      docker create --name cmp-gw $NET --cpuset-cpus $GW_CPU -e LITELLM_LOCAL_MODEL_COST_MAP=True -e LITELLM_LOG=ERROR \
        $LITELLM --config /app/config.yaml --port 4000 --num_workers 1 >/dev/null
      docker cp "${cfg:-configs/compare/litellm.yaml}" cmp-gw:/app/config.yaml >/dev/null
      GW_PORT=4000 GW_KEY=sk-bench-local-key ;;
    bifrost) # GOGC=200 as its production guide; config store on (needed to check keys), logs store off
      docker create --name cmp-gw $NET --cpuset-cpus $GW_CPU -e APP_PORT=8081 -e LOG_LEVEL=info -e LOG_STYLE=json \
        -e GOGC=200 $BIFROST >/dev/null
      docker cp "${cfg:-configs/compare/bifrost.json}" cmp-gw:/app/data/config.json >/dev/null
      docker cp "$OUT/bifrost/pricing.json" cmp-gw:/app/data/pricing.json >/dev/null
      docker cp "$OUT/bifrost/model-parameters.json" cmp-gw:/app/data/model-parameters.json >/dev/null
      GW_PORT=8081 GW_KEY=sk-bf-bench-local-key ;;
  esac
  docker start cmp-gw >/dev/null
  GW_URL=http://127.0.0.1:$GW_PORT/v1/chat/completions
  wait_port $GW_PORT 120
}

lg() { # url model rate duration label [loadgen flags]
  local url=$1 model=$2 rate=$3 dur=$4 label=$5
  shift 5
  docker run --rm $NET --cpuset-cpus $LG_CPUS $IMG /usr/local/bin/loadgen -url "$url" -key "${GW_KEY:-unused}" \
    -model "$model" -rate "$rate" -duration "$dur" -label "$label" -json "$@"
}

mon_start() { # [container]: measures it, or with no argument only the CPUs
  local id=
  docker rm -f -v cmp-mon >/dev/null 2>&1
  if [ -n "${1:-}" ]; then
    id=$(docker inspect -f '{{.Id}}' "$1")
    docker run -d --name cmp-mon --pid "container:$1" --cgroupns host -v /sys/fs/cgroup:/cg:ro --network none \
      --user 0 --cap-add SYS_PTRACE --cpuset-cpus $AUX_CPU $IMG /usr/local/bin/benchrig -container "$id" >/dev/null
  else
    docker run -d --name cmp-mon --network none --cpuset-cpus $AUX_CPU $IMG /usr/local/bin/benchrig -cpus >/dev/null
  fi
  sleep 0.3
}
mon_stop() {
  docker kill -s TERM cmp-mon >/dev/null
  docker wait cmp-mon >/dev/null
  docker logs cmp-mon 2>&1 | tail -1
  docker rm -v cmp-mon >/dev/null
}

mock_stats() { aux -get http://127.0.0.1:9001/_mock/stats; echo; aux -get http://127.0.0.1:9002/_mock/stats; echo; }

other_containers() {
  docker ps --format '{{.Names}}' | grep -v -x -E 'cmp-(mocka|mockb|gw|mon|filler)' | tr '\n' ' '
}

gw_log() { # base: line count and any error or warning lines (full logs run to tens of MB)
  docker logs cmp-gw >"$1.gwfull" 2>&1
  { echo "lines: $(wc -l <"$1.gwfull")"; grep -i -E 'error|warn|panic|fatal' "$1.gwfull" | head -200; } >"$1.gwlog.txt"
  rm -f "$1.gwfull"
}

begin() { # base -> 1 when the run is already done
  [ -f "$1.done" ] && return 1
  rm -f "$1".*
  local o
  o=$(other_containers)
  [ -n "$o" ] && echo "WARN $(basename "$1"): other containers running: $o"
  return 0
}

finish() { # base
  touch "$1.done"
  local b=$1
  printf '%s' "$(basename "$b")"
  [ -s "$b.lg.json" ] && jq -r '"  ok \(.completed_ok)/\(.scheduled)  ttft p50 \(.ttft.p50_ms) p99 \(.ttft.p99_ms)  errors \(.errors | tostring)"' "$b.lg.json" | tr -d '\n'
  [ -s "$b.mon.json" ] && jq -r 'if .procs then "  busy \(.cg_usage_us / (.window_s * 1e6) * 1000 | round / 1000)  VmHWM MB \([.procs[].vmhwm_kb] | add / 1024 | round)" else "" end' "$b.mon.json" | tr -d '\n'
  echo
}

# ---- runs ----

direct_run() { # scenario tag rate timeout [duration]
  local b=$OUT/$2-direct-r$R
  begin "$b" || return
  mocks "$1"
  mon_start
  lg "$DIRECT" mock-small "$3" "${5:-$DUR}" "$2-direct-r$R" -timeout "$4" >"$b.lg.json"
  mon_stop >"$b.mon.json"
  finish "$b"
}

gw_run() { # scenario tag gateway rate timeout
  local s=$1 g=$3 b=$OUT/$2-$3-r$R model
  begin "$b" || return
  mocks "$s"
  start_gw "$g" || { echo "FAIL $(basename "$b"): $g not listening"; gw_log "$b"; return; }
  model=$(model_for "$g" "$s")
  lg "$GW_URL" "$model" "$4" $WARMD warm -timeout "$5" >"$b.warm.json"
  sleep 2
  case $s in fault | brk) mock_stats >"$b.mock0.json" ;; esac
  mon_start cmp-gw
  lg "$GW_URL" "$model" "$4" $DUR "$2-$g-r$R" -timeout "$5" >"$b.lg.json"
  mon_stop >"$b.mon.json"
  case $s in fault | brk) mock_stats >"$b.mock1.json" ;; esac
  gw_log "$b"
  docker rm -f -v cmp-gw >/dev/null
  finish "$b"
}

idle_run() { # gateway: 10 s warm-up, 5 s pause, then 60 s with no traffic
  local g=$1 b=$OUT/idle-$1-r$R
  begin "$b" || return
  mocks over
  start_gw "$g" || { echo "FAIL $(basename "$b"): $g not listening"; gw_log "$b"; return; }
  lg "$GW_URL" "$(model_for "$g" over)" 10 $WARMD warm -timeout 10s >"$b.warm.json"
  sleep 5
  mon_start cmp-gw
  sleep $IDLED
  mon_stop >"$b.mon.json"
  gw_log "$b"
  docker rm -f -v cmp-gw >/dev/null
  finish "$b"
}

# shedding: a warm-up below the limit (its streams end first), then 40 s of new
# 10 s streams; CPU and memory over 15-35 s, while the open streams are steady
shed_run() { # tag gateway rate warm-up-rate config
  local g=$2 b=$OUT/$1-$2-r$R p
  begin "$b" || return
  mocks shed
  start_gw "$g" "$5" || { echo "FAIL $(basename "$b"): $g not listening"; gw_log "$b"; return; }
  lg "$GW_URL" "$(model_for "$g" shed)" "$4" 5s warm -timeout 30s >"$b.warm.json"
  sleep 2
  lg "$GW_URL" "$(model_for "$g" shed)" "$3" $SHEDD "$1-$g-r$R" -timeout 30s >"$b.lg.json" &
  p=$!
  sleep $SHEDW0
  mon_start cmp-gw
  sleep $SHEDW
  mon_stop >"$b.mon.json"
  wait $p
  gw_log "$b"
  docker rm -f -v cmp-gw >/dev/null
  finish "$b"
}

shed_cfg() { # gateway limit
  case $1 in
    litellm) echo "$OUT/configs/litellm-shed60.yaml" ;;
    modelmesh) echo "$OUT/configs/modelmesh-shed$2.json" ;;
    bifrost) echo "$OUT/configs/bifrost-shed.json" ;;
  esac
}

# other work on the gateway's CPU: a low-priority spinner takes every idle
# moment, so whatever it does not get went to something else
filler_check() { # start|end
  local c n id
  mocks over
  for c in idle load; do
    n=filler-$1-$c
    docker run -d --name cmp-filler --network none --cpuset-cpus $GW_CPU --cpu-shares 2 $IMG \
      /usr/local/bin/benchrig -spin >/dev/null
    sleep 2
    id=$(docker inspect -f '{{.Id}}' cmp-filler)
    docker run -d --name cmp-mon --cgroupns host -v /sys/fs/cgroup:/cg:ro --network none --user 0 \
      --cpuset-cpus $AUX_CPU $IMG /usr/local/bin/benchrig -filler "$id" >/dev/null
    sleep 0.3
    if [ $c = idle ]; then sleep ${DUR%s}; else lg "$DIRECT" mock-small 500 $DUR "$n" -timeout 10s >"$OUT/$n.lg.json"; fi
    mon_stop >"$OUT/$n.mon.json"
    docker rm -f -v cmp-filler >/dev/null
    jq -r --arg n "$n" '(.window_us - .filler_usage_us) as $o
      | "\($n): other work on the gateway CPU \($o / 1000 | round) ms of \(.window_us / 1000 | round) ms (\($o / .window_us * 10000 | round / 100)%)"' \
      "$OUT/$n.mon.json"
  done
}

set_order() { # round -> ORDER (all three, rotated each round), GO (the two Go gateways, same order)
  local k=$(((R - 1) % 3)) g
  ORDER=("${ALL[@]:$k}" "${ALL[@]:0:$k}")
  GO=()
  for g in "${ORDER[@]}"; do [ "$g" != litellm ] && GO+=("$g"); done
}

# light: 10/s for all three. heavy: ModelMesh and Bifrost only (LiteLLM needs
# about 7 cores for 200/s), at a rate that keeps Bifrost under ~60% of its core.
heavy_rate() { case $1 in real) echo 60 ;; fault) echo 150 ;; *) echo 200 ;; esac; }

phase1() {
  local s g rate
  for R in $(seq $ROUNDS); do
    set_order
    echo "# round $R of $ROUNDS, order ${ORDER[*]}, $(date +%H:%M:%S)"
    for g in "${ORDER[@]}"; do idle_run "$g"; done
    for s in over real fault brk; do
      rate=$(heavy_rate $s)
      [ $s != brk ] && direct_run $s "$s-light" 10 10s # the breaker mock never answers
      for g in "${ORDER[@]}"; do gw_run $s "$s-light" "$g" 10 10s; done
      [ $s != brk ] && direct_run $s "$s-heavy" "$rate" 10s
      for g in "${GO[@]}"; do gw_run $s "$s-heavy" "$g" "$rate" 10s; done
    done
    direct_run shed shed-small 24 30s $SHEDD
    for g in "${ORDER[@]}"; do shed_run shed-small "$g" 24 5 "$(shed_cfg "$g" 60)"; done
    direct_run shed shed-big 400 30s $SHEDD
    for g in "${GO[@]}"; do shed_run shed-big "$g" 400 50 "$(shed_cfg "$g" 1000)"; done
  done
}

# capacity: estimate from phase 1, measure once for 30 s at that rate (CPU per
# request falls as load rises), then run every round at the calibrated rate
phase2() {
  local s g rate
  capacity "$OUT" >"$OUT/capacity-estimate.txt"
  R=0
  echo "# capacity calibration, $(date +%H:%M:%S)"
  for s in over real; do
    for g in "${ALL[@]}"; do
      rate=$(awk -v s=$s -v g=$g '$1 == s && $2 == g {print $3}' "$OUT/capacity-estimate.txt")
      [ -z "$rate" ] && { echo "FAIL no estimate for $s $g"; continue; }
      DUR=$CALD gw_run $s "$s-cal" "$g" "$rate" 10s
    done
  done
  capacity "$OUT" cal >"$OUT/capacity.txt"
  sed 's/^/# capacity: /' "$OUT/capacity.txt"
  for R in $(seq $ROUNDS); do
    set_order
    echo "# capacity round $R of $ROUNDS, order ${ORDER[*]}, $(date +%H:%M:%S)"
    for s in over real; do
      for g in "${ORDER[@]}"; do
        rate=$(awk -v s=$s -v g=$g '$1 == s && $2 == g {print $3}' "$OUT/capacity.txt")
        [ -z "$rate" ] && { echo "FAIL no capacity rate for $s $g"; continue; }
        direct_run $s "$s-cap$rate" "$rate" 10s
        gw_run $s "$s-cap$rate" "$g" "$rate" 10s
      done
    done
  done
}

echo "# compare $WHAT into $OUT, $(date '+%F %T')"
o=$(other_containers)
[ -n "$o" ] && echo "WARN other containers running: $o"
filler_check start
phase1
phase2
filler_check end
summary "$OUT"
echo "# done $(date '+%F %T'): $OUT/summary.md"
