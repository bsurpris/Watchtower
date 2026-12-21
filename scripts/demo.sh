#!/usr/bin/env bash
# Phase 1 demo: two agents, one ingest, load, and three kinds of trouble.
#
#   1. Load on two tenants. "tiny" has a low limit and is throttled; "acme" is not.
#   2. Ingest is killed: both agents retry with growing gaps, their queues grow.
#      Ingest comes back and the queues drain.
#   3. The sink is flipped to down and back: same visible recovery.
#   4. Both agents are stopped with SIGTERM, and print what they could not send.
#
# Run it with `make demo`, which builds the binaries first. It uses its own ports
# (see below), so it can run next to `make up`. It starts and stops only its own
# processes. Logs go to bin/demo/.
set -euo pipefail
cd "$(dirname "$0")/.."

BIN=${BIN:-bin}
GRPC_PORT=${DEMO_GRPC_PORT:-19100}
INGEST_HTTP=${DEMO_INGEST_HTTP_PORT:-19102}
A_HTTP=${DEMO_ACME_HTTP_PORT:-19101}
A_UDP=${DEMO_ACME_UDP_PORT:-18125}
B_HTTP=${DEMO_TINY_HTTP_PORT:-19111}
B_UDP=${DEMO_TINY_UDP_PORT:-18135}
INTERVAL=3 # seconds between status lines

LOGS="$BIN/demo"
mkdir -p "$LOGS"
SECRETS=$(mktemp -d)
START=$(date +%s)
PIDS=""
FAILED=0

for b in ingest agent loadgen; do
  [ -x "$BIN/$b" ] || { echo "missing $BIN/$b: run 'make build' (or 'make demo')" >&2; exit 1; }
done

# Only processes started here are ever signalled.
stop_pid() { # SIGTERM, then wait: a graceful stop
  kill "$1" 2>/dev/null || true
  wait "$1" 2>/dev/null || true
}
kill_pid() { # SIGKILL: a crash, nothing gets to clean up
  kill -KILL "$1" 2>/dev/null || true
  wait "$1" 2>/dev/null || true
}
cleanup() {
  for pid in $PIDS; do stop_pid "$pid"; done
  rm -rf "$SECRETS"
}
trap cleanup EXIT
trap 'echo; echo "interrupted"; exit 130' INT TERM

start_bg() { # start_bg LOGFILE CMD... ; sets LAST_PID
  local log=$1
  shift
  "$@" >>"$log" 2>&1 &
  LAST_PID=$!
  PIDS="$PIDS $LAST_PID"
}

scrape() { curl -fsS --max-time 2 "$1" 2>/dev/null || true; }

# val TEXT NAME [LABEL-SUBSTRING]: sum of the matching series in a /metrics body.
val() {
  printf '%s\n' "$1" | awk -v n="$2" -v l="${3:-}" '
    /^#/ || NF == 0 { next }
    { v = $NF; s = $0; sub(/ +[^ ]+$/, "", s) }
    (s == n || index(s, n "{") == 1) && (l == "" || index(s, l)) { sum += v }
    END { printf "%.0f", sum + 0 }'
}

wait_for_url() { # wait_for_url URL WHAT
  local i
  for i in $(seq 1 100); do
    curl -fsS --max-time 1 "$1" >/dev/null 2>&1 && return 0
    sleep 0.1
  done
  echo "timed out waiting for $2 at $1; see $LOGS" >&2
  exit 1
}

say() { printf '\n== %s\n' "$*"; }
expect() { # expect DESCRIPTION CONDITION-EXIT-STATUS
  if [ "$2" -eq 0 ]; then
    printf '   ok: %s\n' "$1"
  else
    printf '   UNEXPECTED: %s\n' "$1"
    FAILED=1
  fi
}

# ------------------------------------------------------------------ processes

start_ingest() {
  start_bg "$LOGS/ingest.log" "$BIN/ingest" --dev --log-level=warn \
    --grpc-addr="127.0.0.1:$GRPC_PORT" --http-addr="127.0.0.1:$INGEST_HTTP" --tenants=configs/tenants.yaml
  INGEST_PID=$LAST_PID
  wait_for_url "http://127.0.0.1:$INGEST_HTTP/metrics" "ingest"
}

# start_agent NAME KEYFILE HTTP_PORT UDP_PORT [extra flags]
start_agent() {
  local name=$1 key=$2 http=$3 udp=$4
  shift 4
  start_bg "$LOGS/agent-$name.log" "$BIN/agent" \
    --ingest-addr="127.0.0.1:$GRPC_PORT" --api-key-file="$key" --tenant-id="$name" \
    --static-labels="env=demo,tenant=$name" \
    --http-addr="127.0.0.1:$http" --statsd-udp-addr="127.0.0.1:$udp" \
    --statsd-flush-interval=1s --host-interval=3s --batch-flush-interval=500ms \
    --backoff-base=200ms --backoff-cap=5s --shutdown-timeout=5s "$@"
  eval "${name}_PID=$LAST_PID"
  wait_for_url "http://127.0.0.1:$http/healthz" "agent $name"
}

# start_load NAME UDP_PORT RATE METRICS: StatsD lines per second, and how many
# distinct metric names they spread over. Every name becomes several series, so
# the item rate that reaches ingest is a few times METRICS per second.
start_load() {
  start_bg "$LOGS/loadgen-$1.log" "$BIN/loadgen" --mode=statsd --name="$1" \
    --statsd-addr="127.0.0.1:$2" --rate="$3" --metrics="$4" --report-interval=0
  eval "${1}_LOAD_PID=$LAST_PID"
}

# ------------------------------------------------------------------ reporting

status() {
  local a b i
  a=$(scrape "http://127.0.0.1:$A_HTTP/metrics")
  b=$(scrape "http://127.0.0.1:$B_HTTP/metrics")
  i=$(scrape "http://127.0.0.1:$INGEST_HTTP/metrics")
  printf '+%3ss ' $(($(date +%s) - START))
  local n txt
  for n in acme tiny; do
    if [ "$n" = acme ]; then txt=$a; else txt=$b; fi
    printf ' %s[collected=%s sent=%s queued=%s retries(unavailable=%s throttled=%s) dropped=%s]' "$n" \
      "$(val "$txt" agent_items_collected_total)" "$(val "$txt" agent_sent_items_total)" \
      "$(val "$txt" agent_queue_batches)" \
      "$(val "$txt" agent_retries_total 'code="Unavailable"')" "$(val "$txt" agent_retries_total 'code="ResourceExhausted"')" \
      "$(val "$txt" agent_dropped_items_total)"
  done
  if [ -n "$i" ]; then
    printf '\n       ingest[accepted acme=%s tiny=%s | throttled requests acme=%s tiny=%s | sink errors=%s]' \
      "$(val "$i" ingest_accepted_items_total 'tenant="acme"')" "$(val "$i" ingest_accepted_items_total 'tenant="tiny"')" \
      "$(val "$i" ingest_throttled_requests_total 'tenant="acme"')" "$(val "$i" ingest_throttled_requests_total 'tenant="tiny"')" \
      "$(val "$i" ingest_produce_errors_total)"
  else
    printf '\n       ingest[DOWN]'
  fi
  printf '\n'
}

watch_for() { # watch_for SECONDS
  local t=0
  while [ "$t" -lt "$1" ]; do
    sleep "$INTERVAL"
    t=$((t + INTERVAL))
    status
  done
}

metric_of() { # metric_of AGENT-PORT NAME [LABEL]
  val "$(scrape "http://127.0.0.1:$1/metrics")" "$2" "${3:-}"
}

# ------------------------------------------------------------------ the demo

echo "Watchtower Phase 1 demo. Logs in $LOGS/. Ctrl-C stops everything."
printf 'demo keys are public and live in configs/tenants.yaml\n'
printf '%s' acme-demo-key >"$SECRETS/acme.key"
printf '%s' tiny-demo-key >"$SECRETS/tiny.key"
chmod 600 "$SECRETS"/*.key
: >"$LOGS/ingest.log"
rm -f "$LOGS"/agent-*.log "$LOGS"/loadgen-*.log

say "1. Start ingest (--dev, configs/tenants.yaml: acme 100000/s, tiny 500/s) and one agent per tenant"
start_ingest
start_agent acme "$SECRETS/acme.key" "$A_HTTP" "$A_UDP"
# A small queue for the throttled tenant, so counted drops show within a minute.
start_agent tiny "$SECRETS/tiny.key" "$B_HTTP" "$B_UDP" --queue-max-batches=6
start_load acme "$A_UDP" 3000 200
start_load tiny "$B_UDP" 8000 800
echo "   acme sends about 1,200 items/s, tiny about 4,800 items/s against its limit of 500."
echo "   Watch tiny: ResourceExhausted retries, a growing queue, then queue_full drops."
echo "   acme is never throttled."
watch_for 15
expect "tiny was throttled (ResourceExhausted retries)" "$([ "$(metric_of "$B_HTTP" agent_retries_total 'code="ResourceExhausted"')" -gt 0 ] && echo 0 || echo 1)"
expect "acme was not throttled" "$([ "$(metric_of "$A_HTTP" agent_retries_total 'code="ResourceExhausted"')" -eq 0 ] && echo 0 || echo 1)"

say "2. Kill ingest (SIGKILL). The agents keep collecting and retry with growing gaps."
before_a=$(metric_of "$A_HTTP" agent_retries_total 'code="Unavailable"')
kill_pid "$INGEST_PID"
q_before=$(metric_of "$A_HTTP" agent_queue_batches)
watch_for 9
expect "acme retried against the dead ingest" "$([ "$(metric_of "$A_HTTP" agent_retries_total 'code="Unavailable"')" -gt "$before_a" ] && echo 0 || echo 1)"
expect "acme's queue grew while ingest was down" "$([ "$(metric_of "$A_HTTP" agent_queue_batches)" -gt "$q_before" ] && echo 0 || echo 1)"

say "   Restart ingest on the same address. The queues drain."
start_ingest
watch_for 12
expect "acme's queue drained after ingest came back" "$([ "$(metric_of "$A_HTTP" agent_queue_batches)" -le 2 ] && echo 0 || echo 1)"

say "3. Flip the sink to down (ingest stays up and answers Unavailable), then back up."
before_a=$(metric_of "$A_HTTP" agent_retries_total 'code="Unavailable"')
printf '   '
curl -fsS -XPOST "http://127.0.0.1:$INGEST_HTTP/debug/sink?down=true"
watch_for 9
expect "acme retried while the sink was down" "$([ "$(metric_of "$A_HTTP" agent_retries_total 'code="Unavailable"')" -gt "$before_a" ] && echo 0 || echo 1)"
printf '   '
curl -fsS -XPOST "http://127.0.0.1:$INGEST_HTTP/debug/sink?down=false"
watch_for 12
expect "acme's queue drained after the sink came back" "$([ "$(metric_of "$A_HTTP" agent_queue_batches)" -le 2 ] && echo 0 || echo 1)"

say "4. Stop the load, then stop both agents with SIGTERM. Each prints what it could not send."
stop_pid "$acme_LOAD_PID"
stop_pid "$tiny_LOAD_PID"
status
stop_pid "$acme_PID"
stop_pid "$tiny_PID"
for n in acme tiny; do
  printf '   %s: ' "$n"
  grep '"msg":"agent stopped"' "$LOGS/agent-$n.log" | tail -1 |
    sed -E 's/.*"unsent_batches":([0-9]+),"unsent_samples":([0-9]+),"unsent_logs":([0-9]+).*/unsent batches=\1 samples=\2 logs=\3/' ||
    echo "(no summary logged)"
done
echo "   Anything unsent was counted as dropped with reason=shutdown, not lost silently."

echo
if [ "$FAILED" -eq 0 ]; then
  echo "Demo finished; everything behaved as expected."
else
  echo "Demo finished, but some expectations above failed (see UNEXPECTED)." >&2
  exit 1
fi
