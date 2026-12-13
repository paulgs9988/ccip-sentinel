#!/usr/bin/env bash
# Runs CCIP Sentinel on this machine against two local development chains that
# carry simulated CCIP traffic, and serves the dashboard.
#
# Everything this script starts, it stops; the database it creates, it drops.
# Nothing here reaches a public network. `make demo` builds what it needs and
# then calls it.
#
# Environment:
#   DEMO_POSTGRES_URL    a PostgreSQL 17 server on which a database may be created
#   DEMO_SECONDS         stop by itself after this many seconds, and fail unless a message was
#                        tracked to its execution by then (default: run until interrupted)
#   DEMO_KEEP_DATABASE   set to 1 to leave the database in place afterwards
#   DEMO_SIMULATOR_FLAGS flags for the simulator (default "-unexecuted-rate 0.1": in about one
#                        tick out of ten it sends one more message, which is never executed,
#                        so that there is something to detect)
#   SENTINEL_BIN, SIMULATOR_BIN, ANVIL, GO, DEMO_STATIC_DIR, DEMO_DIR override paths
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

server_url="${DEMO_POSTGRES_URL:-postgres://sentinel:sentinel@127.0.0.1:55432/sentinel?sslmode=disable}"
database="sentinel_demo"
run_dir="${DEMO_DIR:-$root/.cache/demo}"
sentinel="${SENTINEL_BIN:-$root/bin/sentinel}"
simulator="${SIMULATOR_BIN:-$root/bin/simulator}"
static_dir="${DEMO_STATIC_DIR:-$root/web/dist}"
anvil="${ANVIL:-anvil}"
go="${GO:-go}"
seconds="${DEMO_SECONDS:-0}"
listen="127.0.0.1:8080"

fail() {
  echo "demo: $*" >&2
  exit 1
}

command -v "$anvil" >/dev/null 2>&1 || fail "anvil not found: install Foundry (https://getfoundry.sh) or set ANVIL"
command -v curl >/dev/null 2>&1 || fail "curl is required"
[ -x "$sentinel" ] || fail "$sentinel is missing: run 'make demo', which builds it"
[ -x "$simulator" ] || fail "$simulator is missing: run 'make demo', which builds it"
[ -f "$static_dir/index.html" ] || fail "$static_dir has no dashboard build: run 'make demo', which builds it"

port_in_use() {
  (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
}
for port in 8545 8546 8080; do
  if port_in_use "$port"; then
    fail "port $port is in use; the demo needs 8545 and 8546 for the chains and 8080 for the service"
  fi
done

mkdir -p "$run_dir"
pids=()
sentinel_pid=""
database_url=""
interrupted=0

gone() {
  ! kill -0 "$1" 2>/dev/null
}

# Waits until a process this script started has ended, for at most $2 quarter seconds.
wait_gone() {
  local pid="$1" ticks="$2"
  while [ "$ticks" -gt 0 ] && ! gone "$pid"; do
    sleep 0.25
    ticks=$((ticks - 1))
  done
  gone "$pid"
}

terminate() {
  local pid="$1"
  if ! gone "$pid"; then
    kill -TERM "$pid" 2>/dev/null
    wait_gone "$pid" 80 || kill -KILL "$pid" 2>/dev/null
  fi
  wait "$pid" 2>/dev/null
}

cleanup() {
  set +e
  trap - EXIT TERM
  trap '' INT HUP
  if [ "$interrupted" = 1 ]; then printf '\nStopping the demo.\n'; fi
  if [ -n "$sentinel_pid" ]; then
    # Ctrl-C in a terminal interrupts the service together with this script,
    # and the service takes a second signal as an order to exit at once. So
    # after an interrupt it gets the time its own shutdown deadline allows
    # before it is signalled.
    if [ "$interrupted" = 1 ]; then wait_gone "$sentinel_pid" 80; fi
    terminate "$sentinel_pid"
  fi
  local index="${#pids[@]}"
  while [ "$index" -gt 0 ]; do
    index=$((index - 1))
    terminate "${pids[$index]}"
  done
  if [ -n "$database_url" ] && [ "${DEMO_KEEP_DATABASE:-0}" != 1 ]; then
    "$go" run ./tools/demo/db drop "$server_url" "$database"
  fi
}
trap cleanup EXIT
# Ctrl-C is how the demo is meant to end, so it is not reported as a failure.
trap 'interrupted=1; exit 0' INT
trap 'exit 143' TERM HUP

wait_for() {
  local what="$1" tries=0
  shift
  until "$@"; do
    tries=$((tries + 1))
    if [ "$tries" -ge 240 ]; then fail "$what did not come up; the logs are in $run_dir"; fi
    sleep 0.25
  done
}

database_url="$("$go" run ./tools/demo/db create "$server_url" "$database")" ||
  fail "no database: start a PostgreSQL 17 ('make test-db-up' starts one with Docker) or set DEMO_POSTGRES_URL"

"$anvil" --host 127.0.0.1 --port 8545 --chain-id 31337 --slots-in-an-epoch 1 --silent >"$run_dir/anvil-a.log" 2>&1 &
pids+=("$!")
"$anvil" --host 127.0.0.1 --port 8546 --chain-id 31338 --slots-in-an-epoch 1 --silent >"$run_dir/anvil-b.log" 2>&1 &
pids+=("$!")

chain_up() {
  curl -s -m 2 -o /dev/null -H 'content-type: application/json' \
    -d '{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}' "http://127.0.0.1:$1"
}
wait_for "the local chain on port 8545" chain_up 8545
wait_for "the local chain on port 8546" chain_up 8546

# The simulator deploys the harness contracts and then produces traffic. The
# service looks for the Router at the address the deployment gives it, so it
# starts only once the first action has been taken.
# shellcheck disable=SC2086 # the flags are meant to be split into words
"$simulator" ${DEMO_SIMULATOR_FLAGS--unexecuted-rate 0.1} >"$run_dir/simulator.log" 2>&1 &
pids+=("$!")
simulator_started() {
  grep -q 'simulator action' "$run_dir/simulator.log"
}
wait_for "the simulator" simulator_started

# The configuration is the repository's simulated one, with two changes: the
# lateness thresholds are short, so that a message the simulator leaves
# unexecuted raises an incident within minutes, and the dashboard is served.
config="$run_dir/demo.yaml"
grep -q 'delayedAfter: 15m' config/simulated.yaml || fail "config/simulated.yaml no longer has the thresholds this script shortens"
grep -q 'stalledAfter: 2h' config/simulated.yaml || fail "config/simulated.yaml no longer has the thresholds this script shortens"
sed -e 's/delayedAfter: 15m/delayedAfter: 1m/' -e 's/stalledAfter: 2h/stalledAfter: 5m/' config/simulated.yaml >"$config"
printf '\nhttp:\n  listen: %s\n  staticDir: %s\n' "$listen" "$static_dir" >>"$config"

export SENTINEL_DATABASE_URL="$database_url"
"$sentinel" config check --config "$config" >"$run_dir/config-check.log" 2>&1 ||
  fail "the generated configuration was refused; see $run_dir/config-check.log"
"$sentinel" migrate up --database-url "$database_url" >"$run_dir/migrate.log" 2>&1 ||
  fail "the migrations failed; see $run_dir/migrate.log"
"$sentinel" run --config "$config" >"$run_dir/sentinel.log" 2>&1 &
sentinel_pid="$!"

service_ready() {
  [ "$(curl -s -m 2 -o /dev/null -w '%{http_code}' "http://$listen/readyz")" = 200 ]
}
wait_for "the service" service_ready

cat <<TEXT

CCIP Sentinel is running against two local chains with simulated traffic.

  Dashboard   http://$listen/
  API         http://$listen/api/v1/messages
  Metrics     http://$listen/metrics
  Logs        $run_dir

A message counts as delayed after 1 minute here and as stalled after 5, so
that the messages the simulator leaves unexecuted raise an incident within a
few minutes. Press Ctrl-C to stop.

TEXT

if [ "$seconds" -gt 0 ]; then
  sleep "$seconds"
  overview="$(curl -s -m 5 "http://$listen/api/v1/stats/overview")"
  echo "Stopping after $seconds seconds. Messages by state:"
  echo "$overview"
  case "$overview" in
    *'"executed":0'* | '') fail "no message was tracked to its execution in $seconds seconds; the logs are in $run_dir" ;;
    *'"executed":'*) ;;
    *) fail "the overview has no count of executed messages; the logs are in $run_dir" ;;
  esac
else
  status=0
  wait "$sentinel_pid" || status=$?
  fail "the service stopped by itself with status $status; its log is $run_dir/sentinel.log"
fi
