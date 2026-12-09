#!/usr/bin/env bash
# Starts the standard 3-node C2 cluster on this machine:
#   S1 = phones 5050 / peers 6050,  S2 = 5051 / 6051,  S3 = 5052 / 6052
# usage: scripts/run-cluster.sh [--no-dmutex] [--hold-ttl S] [--dmutex-timeout S] [--quiet] [--windows] [--build]
#   logs go to logs/S<n>.log; the combined coloured log is shown here; Ctrl-C stops all 3 nodes.
#   --windows  open each node in its own ptyxis window instead (close the windows or run kill-node.sh all to stop)
set -euo pipefail
cd "$(dirname "$0")/.."
JAR=server/build/libs/server.jar
EXTRA=() WINDOWS=0 BUILD=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-dmutex|--quiet) EXTRA+=("$1"); shift ;;
    --hold-ttl|--dmutex-timeout) EXTRA+=("$1" "$2"); shift 2 ;;
    --windows) WINDOWS=1; shift ;;
    --build) BUILD=1; shift ;;
    -h|--help) sed -n '2,7p' "$0"; exit 0 ;;
    *) echo "unknown option $1" >&2; exit 2 ;;
  esac
done
if [[ $BUILD == 1 || ! -f $JAR ]]; then ./gradlew -q :server:jar; fi
mkdir -p logs
PIDS=()
for n in 1 2 3; do
  peers=()
  for m in 1 2 3; do [[ $m != "$n" ]] && peers+=("127.0.0.1:$((6049 + m))"); done
  args=(--node "$n" --port $((5049 + n)) --peer-port $((6049 + n)) --peers "$(IFS=,; echo "${peers[*]}")" "${EXTRA[@]}")
  : > "logs/S$n.log"
  if [[ $WINDOWS == 1 ]]; then
    ptyxis --new-window -- bash -c "cd '$PWD' && java -jar $JAR ${args[*]} 2>&1 | tee logs/S$n.log; echo; read -p 'S$n stopped, Enter to close'" &
  else
    java -jar "$JAR" "${args[@]}" > "logs/S$n.log" 2>&1 &
    PIDS+=($!)
    echo "$!" > "logs/S$n.pid"
  fi
done
if [[ $WINDOWS == 1 ]]; then
  echo "3 nodes started in ptyxis windows (logs/S1..S3.log). Stop one with scripts/kill-node.sh N, all with scripts/kill-node.sh all"
  exit 0
fi
cleanup() {
  trap - INT TERM EXIT
  echo; echo "stopping S1 S2 S3 ..."
  kill "${PIDS[@]}" 2>/dev/null || true
  wait "${PIDS[@]}" 2>/dev/null || true
  kill "$TAILPID" 2>/dev/null || true
  rm -f logs/S?.pid
}
trap cleanup INT TERM EXIT
echo "S1 5050/6050  S2 5051/6051  S3 5052/6052   (pids ${PIDS[*]})   Ctrl-C stops all"
tail -q -n +1 -F logs/S1.log logs/S2.log logs/S3.log 2>/dev/null &
TAILPID=$!
wait "${PIDS[@]}" || true
