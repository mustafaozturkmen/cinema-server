#!/usr/bin/env bash
# Crash demo: kill -9 one node of the cluster started by run-cluster.sh.
# usage: scripts/kill-node.sh N      (N = 1, 2 or 3; "all" stops every node gracefully)
set -euo pipefail
cd "$(dirname "$0")/.."
n=${1:?usage: kill-node.sh N|all}
if [[ $n == all ]]; then
  pkill -f "^java -jar .*server.jar --node" && echo "stopped all nodes" || echo "no node running"; exit 0
fi
pid=$(pgrep -f "^java -jar .*server.jar --node $n " || true)
if [[ -z $pid ]]; then echo "S$n is not running"; exit 1; fi
kill -9 $pid
echo "killed S$n (pid $pid) with SIGKILL: writes on the other nodes now answer RETRY"
