#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER_FILE="$ROOT/var/fdb.cluster"
DATA_DIR="$ROOT/var/fdb-data"
PID_FILE="$ROOT/var/fdbserver.pid"

command -v pgrep >/dev/null 2>&1 || { echo "pgrep not found" >&2; exit 1; }

is_local_fdb() {
    grep -Fzxq -- "$CLUSTER_FILE" "/proc/$1/cmdline" 2>/dev/null &&
        grep -Fzxq -- "$DATA_DIR" "/proc/$1/cmdline" 2>/dev/null
}

mapfile -t candidates < <(pgrep -f -- '(^|[[:space:]])-C[[:space:]]' || true)
if [ -f "$PID_FILE" ]; then
    pid="$(cat "$PID_FILE")"
    [[ "$pid" =~ ^[1-9][0-9]*$ && "$pid" != 1 ]] || { echo "invalid FDB PID in $PID_FILE" >&2; exit 1; }
    candidates+=("$pid")
fi

for pid in "${candidates[@]}"; do
    if ! is_local_fdb "$pid"; then
        continue
    fi
    if ! kill -TERM "$pid" && is_local_fdb "$pid"; then
        echo "failed to stop foundationdb process $pid" >&2
        exit 1
    fi
    for _ in $(seq 1 30); do
        if ! is_local_fdb "$pid"; then
            break
        fi
        sleep 0.5
    done
    if is_local_fdb "$pid"; then
        echo "foundationdb process $pid did not stop within 15 seconds" >&2
        exit 1
    fi
done

rm -f -- "$PID_FILE"
echo "foundationdb stopped"
