#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FDBSERVER="${FDBSERVER:-/usr/sbin/fdbserver}"
FDBCLI="${FDBCLI:-fdbcli}"
CLUSTER_FILE="$ROOT/var/fdb.cluster"
DATA_DIR="$ROOT/var/fdb-data"
LOG_DIR="$ROOT/var/log"
ADDRESS="127.0.0.1:14500"

command -v "$FDBCLI" >/dev/null 2>&1 || { echo "fdbcli not found" >&2; exit 1; }
[ -x "$FDBSERVER" ] || { echo "fdbserver not found at $FDBSERVER" >&2; exit 1; }

mkdir -p "$DATA_DIR" "$LOG_DIR"
echo "kf:fdb@$ADDRESS" > "$CLUSTER_FILE"

fdb_status() {
    "$FDBCLI" -C "$CLUSTER_FILE" --exec "status minimal" --timeout 10 2>/dev/null || true
}

if fdb_status | grep -qi "database is available"; then
    echo "foundationdb already running at $ADDRESS"
    exit 0
fi

nohup "$FDBSERVER" -p "$ADDRESS" -C "$CLUSTER_FILE" -d "$DATA_DIR" --logdir "$LOG_DIR" \
    > "$LOG_DIR/fdbserver.out" 2>&1 &
echo $! > "$ROOT/var/fdbserver.pid"

"$FDBCLI" -C "$CLUSTER_FILE" --exec "configure new single memory" --timeout 30 \
    > /dev/null 2>&1 || true

for _ in $(seq 1 30); do
    if fdb_status | grep -qi "database is available"; then
        echo "foundationdb ready at $ADDRESS"
        exit 0
    fi
    sleep 0.5
done

echo "foundationdb failed to become ready, see $LOG_DIR/fdbserver.out" >&2
exit 1
