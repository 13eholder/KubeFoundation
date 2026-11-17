#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ -L "$ROOT/var" || -L "$ROOT/var/fdb-data" || -L "$ROOT/var/log" ]]; then
    echo "refusing to clear symlinked FDB directories" >&2
    exit 1
fi

"$ROOT/scripts/down-fdb.sh"

rm -rf -- "$ROOT/var/fdb-data"
rm -f -- "$ROOT/var/fdb.cluster" "$ROOT/var/fdbserver.pid" \
    "$ROOT/var/log/fdbserver.out" "$ROOT/var/log"/trace.*
echo "foundationdb data and logs cleared"
