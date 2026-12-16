#!/usr/bin/env bash
# Idempotency proof: run the same day twice; COUNT(*) in gold must not change.
# Usage:  bash src/check_idempotency.sh 2026-11-03
set -e
DAY=${1:-2026-11-03}
cd "$(dirname "$0")/.."

count() { python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb', read_only=True).execute('SELECT COUNT(*) FROM gold').fetchone()[0])"; }

whoami; date; echo "ID: 2026201225"
echo "== run 1: $DAY"
python src/pipeline.py "$DAY" 2>&1 | grep -E "PIPELINE_DONE"
C1=$(count); echo "COUNT(*) after run 1: $C1"
echo "== run 2: $DAY (same day again)"
python src/pipeline.py "$DAY" 2>&1 | grep -E "PIPELINE_DONE"
C2=$(count); echo "COUNT(*) after run 2: $C2"

if [ "$C1" = "$C2" ]; then echo "IDEMPOTENT: OK ($C1 = $C2)"; else echo "NOT IDEMPOTENT: $C1 != $C2"; exit 1; fi
