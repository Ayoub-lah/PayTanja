#!/bin/bash
set -euo pipefail
cd ~/PayTanja
export PT_RUN=${PT_RUN:-ptdemo01}
[[ "$PT_RUN" =~ ^ptdemo[a-z0-9]+$ ]]
dir=data/suite/$PT_RUN
mkdir -p "$dir"
docker compose start
docker compose ps
.venv/bin/python tests/test_fraud_rules.py
.venv/bin/python -m suite.offline
.venv/bin/python -m suite.test_local
if ! test -f "$dir/transactions.json"; then
  bash suite/demo.sh
fi
if ! test -s "$dir/replay.txt"; then
  for step in daily replay; do
    bash suite/run.sh "$step" > "$dir/$step.log" 2>&1
    grep -E '^(BRONZE|GOLD|QUALITE)' "$dir/$step.log" > "$dir/$step.txt"
  done
fi
.venv/bin/python -m suite.verify
.venv-suite/bin/python -u -m suite.recent
bash suite/airflow.sh check
bash suite/airflow.sh test
echo CONTROLES_TERMINES
