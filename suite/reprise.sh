set -euo pipefail
cd ~/PayTanja
free -h
df -h .
docker compose start
docker ps -a --format '{{.Names}} {{.Status}}'
ls -lh data/suite
ls .venv-airflow/bin/airflow || true
.venv-suite/bin/python -c 'import cassandra;print(cassandra.__version__)' || true
for n in $(seq 1 10); do
 if .venv/bin/python -m tests.verify_alerts --manifest data/resilience/expected_alerts_after_crash.json --expected-total 4; then echo REFERENCE_OK; break; fi
 sleep 5
 if [[ $n == 10 ]]; then exit 2; fi
done
bash suite/demo.sh
.venv/bin/python -m suite.verify
