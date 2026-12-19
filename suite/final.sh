set -euo pipefail
cd ~/PayTanja
free -h
uptime
df -h .
docker compose start
docker ps --format '{{.Names}} {{.Status}}'
folder=data/suite/ptdemo01
grep -E 'Exception|ERROR|Caused by:|Marking task' "$folder/airflow.log" | tail -15 || true
if docker compose exec -T spark ps -eo args | grep -q '[o]rg.apache.spark.deploy.SparkSubmit'; then echo 'Spark occupe'; exit 1; fi
if test "$(docker inspect --format '{{.State.Running}}' paytanja-cass)" = true; then
  docker stop -t 90 paytanja-cass
fi
sleep 12
export PT_RUN=ptdemo05 PT_ENGINE=local
.venv/bin/python -B -m unittest suite.test_batch suite.test_local
if ! .venv/bin/python -u -m suite.bench; then tail -40 data/suite/ptdemo05/stream.log; fi
export PT_RUN=ptdemo01 PT_ENGINE=double PT_LIGHT=1
bash suite/airflow.sh check
if ! bash suite/airflow.sh test 2026-12-16T12:00:00+00:00 > "$folder/light.log" 2>&1; then tail -55 "$folder/light.log"; exit 1; fi
grep -E 'BRONZE |QUALITE |GOLD |Marking task|DagRun Finished' "$folder/light.log"
grep -q 'DagRun Finished:.*state=success' "$folder/light.log"
echo DAG_OK
