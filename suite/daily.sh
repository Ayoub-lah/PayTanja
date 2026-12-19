#!/bin/bash
# Une seule exécution planifiée par journée UTC, sans JVM permanente.
set -euo pipefail
umask 077
cd "$HOME/PayTanja"
export LC_ALL=C.UTF-8 TZ=UTC PT_RUN=ptmain PT_LIGHT=1 PT_ENGINE=double PT_GROUPED=0
export PATH="$PWD/.venv-airflow/bin:/usr/local/bin:/usr/bin:/bin"
unset AIRFLOW_CONFIG AIRFLOW__CORE__SQL_ALCHEMY_CONN
export AIRFLOW_HOME="$PWD/data/airflow-daily"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/suite/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False
export AIRFLOW__SCHEDULER__PARSING_PROCESSES=1 AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL=120
mkdir -p "$AIRFLOW_HOME" data/suite
exec 7>"$AIRFLOW_HOME/launch.lock"
flock -n 7 || exit 75
day=$(date -u +%F)
if [[ -f "$AIRFLOW_HOME/ready" ]]; then
  result=0
  .venv/bin/python -m suite.daily_status "$AIRFLOW_HOME" "$day" check || result=$?
  if ((result==0)); then echo "DEJA_TRAITE $day"; exit 0; fi
  if ((result!=3)); then echo "VERIFIER_DAG $day"; exit "$result"; fi
fi
exec 8>data/suite/mesures.lock
flock -n 8 || exit 75
date -u
bash suite/health.sh
running=$(timeout 20 docker compose ps --status running --services)
for service in kafka-1 kafka-2 kafka-3 spark; do
  grep -Fxq "$service" <<<"$running" || { echo "SERVICE_ABSENT $service"; exit 75; }
done
if [[ ! -f "$AIRFLOW_HOME/ready" ]]; then
  nice -n 10 airflow db migrate >"$AIRFLOW_HOME/migrate.log" 2>&1
  touch "$AIRFLOW_HOME/ready"
fi
source suite/handover.sh
pid=
finish(){
  if [[ -n $pid ]]; then
    if kill -0 "$pid" 2>/dev/null; then kill -TERM "$pid" || true; fi
    wait "$pid" || true
  fi
  restore_live || echo "VERIFIER_REPRISE"
}
trap finish EXIT
pause_live
nice -n 10 airflow scheduler >"$AIRFLOW_HOME/scheduler-$day.log" 2>&1 &
pid=$!
result=0
.venv/bin/python -u -m suite.daily_status "$AIRFLOW_HOME" "$day" wait || result=$?
if ((result)); then
  tail -20 "$AIRFLOW_HOME/scheduler-$day.log"
  exit "$result"
fi
trap - EXIT
finish
echo "JOURNEE_OK $day"
