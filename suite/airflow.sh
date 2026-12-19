#!/bin/bash
set -euo pipefail
cd ~/PayTanja
export AIRFLOW_HOME="$HOME/PayTanja/data/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$HOME/PayTanja/suite/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=SequentialExecutor
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS=False
export PATH="$HOME/PayTanja/.venv-airflow/bin:$PATH"
export PT_RUN=${PT_RUN:-ptdemo01}
af=.venv-airflow/bin/airflow
case "$1" in
check)
  "$af" db migrate
  "$af" dags list-import-errors
  "$af" tasks list paytanja_daily --tree
  ;;
test)
  [[ "$PT_RUN" == ptdemo* ]]
  "$af" dags test paytanja_daily "${2:-$(date -u +%F)}"
  ;;
schedule)
  [[ "$PT_RUN" == ptmain ]]
  "$af" dags unpause paytanja_daily
  exec "$af" scheduler
  ;;
*) exit 2;;
esac
