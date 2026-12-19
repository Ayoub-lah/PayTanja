from datetime import datetime, timedelta, timezone
from pathlib import Path
import os
from airflow import DAG
from airflow.operators.bash import BashOperator

project = Path.home() / "PayTanja"
with DAG("paytanja_daily", start_date=datetime(2026,1,1,tzinfo=timezone.utc),
         schedule="@daily", catchup=False, max_active_runs=1,
         default_args={"retries":1,"retry_delay":timedelta(minutes=1)},
         tags=["paytanja","iceberg"]) as dag:
    def task(step):
        target=os.getenv("PT_RUN","ptmain")
        command="bash suite/run.sh "+step+" '{{ ds }}'"
        if target=="ptmain" and step=="daily":
            command="set -e; .venv/bin/python -m suite.daily_input; "+command
        return BashOperator(task_id=step, cwd=str(project),
            bash_command=command, skip_on_exit_code=99,
            append_env=True, env={"PT_RUN":target},
            execution_timeout=timedelta(minutes=30))
    if os.environ.get("PT_LIGHT")=="1":
        # Une seule JVM. daily appelle bronze, silver puis gold, qui vérifie la qualité.
        task("daily")
    else:
        task("bronze") >> task("silver") >> task("quality") >> task("gold")
