"""État du DAG principal pour le dernier intervalle UTC terminé."""
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
import sqlite3
import sys
import time


def status(home,day):
    database=home/"airflow.db"
    if not database.exists():
        return None
    with closing(sqlite3.connect(database.resolve().as_uri()+"?mode=ro",uri=True,timeout=10)) as db:
        return db.execute("""SELECT d.run_id,d.state,t.state
            FROM dag_run d LEFT JOIN task_instance t ON d.dag_id=t.dag_id
            AND d.run_id=t.run_id AND t.task_id='daily'
            WHERE d.dag_id='paytanja_daily' AND d.run_type='scheduled'
            AND date(d.data_interval_end)=?""",(day,)).fetchone()


def check(home,day,wait):
    last=()
    for _ in range(420 if wait else 1):
        row=status(home,day)
        if last!=row:
            print("ETAT_DAG",*(row or ("attente",)),flush=True)
            last=row
        if row:
            run,dag,task=row
            if dag=="failed":
                return 2
            if dag=="success" and task in ("success","skipped"):
                if wait:
                    folder=home/"logs"/"dag_id=paytanja_daily"/("run_id="+run)/"task_id=daily"
                    logs=sorted(folder.glob("attempt=*.log"))
                    if logs:
                        for line in logs[-1].read_text(encoding="utf8",errors="replace").splitlines():
                            msg=line.partition(" INFO - ")[2]
                            if msg.startswith(("ENTREE_KAFKA ","AUCUNE_TRANSACTION","BRONZE ","QUALITE ")):
                                print(msg)
                return 0
        if wait:
            time.sleep(5)
    return 3


if __name__=="__main__":
    raise SystemExit(check(Path(sys.argv[1]),sys.argv[2],sys.argv[3]=="wait"))
