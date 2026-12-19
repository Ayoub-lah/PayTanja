"""Vérifier un déclenchement planifié dans une base Airflow de démonstration."""
import os
from contextlib import closing
from pathlib import Path
import sqlite3
import sys
import time


def scheduled(home):
    with closing(sqlite3.connect((home/"airflow.db").resolve().as_uri()+"?mode=ro",
                                 uri=True,timeout=10)) as db:
        rows=db.execute("""SELECT run_id,state FROM dag_run
            WHERE dag_id='paytanja_daily' AND run_type='scheduled'
            ORDER BY execution_date DESC LIMIT 2""").fetchall()
        if len(rows)>1:
            raise ValueError("Plusieurs exécutions dans la base isolée")
        return rows[0] if rows else (None,"attente")


def check_output(home,run,reference):
    task=home/"logs"/"dag_id=paytanja_daily"/("run_id="+run)/"task_id=daily"
    logs=sorted(task.glob("attempt=*.log"))
    if not logs:
        raise ValueError("Journal de la tâche daily introuvable")
    expected=reference.read_text(encoding="utf8").splitlines()
    actual=[]
    for row in logs[-1].read_text(encoding="utf8",errors="replace").splitlines():
        msg=row.partition(" INFO - ")[2]
        if msg.startswith(("BRONZE ","QUALITE ","GOLD ")):
            actual.append(msg)
    if (len(expected)!=10 or expected[:2]!=["BRONZE 301 46","QUALITE 301 301 0"]
        or actual!=expected):
        raise ValueError("Résultats de la tâche différents de la référence")
    return actual


def monitor(home,pid):
    last=None
    for tick in range(120):
        os.kill(pid,0)
        run,state=scheduled(home)
        if state!=last:
            print("DAG",run,state,flush=True)
            last=state
        if tick and tick%6==0:
            print("CHARGE",Path("/proc/loadavg").read_text().strip(),flush=True)
            if run:
                task=home/"logs"/"dag_id=paytanja_daily"/("run_id="+run)/"task_id=daily"
                for log in sorted(task.glob("attempt=*.log"))[-1:]:
                    print("TACHE",log.name,log.stat().st_size,flush=True)
        if state=="failed":
            raise RuntimeError("Échec du DAG")
        if state=="success":
            for row in check_output(home,run,Path("data/suite/ptdemo01/daily.txt")):
                print(row)
            return
        time.sleep(5)
    raise TimeoutError("Délai de vérification du planificateur dépassé")


if __name__=="__main__":
    monitor(Path(sys.argv[1]),int(sys.argv[2]))
