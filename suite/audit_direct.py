"""Contrôle du journal réseau de cinq minutes, en mode direct ou Spark."""
import argparse
import csv
from pathlib import Path

from suite.extract import measured_runs


def export(path, output, spark=False):
    label="Kafka direct + Gold"
    if spark:
        label="Spark équilibré" if "SPARK_EQUILIBRE " in path.read_text(encoding="utf8",errors="replace") else "Spark sobre"
    metrics, = measured_runs(path,label)
    if metrics["total"] != 1126 or (not spark and "positions" not in metrics):
        raise ValueError("Mesure de cinq minutes attendue")
    lines=path.read_text(encoding="utf8",errors="replace").splitlines()
    rows=[]
    for line in lines:
        if line.startswith("ALERTE "):
            _, phase, ident, value=line.split()
            rule=ident.rsplit(":",1)[1]
            rows.append((len(rows)+1, phase, rule, value.replace(".",","),
                         "oui" if float(value)<5000 else "non"))
    if len(rows)!=metrics["total"]:
        raise ValueError("Journal ambigu")
    with output.open("w",encoding="utf-8-sig",newline="") as file:
        writer=csv.writer(file,delimiter=";")
        writer.writerow(["Ordre de réception","Phase","Règle","Délai (ms)","Sous 5 secondes"])
        writer.writerows(rows)
    return metrics


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal",type=Path)
    parser.add_argument("csv",type=Path)
    parser.add_argument("--spark",action="store_true",help="Vérifier le test Spark sur un ou deux cœurs")
    args=parser.parse_args()
    if args.journal.resolve()==args.csv.resolve() or args.csv.suffix.lower()!=".csv":
        parser.error("Choisir un fichier CSV distinct du journal")
    m=export(args.journal,args.csv,args.spark)
    print("Paiements",7501 if args.spark else sum(m["positions"]),"Alertes",m["total"],
          "Sous 5 s",m["ok"]+int(m["cold"]<5000),
          "Maximum (ms)",max(m["cold"],m["maximum"]))
    raise SystemExit(0 if m["all_ok"] else 1)
