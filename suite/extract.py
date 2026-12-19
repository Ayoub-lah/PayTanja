"""Reconstruire la vue agrégée depuis les journaux transférés par SSH."""
import json
import math
from statistics import median
from pathlib import Path
from suite.verify import verify

GOLD_SHA256="d88fbcf0d29fad94863558950c134dccb43f8b748439022f5a61319e560473b2"

def direct_evidence(rows,name):
    saved,=[r.split()[2:] for r in rows if r.startswith(f"ETAT_OK {name}-tx ")]
    positions=list(map(int,saved))
    if len(positions)!=6 or min(positions)<0 or sum(positions)!=7501:
        raise ValueError("Positions des six partitions invalides")
    if not any(r.split()==[GOLD_SHA256,f"data/suite/{name}/gold.json"] for r in rows):
        raise ValueError("Empreinte Gold inconnue")
    if "FIN_STABILITE" not in rows:
        raise ValueError("Contrôle final absent")
    return positions

def measured_runs(path,label):
    text=path.read_text(encoding="utf8",errors="replace")
    for section in ("\n"+text).split("\nESSAI ")[1:]:
        rows=section.splitlines()
        name,blocks=rows[0].split()
        blocks=int(blocks)
        if not any(x.startswith("SLA_") for x in rows):
            continue
        alerts=[r.split() for r in rows if r.startswith("ALERTE ")]
        size=45*blocks
        if (len(alerts)!=size+1 or len({a[2] for a in alerts})!=size+1
            or f"OFFSETS_OK {name}-alert {size+1}" not in rows
            or f"OFFSETS_OK {name}-tx {blocks*300+1}" not in rows):
            raise ValueError(f"Audit Kafka incomplet pour {name}")
        cold,=[float(a[-1]) for a in alerts if a[1]=="froid"]
        sequence=[float(a[-1]) for a in alerts if a[1]=="charge"]
        durations=sorted(sequence)
        if len(durations)!=size or not all(math.isfinite(x) and x>=0 for x in [cold]+durations):
            raise ValueError("Latences non valides")
        rate,=[float(x.split()[1]) for x in rows if x.startswith("DEBIT ")]
        if not math.isfinite(rate) or rate<=0:
            raise ValueError("Débit invalide")
        passed=rate>=24.9 and max(cold,max(durations))<5000
        status,count,peak=next(x.split() for x in rows if x.startswith("SLA_"))
        if (status!=("SLA_OK" if passed else "SLA_NON_ATTEINT")
            or int(count)!=size+1 or float(peak)!=max(cold,max(durations))):
            raise ValueError("Bilan incompatible avec les alertes")
        batches=[x.split() for x in rows if x.startswith("BATCH ")]
        timing={}
        if batches:
            timing.update(lots=len(batches),lecture_max_ms=max(int(b[4]) for b in batches),
                          etat_kafka_max_ms=max(int(b[6]) for b in batches))
        if label=="Spark sobre":
            if "SPARK_SOBRE local[1] True 1400 milliseconds" not in rows or "VM_APRES_OK" not in rows:
                raise ValueError("Configuration Spark ou contrôle final de la VM absent")
        if label=="Spark équilibré":
            if "SPARK_EQUILIBRE local[2] True 1200 milliseconds" not in rows or "VM_APRES_OK" not in rows:
                raise ValueError("Configuration Spark ou contrôle final de la VM absent")
        if label.startswith("Spark duo groupé") or label in ("Spark sobre","Spark équilibré"):
            if ("PUBLICATION_JVM_OK" not in rows or "FIN_STABILITE" not in rows
                or blocks!=25 or sum(int(b[2]) for b in batches)!=7501):
                raise ValueError("Publication groupée ou contrôle final incomplet")
        if blocks==25:
            if label=="Kafka direct + Gold":
                timing["positions"]=direct_evidence(rows,name)
            timing["segments"]=[]
            for start in range(0,size,225):
                sample=sorted(sequence[start:start+225])
                timing["segments"].append(dict(plage=f"{start+1}–{start+len(sample)}",
                    median=median(sample),p95=sample[math.ceil(.95*len(sample))-1],
                    peak=max(sample),late=sum(v>=5000 for v in sample)))
            start_time,=[float(r.split()[1]) for r in rows if r.startswith("DEMARRAGE_MOTEUR_S ")]
            timing["startup"]=start_time
        rules={}
        for rule,num in (("rafale",20*blocks),("montant_anormal",25*blocks+1)):
            parts=[float(a[-1]) for a in alerts if a[2].endswith(":"+rule)]
            if len(parts)!=num: raise ValueError("Nombre d'alertes par règle incorrect")
            rules[rule]={"total":num,"late":sum(v>=5000 for v in parts),"max_ms":max(parts)}
        yield dict(engine=f"{label} · {blocks*12} s",cold=cold,n=size,rate=rate,
                   run=name,detail=rules,total=size+1,all_ok=passed,**timing,
                   median=median(durations),p95=durations[math.ceil(size*.95)-1],
                   maximum=max(durations),ok=sum(v<5000 for v in durations))

def extract():
    output=Path("resultats")
    output.mkdir(exist_ok=True)
    lines=Path("RepriseVM.log").read_text(encoding="utf8",errors="replace").splitlines()
    values={"errors":[],"seen":{},"expected":{}}
    for line in lines:
        if line.startswith(("ALERTE froid ","ALERTE charge ")):
            _,phase,ident,latency=line.split()
            if ident in values["seen"]: raise ValueError("doublon")
            values["seen"][ident]=float(latency)
            values["expected"][ident]=[phase,None]
    if len(values["seen"])!=46: raise ValueError("alertes incompletes")
    (output/"latences.json").write_text(json.dumps(values))
    stage=None
    result={"daily":[],"replay":[]}
    for line in Path("Integration.log").read_text(encoding="utf8",errors="replace").splitlines():
        if line=="COMBINED": break
        if line in ("START daily","START replay"):
            stage=line.split()[-1]
        if stage and line.startswith(("BRONZE ","QUALITE ","GOLD ")):
            result[stage].append(line)
    for name,data in result.items():
        (output/(name+".txt")).write_text("\n".join(data),encoding="utf8")
    verify(output)
    if Path("Finalisation.log").exists():
        log=Path("Finalisation.log").read_text(encoding="utf8",errors="replace").splitlines()
        if "DAG_OK" in log:
            airflow=list(dict.fromkeys(line.split(" INFO - ",1)[1] for line in log
                if " INFO - " in line and line.split(" INFO - ",1)[1].startswith(("BRONZE ","QUALITE ","GOLD "))))
            if airflow!=result["daily"]:
                raise ValueError("Résultats du DAG divergents")
            (output/"airflow.txt").write_text("\n".join(airflow),encoding="utf8")
            print("AIRFLOW résultats identiques", len(airflow))
    measurements=[]
    for filename,engine in [("RepriseVM.log","Deux branches Spark"),("Integration.log","État combiné"),("Latence.log","Micro-lots avec Airflow"),("Isole.log","Micro-lots isolés"),("Finalisation.log","Micro-lots après reprise"),("Moyennes.log","Moyennes en mémoire"),("Parallele.log","Deux tâches de lecture")]:
        if not Path(filename).exists():
            continue
        rows=Path(filename).read_text(encoding="utf8",errors="replace").splitlines()
        sample=[line.split() for line in rows if line.startswith(("ALERTE charge ","ALERTE froid "))]
        if len(sample)!=46 or len({r[2] for r in sample})!=46 or not any(r.startswith("MESURES charge 45 ") for r in rows):
            continue
        cold=next(float(r[-1]) for r in sample if r[1]=="froid")
        latencies=sorted(float(r[-1]) for r in sample if r[1]=="charge")
        assert len(latencies)==45
        measurements.append(dict(engine=engine,cold=cold,median=median(latencies),p95=latencies[math.ceil(len(latencies)*.95)-1],maximum=max(latencies),ok=sum(x<5000 for x in latencies)))
    for filename,label in (("Stabilite.log","Spark compact"),("Optimisation.log","Spark décodage Python"),("KafkaGold.log","Kafka direct + Gold"),("SparkDuo.log","Spark duo"),("SparkReprise.log","Spark duo"),("Endurance.log","Spark duo")):
        if Path(filename).exists():
            measurements.extend(measured_runs(Path(filename),label))
    for filename,label in (("SparkLots.log","Spark duo groupé"),("MesureFinale.log","Spark duo groupé avec rétention"),("DirectLong.log","Kafka direct + Gold"),("SparkSobre.log","Spark sobre"),("SparkEquilibre.log","Spark équilibré"),("RepriseEquilibre.log","Spark équilibré")):
        grouped=Path(filename)
        marker="VM_APRES_OK" if label in ("Spark sobre","Spark équilibré") else "FIN_STABILITE"
        if grouped.exists() and marker in grouped.read_text(encoding="utf8",errors="replace"):
            measurements.extend(measured_runs(grouped,label))
    (output/"mesures.json").write_text(json.dumps(measurements,ensure_ascii=False,indent=2),encoding="utf8")
    from suite.dashboard import render
    render(output)
if __name__=="__main__": extract()
