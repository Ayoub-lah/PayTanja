"""Mesure complémentaire Kafka Python. Les références sont exportées d’Iceberg par Spark."""
import json, os, sys, time, fcntl
from decimal import Decimal
from pathlib import Path
from confluent_kafka import Consumer, Producer, TopicPartition
from producer.settings import KAFKA_BOOTSTRAP_SERVERS, CITIES
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"spark"/"jobs"))
from suite.local_batch import database, process, decode_payment


def run():
    name=os.environ["PT_RUN"]
    if not name.startswith("ptdemo") or not name.isalnum():
        raise ValueError("Topics de démonstration uniquement")
    directory=Path("data/suite")/name
    lock=(directory/"direct.lock").open("a")
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    cfg={"bootstrap.servers":KAFKA_BOOTSTRAP_SERVERS}
    c=Consumer({**cfg,"group.id":name+"-direct","enable.auto.commit":False,
                "auto.offset.reset":"error","fetch.wait.max.ms":15,"allow.auto.create.topics":False})
    p=Producer({**cfg,"enable.idempotence":True,"acks":"all","delivery.timeout.ms":30000})
    db=database(directory/"direct.sqlite",compact=True)
    db.execute("CREATE TABLE IF NOT EXISTS offsets(part INTEGER PRIMARY KEY,next INTEGER NOT NULL)")
    def emit(alerts):
        errors=[]
        for a in alerts:
            p.produce(name+"-alert",key=a["tx_id"],value=json.dumps(a),
                      on_delivery=lambda e,m:errors.append(str(e)) if e else None)
        if alerts and (p.flush(30) or errors): raise RuntimeError(errors)
    try:
        snapshot=json.loads((directory/"gold.json").read_text())
        means={k:Decimal(v) for k,v in snapshot.items()}
        if not means or len(means)>500: raise ValueError("Historique absent ou trop grand")
        current=dict(db.execute("SELECT part,next FROM offsets"))
        assignment=[]
        for part in range(6):
            tp=TopicPartition(name+"-tx",part,current.get(part,0))
            lo,hi=c.get_watermark_offsets(tp,timeout=10)
            if not lo<=tp.offset<=hi: raise RuntimeError("Offsets hors retention")
            assignment.append(tp)
        c.assign(assignment)
        batch=db.execute("SELECT batch FROM progress").fetchone()[0]+1
        print("DETECT_READY direct",batch,flush=True)
        deadline=time.monotonic()+(540 if os.getenv("PT_BLOCKS")=="25" else 360)
        while time.monotonic()<deadline:
            records=c.consume(200,timeout=.12)
            if not records:
                if (directory/"done").is_file(): return
                continue
            payments=[]
            after={}
            for r in records:
                if r.error(): raise RuntimeError(r.error())
                row=decode_payment(r.key(),r.value(),CITIES)
                if not row: raise ValueError("Paiement non valide")
                payments.append(row)
                after[r.partition()]=r.offset()+1
            process(db,batch,payments,emit,means,after)
            batch+=1
        raise TimeoutError("Fin du test absente")
    finally:
        db.close()
        c.close()
        lock.close()

if __name__=="__main__": run()
