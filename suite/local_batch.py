"""Mode mono-machine. Un seul pilote Spark, au plus 5000 lignes par lot."""
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from types import SimpleNamespace
from pathlib import Path
import json
import os
import base64
import sqlite3
import time

from fraud_rules import CardFraudState,FraudTransaction,detect_abnormal_amount,process_burst_transactions
from fraud_config import WATERMARK_DELAY_MS, BURST_WINDOW_MS

def serialize_state(state):
    # Même format JSON version 1 que fraud_state, sans charger Spark et Pandas.
    return json.dumps({
        "version":1,
        "transactions":[dict(vars(tx),montant=str(tx.montant)) for tx in state.transactions.values()],
        "emitted_burst_ids":sorted(state.emitted_burst_ids)
    },ensure_ascii=False,separators=(",",":"))

def deserialize_state(payload):
    data=json.loads(payload)
    if data["version"]!=1:
        raise ValueError("Version d'état inconnue")
    state=CardFraudState()
    for row in data["transactions"]:
        row["montant"]=Decimal(row["montant"])
        tx=FraudTransaction(**row)
        if tx.tx_id in state.transactions:
            raise ValueError("Transaction en double")
        state.transactions[tx.tx_id]=tx
    state.emitted_burst_ids=set(data["emitted_burst_ids"])
    if not state.emitted_burst_ids.issubset(state.transactions):
        raise ValueError("Alerte sans transaction")
    return state

def utc(ms):
    return datetime.fromtimestamp(ms/1000,timezone.utc).isoformat(timespec="milliseconds").replace("+00:00","Z")

def process(db,batch,rows,emit,means=None,offsets=None):
    with db:
        last,maximum=db.execute("SELECT batch,maximum FROM progress").fetchone()
        if batch<=last: return
        if batch!=last+1: raise ValueError("Checkpoint et base locale divergents")
        watermark=maximum-WATERMARK_DELAY_MS
        cards=defaultdict(dict)
        for row in rows:
            t=FraudTransaction(row.tx_id,row.carte_id,row.ms,row.montant,row.ville)
            maximum=max(maximum,row.ms)
            if row.ms>watermark:
                mean=row.moyenne if means is None else means.get(row.carte_id)
                cards[row.carte_id].setdefault(row.tx_id,(t,mean))
        db.execute("DELETE FROM cards WHERE expires<=?",(watermark,))
        alerts=[]
        for card,items in cards.items():
            record=db.execute("SELECT payload FROM cards WHERE card=?",(card,)).fetchone()
            state=deserialize_state(record[0]) if record else CardFraudState()
            fresh=[pair for k,pair in items.items() if k not in state.transactions]
            result=process_burst_transactions(card,state,[t for t,_ in fresh],watermark)
            alerts.extend(result.alerts)
            for tx,avg in fresh:
                alert=detect_abnormal_amount(tx,avg)
                if alert: alerts.append(alert)
            if state.transactions:
                expires=max(t.event_time_ms for t in state.transactions.values())+BURST_WINDOW_MS
                db.execute("INSERT OR REPLACE INTO cards VALUES(?,?,?)",(card,serialize_state(state),expires))
        now=time.time_ns()//1000000
        payloads=[]
        for a in alerts:
            t=a.transaction
            payloads.append(dict(alerte_id=a.alerte_id,tx_id=t.tx_id,carte_id=t.carte_id,regle=a.regle,
                score=float(a.score),montant=float(t.montant),ville=t.ville,ts=utc(t.event_time_ms),
                detected_at=utc(now),latence_ms=now-t.event_time_ms,nb_transactions_60s=a.nb_transactions_60s,
                moyenne_historique=float(a.moyenne_historique) if a.moyenne_historique is not None else None))
        emit(payloads)
        if offsets is not None:
            db.executemany("INSERT OR REPLACE INTO offsets VALUES (?,?)",offsets.items())
        db.execute("UPDATE progress SET batch=?,maximum=?",(batch,maximum))

def database(path,compact=False):
    db=sqlite3.connect(path,check_same_thread=not compact)
    if compact:
        if db.execute("PRAGMA journal_mode=WAL").fetchone()[0]!="wal":
            db.close()
            raise RuntimeError("Journal WAL indisponible")
        db.execute("PRAGMA synchronous=FULL")
    with db:
        db.execute("CREATE TABLE IF NOT EXISTS cards(card TEXT PRIMARY KEY,payload TEXT,expires INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS progress(batch INTEGER,maximum INTEGER)")
        db.execute("INSERT INTO progress SELECT -1,0 WHERE NOT EXISTS (SELECT 1 FROM progress)")
    return db

def decode_payment(key,value,cities):
    """Même clé, devise, géographie et données métier que le flux principal."""
    try:
        obj=json.loads(value,parse_float=Decimal)
        if not all(isinstance(obj[k],str) and obj[k] for k in
                   ("carte_id","tx_id","commercant_id","ville","ts")):
            return None
        if key is None or key.decode()!=obj["carte_id"] or obj["devise"]!="MAD" or obj["ville"] not in cities:
            return None
        if not all(type(obj[k]) in (int,Decimal) for k in ("latitude","longitude","montant")):
            return None
        if not (-90<=obj["latitude"]<=90 and -180<=obj["longitude"]<=180):
            return None
        amount=Decimal(obj["montant"]).quantize(Decimal("0.01"),rounding=ROUND_HALF_UP)
        if not 0<amount<10**16: return None
        ts=datetime.fromisoformat(obj["ts"].replace("Z","+00:00"))
        if ts.tzinfo is None: return None
        return SimpleNamespace(tx_id=obj["tx_id"],carte_id=obj["carte_id"],ville=obj["ville"],
                               montant=amount,ms=round(ts.timestamp()*1000))
    except (ValueError,KeyError,TypeError,OverflowError,InvalidOperation):
        return None

def publish_batch(sender,producer,dst,alerts):
    if not alerts:
        return
    payload="\n".join(base64.b64encode(a["tx_id"].encode()).decode("ascii")+"\t"+
                      json.dumps(a,separators=(",",":"),allow_nan=False) for a in alerts)
    if sender.publish(producer,dst,payload)!=len(alerts):
        raise RuntimeError("Lot Kafka incomplet")

def start(s,tx,root,brokers,dst,means=None,compact=False,cities=None,grouped=False):
    Path(root).mkdir(parents=True,exist_ok=True)
    jvm=s.sparkContext._jvm
    props=jvm.java.util.Properties()
    for k,v in {"bootstrap.servers":brokers,"acks":"all","enable.idempotence":"true",
        "key.serializer":"org.apache.kafka.common.serialization.StringSerializer",
        "value.serializer":"org.apache.kafka.common.serialization.StringSerializer"}.items():
        props.setProperty(k,v)
    kafka=jvm.org.apache.kafka.clients.producer
    if grouped:
        compiler=jvm.org.codehaus.janino.SimpleCompiler()
        compiler.setParentClassLoader(jvm.java.lang.Thread.currentThread().getContextClassLoader())
        compiler.cook(Path("/tmp/AlertBatch.java").read_text(encoding="utf8"))
        sender=compiler.getClassLoader().loadClass("AlertBatch").newInstance()
        print("PUBLICATION_JVM_OK",flush=True)
    producer=kafka.KafkaProducer(props)
    producer.partitionsFor(dst)
    def emit(alerts):
        if grouped:
            return publish_batch(sender,producer,dst,alerts)
        futures=[producer.send(kafka.ProducerRecord(dst,a["tx_id"],json.dumps(a))) for a in alerts]
        for f in futures: f.get()
    persistent=None
    if compact:
        # foreachBatch est séquentiel. Le verrou du lanceur exclut un second pilote.
        persistent=database(root+"/state.sqlite",compact=True)
    class Resources:
        def close(self):
            try: producer.close()
            finally:
                if persistent is not None: persistent.close()
    last_end=None
    def handle(frame,batch):
        nonlocal last_end
        begin=time.monotonic()
        if grouped and last_end is not None and begin-last_end>1.5:
            print("INTERVALLE_MS",batch,round(1000*(begin-last_end)),flush=True)
        rows=frame.collect()
        if cities is not None:
            rows=[tx for row in rows if (tx:=decode_payment(row.key,row.value,cities)) is not None]
        collected=time.monotonic()
        db=persistent or database(root+"/state.sqlite")
        try: process(db,batch,rows,emit,means)
        finally:
            if persistent is None: db.close()
        print("BATCH",batch,len(rows),"lecture_ms",round(1000*(collected-begin)),
              "etat_kafka_ms",round(1000*(time.monotonic()-collected)),flush=True)
        last_end=time.monotonic()
    cols=["tx_id","carte_id","unix_millis(ts) ms","montant","ville"]
    if means is None:
        cols.append("moyenne")
    stream=tx.select("key","value") if cities is not None else tx.selectExpr(*cols)
    interval="1 second" if grouped else "400 milliseconds"
    if grouped and os.getenv("PT_SOBER")=="1":
        interval="1400 milliseconds"
        print("SPARK_SOBRE",s.sparkContext.master,stream.isStreaming,interval,flush=True)
    if grouped and os.getenv("PT_BALANCED")=="1":
        interval="1200 milliseconds"
        print("SPARK_EQUILIBRE",s.sparkContext.master,stream.isStreaming,interval,flush=True)
    return (stream.writeStream.foreachBatch(handle).option("checkpointLocation",root+"/local-detect")
            .trigger(processingTime=interval).start(),Resources())
