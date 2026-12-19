"""Projection Kafka vers Cassandra. Ecrit avant de confirmer la lecture."""
import os, json, sys, time
from datetime import datetime, timezone
from pathlib import Path
from cassandra.cluster import Cluster
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra import ConsistencyLevel
from confluent_kafka import Consumer, TopicPartition
from producer.settings import KAFKA_BOOTSTRAP_SERVERS

run=os.getenv("PT_RUN","ptdemo01")
live=run=="ptmain"
if not run.startswith("pt") or not run.isalnum(): raise ValueError(run)
topic="transactions" if live else run+"-tx"
ks="paytanja" if live else "paytanja_"+run
cluster=Cluster(["127.0.0.1"],load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc_tanger"))
db=cluster.connect()
dc=db.execute("SELECT data_center FROM system.local").one()[0]
if dc!="dc_tanger": raise RuntimeError(dc)
db.execute(f"""CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication =
{{'class':'NetworkTopologyStrategy','dc_tanger':1}}""")
db.set_keyspace(ks)
db.execute("""CREATE TABLE IF NOT EXISTS transactions_par_carte (
carte_id text, ts timestamp, tx_id text, montant decimal, ville text, commercant_id text,
PRIMARY KEY ((carte_id),ts,tx_id)) WITH CLUSTERING ORDER BY (ts DESC,tx_id ASC)""")
insert=db.prepare("INSERT INTO transactions_par_carte (carte_id,ts,tx_id,montant,ville,commercant_id) VALUES (?,?,?,?,?,?)")
insert.consistency_level=ConsistencyLevel.LOCAL_QUORUM
query=db.prepare("SELECT ts,tx_id FROM transactions_par_carte WHERE carte_id=? LIMIT 20")
def project(tx):
    from decimal import Decimal
    ts=datetime.fromisoformat(tx["ts"].replace("Z","+00:00"))
    if ts.tzinfo is None or not tx["carte_id"] or not tx["tx_id"] or tx["montant"]<=0:
        raise ValueError(tx["tx_id"])
    db.execute(insert,(tx["carte_id"],ts,tx["tx_id"],Decimal(str(tx["montant"])),tx["ville"],tx["commercant_id"]))

def consume():
    c=Consumer({"bootstrap.servers":KAFKA_BOOTSTRAP_SERVERS,"group.id":run+"-recent",
                "auto.offset.reset":"earliest","enable.auto.commit":False})
    try:
        if live:
            c.subscribe([topic])
            print("PROJECTION_READY",flush=True)
        else:
            parts=[TopicPartition(topic,i,0) for i in range(6)]
            bounds=[c.get_watermark_offsets(tp,timeout=10) for tp in parts]
            if sum(b-a for a,b in bounds)!=301 or any(a for a,b in bounds):
                raise ValueError(bounds)
            c.assign(parts)
        n=0
        last=time.monotonic()
        while live or n<301:
            m=c.poll(1)
            if m is None:
                if not live and time.monotonic()-last>30: raise TimeoutError(n)
                continue
            if m.error(): raise RuntimeError(m.error())
            tx=json.loads(m.value())
            if m.key().decode()!=tx["carte_id"]: raise ValueError("Cle Kafka")
            project(tx)
            if live: c.commit(message=m,asynchronous=False)
            n+=1
            if live and n<=7: print("CASSANDRA_COMMIT",n,tx["tx_id"],flush=True)
            last=time.monotonic()
        print("CASSANDRA",n)
    finally:
        c.close()

try:
    if live:
        consume()
    else:
        txs=json.loads((Path("data/suite")/run/"transactions.json").read_text())
        expected=sorted((t for t in txs if t["carte_id"]=="C0001"),key=lambda x:x["ts"],reverse=True)
        for _ in range(2):
            consume()
            ids=[r.tx_id for r in db.execute(query,("C0001",))]
            if len(ids)!=20 or ids!=[x["tx_id"] for x in expected[:20]]:
                raise RuntimeError(ids)
            print("TOP20_OK",ids[0],ids[-1])
finally:
    cluster.shutdown()
