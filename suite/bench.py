import json, math, os, time, uuid, threading, subprocess, statistics
from pathlib import Path
from confluent_kafka import Producer, Consumer, TopicPartition
from producer.generator import TransactionGenerator
from producer.settings import KAFKA_BOOTSTRAP_SERVERS
from suite.scenario import ordinary_card

run = os.environ.get("PT_RUN","ptdemo01")
blocks=int(os.environ.get("PT_BLOCKS","1"))
if not 1<=blocks<=5 and not (blocks==25 and os.getenv("PT_ENGINE") in ("duo","direct")):
    raise ValueError("Durée de mesure non prise en charge")
assert run.startswith("ptdemo") and run.isalnum()
src, dst = run+"-tx", run+"-alert"
folder = Path("data/suite")/run
folder.mkdir(exist_ok=True)
config = {"bootstrap.servers":KAFKA_BOOTSTRAP_SERVERS}
cli="docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092".split()
for t in (src,dst):
    subprocess.run(cli+["--create","--if-not-exists","--topic",t,"--partitions","6","--replication-factor","3"],check=True,timeout=120)
c = Consumer(dict(config, **{"group.id":run,"enable.auto.commit":False,"fetch.wait.max.ms":50}))
for t in (src,dst):
    meta=c.list_topics(topic=t,timeout=15).topics[t]
    if meta.error or len(meta.partitions)!=6 or any(len(part.replicas)!=3 for part in meta.partitions.values()):
        raise RuntimeError("Configuration Kafka inattendue")
    print("TOPIC_OK",t,6,3,flush=True)
    for p in range(6):
        if c.get_watermark_offsets(TopicPartition(t,p),timeout=12)[1]:
            raise RuntimeError("Topic deja utilise, choisir un nouveau PT_RUN")
c.assign([TopicPartition(dst,p,0) for p in range(6)])
p = Producer(dict(config, **{"acks":"all","enable.idempotence":True}))
gen = TransactionGenerator()
sent, seen, expected, messages, errors = {}, {}, {}, [], []
stop = threading.Event()

def receive():
    while not stop.is_set():
        m=c.poll(.1)
        if m is None: continue
        now=time.monotonic()
        if m.error():
            errors.append(str(m.error()))
            continue
        try:
            a=json.loads(m.value())
            if not isinstance(a,dict) or not {"alerte_id","tx_id","regle","nb_transactions_60s","moyenne_historique"}<=a.keys() or m.key() is None:
                raise ValueError("champs d'alerte")
        except Exception as exc:
            errors.append(str(exc))
            continue
        key=a["alerte_id"]
        if key in seen or key not in expected or m.key().decode()!=a["tx_id"] or key!=a["tx_id"]+":"+a["regle"]:
            errors.append(key)
            continue
        phase, count=expected[key]
        if a["nb_transactions_60s"]!=count or (not count and a["moyenne_historique"]!=350):
            errors.append("valeur "+key)
        seen[key]=(now-sent[a["tx_id"]])*1000
        print("ALERTE",phase,key,seen[key],flush=True)

def send(card,amount=250,rule=None,count=None,phase="charge"):
    tx=gen.create_transaction(carte_id=card,montant=amount,type_fraude=rule)
    ident=tx["tx_id"]
    if rule: expected[ident+":"+rule]=(phase,count)
    messages.append(tx)
    sent[ident]=time.monotonic()
    p.produce(src,key=card,value=json.dumps(tx),on_delivery=lambda e,m: errors.append(str(e)) if e else None)
    p.poll(0)

def wait_for_alerts(seconds):
    end=time.monotonic()+seconds
    if p.flush(30): raise RuntimeError("Envoi incomplet")
    while len(seen)<len(expected) and time.monotonic()<end and not errors:
        time.sleep(.2)
    if errors or len(seen)!=len(expected):
        raise RuntimeError((errors,len(seen),len(expected)))

direct=os.getenv("PT_ENGINE")=="direct"
with (folder/"stream.log").open("w") as log:
    if direct:
        import sys
        if os.environ.get("PT_SNAPSHOT"):
            payload=Path(os.environ["PT_SNAPSHOT"]).read_text()
        else:
            snapshot=subprocess.run(["bash","suite/run.sh","snapshot"],stdout=subprocess.PIPE,stderr=log,text=True)
            if snapshot.returncode:
                print(snapshot.stdout[-4000:],flush=True)
                snapshot.check_returncode()
            payload,=[x.split(" ",1)[1] for x in snapshot.stdout.splitlines() if x.startswith("SNAPSHOT_GOLD ")]
        if len(json.loads(payload))!=500: raise ValueError("500 cartes attendues")
        (folder/"gold.json").write_text(payload)
        command=[sys.executable,"-u","-m","suite.direct"]
    else:
        command=["bash","suite/run.sh","bench"]
    proc=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT)
    boot=time.monotonic()
    for tick in range(240):
        if proc.poll() is not None: raise RuntimeError("Voir stream.log")
        if "DETECT_READY" in (folder/"stream.log").read_text(errors="replace"): break
        if tick and tick%30==0:
            print("ATTENTE_MOTEUR_S",round(time.monotonic()-boot),
                  "JOURNAL_OCTETS",(folder/"stream.log").stat().st_size,flush=True)
        time.sleep(1)
    else: raise TimeoutError("Demarrage")
    print("DEMARRAGE_MOTEUR_S",round(time.monotonic()-boot,2),flush=True)
    th=threading.Thread(target=receive,daemon=True)
    th.start()
    try:
        send("C0500",4000,"montant_anormal",phase="froid")
        wait_for_alerts(120)
        time.sleep(4)
        # Une carte active plus de 20 fois. Les cinq premiers paiements sont normaux.
        start=time.monotonic()
        total=300*blocks
        guard=None
        if os.getenv("PT_ENGINE")=="duo":
            from suite.guard import Guard
            guard=Guard()
        for pos in range(total):
            time.sleep(max(0,start+pos/25-time.monotonic()))
            if guard is not None:
                guard.check()
            block,i=divmod(pos,300)
            ordinary=f"C{i+(2 if blocks==1 else 101):04d}"
            if blocks==25:
                ordinary=ordinary_card(pos) if i%12 else None
            if i%12==0:
                n=i//12+1
                send(f"C{block+1:04d}",250,"rafale" if n>5 else None,n)
            elif i%12==1:
                send(ordinary,4000,"montant_anormal")
            else:
                send(ordinary)
        rate=(total-1)/(time.monotonic()-start)
        print("DEBIT",rate,flush=True)
        wait_for_alerts(120)
        time.sleep(3)
    finally:
        stop.set()
        th.join()
        c.close()
        (folder/"transactions.json").write_text(json.dumps(messages))
        (folder/"latences.json").write_text(json.dumps({"expected":expected,"seen":seen,"errors":errors}))
        if direct: (folder/"done").touch()
        else: subprocess.run(["docker","compose","exec","-T","spark","touch",f"/opt/paytanja/checkpoints/{run}/done"],check=True)
    if proc.wait(timeout=120) or errors or set(seen)!=set(expected): raise RuntimeError(errors)
    audit=Consumer(dict(config,**{"group.id":run+"-audit","enable.auto.commit":False}))
    try:
        for topic,target in ((src,total+1),(dst,len(expected))):
            bounds=[audit.get_watermark_offsets(TopicPartition(topic,i),timeout=10) for i in range(6)]
            if sum(h for _,h in bounds)!=target or any(l for l,_ in bounds): raise RuntimeError((topic,bounds))
            if direct and topic==src:
                import sqlite3
                from contextlib import closing
                with closing(sqlite3.connect((folder/"direct.sqlite").resolve().as_uri()+"?mode=ro",uri=True)) as db:
                    positions=dict(db.execute("SELECT part,next FROM offsets"))
                if [positions.get(i,0) for i in range(6)]!=[h for _,h in bounds]:
                    raise RuntimeError("Offsets SQLite incohérents avec Kafka")
                print("ETAT_OK",src,*[positions.get(i,0) for i in range(6)])
            print("OFFSETS_OK",topic,target)
    finally:
        audit.close()
    for name in ("froid","charge","rafale","montant_anormal"):
        vals=sorted(v for k,v in seen.items() if expected[k][0]==name or
                    (expected[k][0]=="charge" and k.endswith(":"+name)))
        print("MESURES",name,len(vals),statistics.median(vals),vals[math.ceil(.95*len(vals))-1],max(vals),sum(x<5000 for x in vals))
    print("SLA_OK" if max(seen.values())<5000 and rate>=24.9 else "SLA_NON_ATTEINT",len(seen),max(seen.values()))
