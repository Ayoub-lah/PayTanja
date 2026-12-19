"""Collecteur Ubuntu envoyé sur l'entrée SSH, sans installation."""
import json, math, subprocess, time, threading, sys
from pathlib import Path
from datetime import datetime, timezone
from collections import deque

TOPICS = ('alertes', 'ptdemo261218203850b25-alert')
metrics = {}
streams = {t:dict(status='Connexion',rows=[],count=0,bad=0) for t in TOPICS}


def command(*args):
    return subprocess.check_output(args,timeout=4,stderr=subprocess.DEVNULL,text=True).strip()


def inspect_services():
    from suite.daily_status import status
    while True:
        result={}
        try:
            states={}
            for line in command('docker','ps','-a','--format','{{.Names}}|{{.State}}|{{.Status}}|{{.Label "com.docker.compose.service"}}').splitlines():
                name,state,detail,label=line.split('|')
                key='cassandra' if name=='paytanja-cass' else (label or name)
                if key in ('kafka-1','kafka-2','kafka-3','spark','cassandra'):
                    states[key]='unhealthy' if '(unhealthy)' in detail else state
            result['containers']=states
            if states.get('spark')=='running':
                jobs=command('docker','top','spark','-eo','pid,args')
                result['sparkJob']='ptmain-live' in jobs or 'stream_fraud.py' in jobs
        except Exception:
            pass
        try:
            day=datetime.now(timezone.utc).date().isoformat()
            row=status(Path('data/airflow-daily'),day)
            result['airflow']=list(row) if row else []
            result['cron']='PayTanja-airflow-daily' in command('crontab','-l') and command('systemctl','is-active','cron')=='active'
        except Exception:
            pass
        result['at']=time.monotonic()
        metrics.update(current=result)
        time.sleep(15)


def parse_alert(msg, initial):
    item=json.loads(msg.value())
    if not isinstance(item,dict) or not all(isinstance(item.get(k),str) and item[k] for k in ('tx_id','regle','carte_id')):
        raise ValueError()
    row={k:item[k][:80] for k in ('tx_id','regle','carte_id','ville','detected_at') if isinstance(item.get(k),str)}
    for k in ('montant','latence_ms'):
        if item.get(k) is not None:
            value=float(item[k])
            if math.isfinite(value): row[k]=value
    row.update(part=msg.partition(),offset=msg.offset(),history=msg.offset()<initial[msg.partition()],stamp=msg.timestamp()[1])
    return row


def consume(topic):
    from confluent_kafka import Consumer,TopicPartition
    from producer.settings import KAFKA_BOOTSTRAP_SERVERS
    stream=streams[topic]
    while True:
        c=None
        try:
            c=Consumer({'bootstrap.servers':KAFKA_BOOTSTRAP_SERVERS,'group.id':'paytanja-supervision',
                'enable.auto.commit':False,'enable.auto.offset.store':False,'allow.auto.create.topics':False,
                'fetch.wait.max.ms':400,'log_level':0})
            initial={}
            assigned=[]
            metadata=c.list_topics(timeout=5).topics.get(topic)
            if not metadata or metadata.error or not metadata.partitions: raise ValueError()
            for p in metadata.partitions:
                tp=TopicPartition(topic,p)
                low,high=c.get_watermark_offsets(tp,timeout=3)
                initial[p]=high
                tp.offset=max(low,high-30)
                assigned.append(tp)
            c.assign(assigned)
            recent=deque(maxlen=180)
            stream.update(status='Connecté',parts=len(initial),count=0,rows=[],bad=0,at=time.monotonic())
            verify=time.monotonic()
            while True:
                messages=c.consume(100,timeout=.5)
                for msg in messages:
                    if msg.error():raise RuntimeError()
                    try:
                        row=parse_alert(msg,initial)
                    except (TypeError,ValueError,OverflowError):
                        stream['bad']+=1
                        continue
                    if not row['history']:stream['count']+=1
                    recent.append(row)
                if messages:
                    stream['rows']=sorted(recent,key=lambda x:(not x['history'],x['stamp'],x['offset']),reverse=True)[:50]
                if time.monotonic()-verify>10:
                    meta=c.list_topics(topic=topic,timeout=4).topics.get(topic)
                    if not meta or meta.error or set(meta.partitions)!=set(initial) or any(p.leader<0 for p in meta.partitions.values()):
                        raise RuntimeError()
                    verify=time.monotonic()
                stream['at']=time.monotonic()
        except Exception as exc:
            stream.update(status='Indisponible',reason=type(exc).__name__)
        finally:
            if c is not None:c.close()
        time.sleep(8)


def cpu():
    v=list(map(int,Path('/proc/stat').read_text().splitlines()[0].split()[1:9]))
    return sum(v),v[2]+v[5]+v[6]


def main():
    threading.Thread(target=inspect_services,daemon=True).start()
    for topic in TOPICS:
        threading.Thread(target=consume,args=(topic,),daemon=True).start()
    total,system=cpu()
    while True:
        time.sleep(2)
        now=time.monotonic()
        t,s=cpu()
        mem=next(int(l.split()[1]) for l in Path('/proc/meminfo').read_text().splitlines() if l.startswith('MemAvailable:'))
        svc=metrics.get('current',{})
        feeds={}
        for topic,value in streams.items():
            snap=value.copy()
            if now-snap.get('at',0)>12 and snap['status']=='Connecté':snap['status']='Sans réponse'
            feeds[topic]=snap
        print(json.dumps(dict(utc=datetime.now(timezone.utc).isoformat(),ram=round(mem/1048576,1),
            system=round(100*(s-system)/max(1,t-total),1),services=svc if now-svc.get('at',0)<40 else {},
            feeds=feeds),allow_nan=False),flush=True)
        total,system=t,s


if __name__=='__main__':
    if len(sys.argv)>1:
        from suite.defense import isolated
        TOPICS=('alertes',isolated(sys.argv[1])+'-alert')
        streams={t:dict(status='Connexion',rows=[],count=0,bad=0) for t in TOPICS}
    main()
