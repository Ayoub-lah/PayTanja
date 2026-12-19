"""Un seul scénario PayTanja, uniquement si les topics principaux sont vierges."""
import json,time
from confluent_kafka import Producer,Consumer,TopicPartition
from producer.settings import KAFKA_BOOTSTRAP_SERVERS
from producer.generator import TransactionGenerator

def main():
    cfg={'bootstrap.servers':KAFKA_BOOTSTRAP_SERVERS}
    c=Consumer({**cfg,'group.id':'ptmain-verification','enable.auto.commit':False,'allow.auto.create.topics':False})
    try:
        for t in ('transactions','alertes'):
            meta=c.list_topics(timeout=12).topics[t]
            if len(meta.partitions)!=6 or any(len(p.isrs)<2 for p in meta.partitions.values()):
                raise RuntimeError('Partitions non prêtes')
            parts=[TopicPartition(t,i,0) for i in range(6)]
            bounds=[c.get_watermark_offsets(p,timeout=5) for p in parts]
            print('KAFKA_DISPONIBLE',t,sum(hi-lo for lo,hi in bounds))
            if any(hi>lo for lo,hi in bounds):
                print('DONNEES_EXISTANTES aucun ajout')
                return
            for p,(_,high) in zip(parts,bounds):
                p.offset=high
        c.assign(parts)
        p=Producer({**cfg,'acks':'all','enable.idempotence':True})
        wanted={}
        gen=TransactionGenerator()
        errors=[]
        for i in range(7):
            rule='montant_anormal' if i==0 else ('rafale' if i==6 else None)
            card='C0400' if i==0 else 'C0401'
            tx=gen.create_transaction(carte_id=card,ville='Tanger',montant=4000 if not i else 250,type_fraude=rule)
            if rule:wanted[tx['tx_id']]=rule
            p.produce('transactions',key=card,value=json.dumps(tx),on_delivery=lambda e,m:errors.append(str(e)) if e else None)
            p.poll(.4)
            time.sleep(.6)
        if p.flush(20) or errors:raise RuntimeError(errors)
        print('PAIEMENTS_SYNTHETIQUES 7')
        end=time.monotonic()+90
        while wanted and time.monotonic()<end:
            m=c.poll(1)
            if m is None:continue
            if m.error():raise RuntimeError(m.error())
            a=json.loads(m.value())
            if a['tx_id'] in wanted and a['regle']==wanted[a['tx_id']]:
                print('ALERTE_VALIDEE',a['tx_id'],a['regle'],m.partition(),m.offset())
                del wanted[a['tx_id']]
        if wanted:raise RuntimeError('Alertes non confirmées')
    finally:c.close()

if __name__=='__main__':main()
