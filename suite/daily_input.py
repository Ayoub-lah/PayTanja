"""Lire les bornes Kafka sans créer de topic ni avancer de position."""

def decide(bounds):
    if set(bounds)!={"transactions","alertes"}:
        raise ValueError("Topics principaux incomplets")
    totals={}
    for name,parts in bounds.items():
        if len(parts)!=6 or any(lo<0 or hi<lo for lo,hi in parts):
            raise ValueError("Partitions ou bornes invalides")
        totals[name]=sum(hi-lo for lo,hi in parts)
    if not totals["transactions"] and totals["alertes"]:
        raise ValueError("Alertes présentes sans transactions disponibles")
    return totals


def check():
    from confluent_kafka import Consumer, TopicPartition
    from producer.settings import KAFKA_BOOTSTRAP_SERVERS
    client=Consumer({"bootstrap.servers":KAFKA_BOOTSTRAP_SERVERS,
                     "group.id":"paytanja-daily-check","enable.auto.commit":False,
                     "allow.auto.create.topics":False})
    try:
        topics=client.list_topics(timeout=12).topics
        bounds={}
        for name in ("transactions","alertes"):
            info=topics[name]
            if info.error or any(p.error or p.leader<0 for p in info.partitions.values()):
                raise RuntimeError("Métadonnées Kafka indisponibles")
            bounds[name]=[client.get_watermark_offsets(TopicPartition(name,i),timeout=5)
                          for i in info.partitions]
        totals=decide(bounds)
        print("ENTREE_KAFKA",totals["transactions"],totals["alertes"])
        if not totals["transactions"]:
            print("AUCUNE_TRANSACTION")
            return 99
        return 0
    finally:
        client.close()


if __name__=="__main__":
    raise SystemExit(check())
