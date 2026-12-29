"""Scénario indépendant pour la soutenance. Aucune écriture dans les topics principaux."""
from collections import Counter
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import sys
import time

from producer.generator import TransactionGenerator
from producer.settings import KAFKA_BOOTSTRAP_SERVERS


def isolated(name):
    if not re.fullmatch(r"ptjury[0-9a-f]{12}", name):
        raise ValueError("Identifiant de démonstration invalide")
    return name


def scenario(now):
    # Horloge événementielle fixe : le démarrage de la seconde JVM peut durer
    # plus de 60 secondes. La publication Kafka de TX6 a bien lieu après l'arrêt.
    gen = TransactionGenerator()
    result = []
    for i in range(7):
        rule = "montant_anormal" if i == 0 else ("rafale" if i == 6 else None)
        tx = gen.create_transaction(carte_id="C0400" if i == 0 else "C0401",
                                    ville="Tanger", montant=4000 if i == 0 else 250,
                                    type_fraude=rule)
        tx["ts"] = (now - timedelta(seconds=6-i)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        result.append(tx)
    return result


def check_alerts(txs, alerts):
    expected = Counter((t["tx_id"], t["type_fraude"]) for t in txs if t["fraude_injectee"])
    actual = Counter((a["tx_id"], a["regle"]) for a in alerts)
    if expected != actual:
        raise ValueError(f"Alertes manquantes {expected-actual}, excédentaires {actual-expected}")
    for a in alerts:
        if a["alerte_id"] != a["tx_id"] + ":" + a["regle"] or a["score"] != 1:
            raise ValueError("Identifiant ou score invalide")
        if a["regle"] == "rafale" and a["nb_transactions_60s"] != 6:
            raise ValueError("Le compteur de la carte n'a pas été restauré")


def read_topic(topic, group):
    from confluent_kafka import Consumer, TopicPartition
    client = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "broker.address.family": "v4",
                       "group.id": group, "enable.auto.commit": False,
                       "allow.auto.create.topics": False})
    try:
        metadata = client.list_topics(topic, timeout=15).topics[topic]
        if len(metadata.partitions) != 6 or any(len(p.replicas) != 3 for p in metadata.partitions.values()):
            raise ValueError("Configuration Kafka incorrecte")
        parts = [TopicPartition(topic, i, 0) for i in range(6)]
        bounds = [client.get_watermark_offsets(p, timeout=10) for p in parts]
        if any(lo for lo, hi in bounds):
            raise ValueError("Historique Kafka incomplet")
        remaining = sum(hi for lo, hi in bounds)
        client.assign(parts)
        records = []
        deadline = time.monotonic() + 35
        while remaining:
            if time.monotonic() > deadline:
                raise TimeoutError(topic)
            msg = client.poll(1)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            item = json.loads(msg.value())
            key = "carte_id" if topic.endswith("-tx") else "tx_id"
            if msg.key().decode() != item[key]:
                raise ValueError("Clé Kafka incorrecte")
            records.append(item)
            remaining -= 1
        return records
    finally:
        client.close()


def publish(topic, txs):
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "broker.address.family": "v4", "acks": "all",
                         "enable.idempotence": True})
    errors = []
    for tx in txs:
        producer.produce(topic, key=tx["carte_id"], value=json.dumps(tx),
                         on_delivery=lambda e, m: errors.append(str(e)) if e else None)
    if producer.flush(30) or errors:
        raise RuntimeError(errors)


def cassandra(run, txs=None):
    from cassandra.cluster import Cluster
    cluster = Cluster(["127.0.0.1"], connect_timeout=15)
    try:
        db = cluster.connect()
        ks = "paytanja_" + isolated(run)
        if txs is None:
            db.execute("CREATE KEYSPACE " + ks + " WITH replication = "
                       "{'class':'NetworkTopologyStrategy','dc_tanger':1}")
            db.execute(f"CREATE TABLE {ks}.transactions_par_carte (carte_id text, ts timestamp, "
                       "tx_id text, montant decimal, ville text, commercant_id text, "
                       "PRIMARY KEY ((carte_id),ts,tx_id)) WITH CLUSTERING ORDER BY (ts DESC,tx_id ASC)")
            return
        for card in ("C0400", "C0401"):
            rows = db.execute(f"SELECT tx_id FROM {ks}.transactions_par_carte "
                              "WHERE carte_id=%s LIMIT 20", (card,))
            expected = [t["tx_id"] for t in reversed(txs) if t["carte_id"] == card]
            if [row.tx_id for row in rows] != expected:
                raise ValueError("Lecture Cassandra divergente pour " + card)
    finally:
        cluster.shutdown()


def main(phase):
    run = isolated(os.environ["PT_RUN"])
    src, dst = run + "-tx", run + "-alert"
    manifest = Path("data/suite") / run / "paiements.json"
    if phase == "prepare":
        if manifest.exists() or read_topic(src, run) or read_topic(dst, run):
            raise RuntimeError("Essai déjà utilisé")
        cassandra(run)
        txs = scenario(datetime.now(timezone.utc))
        manifest.write_text(json.dumps(txs))
        publish(src, txs[:6])
        print("INJECTION_OK 1 montant inhabituel et 5 achats de la carte C0401")
        return
    if phase not in ("interruption", "verification"):
        raise ValueError(phase)
    all_txs = json.loads(manifest.read_text())
    txs = all_txs[:6] if phase == "interruption" else all_txs
    if Counter(t["tx_id"] for t in txs) != Counter(t["tx_id"] for t in read_topic(src, run)):
        raise ValueError("Paiement perdu ou dupliqué")
    alerts = read_topic(dst, run)
    check_alerts(txs, alerts)
    cassandra(run, txs)
    print("KAFKA_CASSANDRA_OK", len(txs), "paiements,", len(alerts), "alertes")
    for a in alerts:
        print("ALERTE", a["regle"], a["tx_id"], "compteur", a.get("nb_transactions_60s"))
    if phase == "interruption":
        publish(src, all_txs[6:])
        print("TX6_PUBLIEE_PENDANT_ARRET", all_txs[6]["tx_id"])


if __name__ == "__main__":
    main(sys.argv[1])
