"""Profil Spark natif isolé. Entrée exclusivement depuis pipeline.py."""
from pathlib import Path
import re


def run_demo(s, run, src, dst, root, stage, merge, bronze, silver, gold):
    from pyspark.sql import functions as F
    from stream_transactions import read_kafka, parse_transactions, validate_transactions
    from combined import combined
    from fraud_sink import build_kafka_alerts, get_kafka_sink_options

    if not re.fullmatch(r"ptjury[0-9a-f]{12}", run) or (src, dst) != (run+"-tx", run+"-alert"):
        raise ValueError("Seuls les topics de soutenance sont autorisés")
    if stage not in ("avant", "panne", "reprise"):
        raise ValueError(stage)
    marker = Path(root, "jury-query-id")
    if marker.exists() != (stage == "reprise"):
        raise RuntimeError("Étape incompatible avec les sauvegardes présentes")

    raw = parse_transactions(read_kafka(s))
    tx = validate_transactions(raw)
    averages = s.table("pt.gold.moyenne_par_carte")
    alerts = combined(tx.join(F.broadcast(averages), "carte_id", "left"))
    query = (build_kafka_alerts(alerts).writeStream.format("kafka")
             .options(**get_kafka_sink_options(dst))
             .option("checkpointLocation", root+"/jury-detection")
             .trigger(processingTime="2 seconds").start())
    query.processAllAvailable()
    if stage == "reprise":
        if marker.read_text() != str(query.id):
            raise RuntimeError("Changement d'identifiant de requête Spark")
    else:
        marker.write_text(str(query.id))
    print("REQUETE_SPARK", query.id, flush=True)

    def store(frame, batch):
        frame.persist()
        try:
            valid = validate_transactions(frame)
            if frame.count() != valid.count():
                raise ValueError("Lot invalide")
            merge(frame, "bronze.transactions", "tx_id")
            (valid.select("carte_id", "ts", "tx_id", "montant", "ville", "commercant_id")
             .write.format("org.apache.spark.sql.cassandra")
             .options(keyspace="paytanja_"+run, table="transactions_par_carte")
             .mode("append").save())
            print("LOT_STOCKE", batch, flush=True)
        finally:
            frame.unpersist()

    storage = (raw.writeStream.foreachBatch(store)
               .option("checkpointLocation", root+"/jury-stockage")
               .trigger(availableNow=True).start())
    storage.awaitTermination()
    expected = 7 if stage == "reprise" else 6

    def verify_bronze():
        ids = [r.tx_id for r in s.table("pt.bronze.transactions").select("tx_id").collect()]
        source = (s.read.format("kafka")
                  .option("kafka.bootstrap.servers", get_kafka_sink_options(dst)["kafka.bootstrap.servers"])
                  .option("subscribe", src).option("startingOffsets", "earliest").load())
        original = [r.tx_id for r in parse_transactions(source).select("tx_id").collect()]
        if len(ids) != expected or len(set(ids)) != expected or sorted(original) != sorted(ids):
            raise ValueError("Contenu Bronze divergent des paiements Kafka")
        print("BRONZE_UNIQUE", expected, flush=True)

    verify_bronze()
    if not query.isActive:
        raise RuntimeError("La requête de détection est interrompue")
    if stage == "panne":
        # JVM locale du spark-submit dédié uniquement, après les lots confirmés.
        # Aucun signal à un PID externe, aucun arrêt du conteneur.
        if not s.sparkContext.master.startswith("local[") or s.sparkContext.appName != "PayTanja-defense":
            raise RuntimeError("Pilote de soutenance non identifié")
        print("PANNE_APRES_VALIDATION", run, flush=True)
        s.sparkContext._jvm.java.lang.Runtime.getRuntime().halt(42)
        raise RuntimeError("Arrêt de la JVM non confirmé")
    query.stop()
    if stage == "reprise":
        # Nouveau checkpoint Bronze : forcer le rejeu des sept lignes dans MERGE.
        bronze()
        verify_bronze()
        silver()
        gold()
        rows = s.sql("SELECT sum(transactions), sum(total_mad), sum(montant_anormal), "
                     "sum(rafale) FROM pt.gold.kpi_journalier").first()
        if tuple(rows) != (7, 5500, 1, 1):
            raise ValueError("Bilan Gold inattendu " + str(rows))
        print("REJEU_GOLD_OK 7 5500 1 1", flush=True)
