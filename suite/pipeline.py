"""Streaming PayTanja et tables Iceberg. Lancer avec run.sh."""
import json
import os
import sys
from datetime import date
from pyspark.sql import SparkSession, functions as F
from stream_transactions import read_kafka, parse_transactions, validate_transactions
from fraud_state import build_fraud_stream
from fraud_sink import build_kafka_alerts, get_kafka_sink_options, KAFKA_BOOTSTRAP_SERVERS

mode, day = sys.argv[1:3]
date.fromisoformat(day)
root = "/opt/paytanja/checkpoints/" + os.environ["PT_RUN"]
src, dst = os.environ["KAFKA_TOPIC"], os.environ["KAFKA_ALERT_TOPIC"]
s = (SparkSession.builder.appName("PayTanja-" + mode)
     .config("spark.sql.session.timeZone", "UTC")
     .config("spark.sql.shuffle.partitions", "1")
     .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
     .config("spark.sql.catalog.pt", "org.apache.iceberg.spark.SparkCatalog")
     .config("spark.sql.catalog.pt.type", "hadoop")
     .config("spark.sql.catalog.pt.warehouse", "file://" + root + "/warehouse")
     .getOrCreate())
s.sparkContext.setLogLevel("ERROR")
sql = s.sql
for layer in ("bronze", "silver", "gold"):
    sql("CREATE NAMESPACE IF NOT EXISTS pt." + layer)


def merge(df, table, key):
    # foreachBatch possède sa propre session et ses propres vues temporaires.
    sql = df.sparkSession.sql
    df.dropDuplicates([key]).createOrReplaceTempView("incoming")
    sql(f"CREATE TABLE IF NOT EXISTS pt.{table} USING iceberg AS SELECT * FROM incoming WHERE false")
    sql(f"""MERGE INTO pt.{table} t USING incoming i ON t.{key}=i.{key}
        WHEN NOT MATCHED THEN INSERT *""")


def history():
    sql("""CREATE TABLE IF NOT EXISTS pt.gold.historique_initial USING iceberg AS
        SELECT format_string('C%04d',id+1) carte_id, CAST(350 AS DECIMAL(18,2)) montant
        FROM range(500)""")
    sql("""CREATE TABLE IF NOT EXISTS pt.gold.moyenne_par_carte USING iceberg AS
        SELECT carte_id, montant AS moyenne FROM pt.gold.historique_initial""")


def streaming():
    history()
    engine = os.environ.get("PT_ENGINE","double")
    if engine in ("fast","duo"):
        from stream_transactions import MAX_OFFSETS_PER_TRIGGER
        wait="150" if os.getenv("PT_SOBER")=="1" else ("75" if os.getenv("PT_BALANCED")=="1" else "15")
        source=(s.readStream.format("kafka")
                .option("kafka.bootstrap.servers",KAFKA_BOOTSTRAP_SERVERS)
                .option("subscribe",src).option("startingOffsets","earliest")
                .option("failOnDataLoss","true").option("maxOffsetsPerTrigger",MAX_OFFSETS_PER_TRIGGER)
                .option("kafka.fetch.max.wait.ms",wait).option("kafka.fetch.min.bytes","1")
                .load().coalesce(2 if engine=="duo" and os.getenv("PT_SOBER")!="1" else 1))
    else:
        source=read_kafka(s)
    if engine=="parallel":
        source=source.coalesce(2)
    elif engine in ("local","lookup","compact"):
        source=source.coalesce(1)
    tx = validate_transactions(parse_transactions(source))
    averages=s.table("pt.gold.moyenne_par_carte")
    if engine=="local":
        averages.cache().count()
    avg = F.broadcast(averages)
    amounts = (tx.join(avg, "carte_id").filter("montant > 10 * moyenne")
        .selectExpr("concat(tx_id, ':montant_anormal') alerte_id", "tx_id", "carte_id",
                    "'montant_anormal' regle", "double(1) score", "montant", "ville", "ts",
                    "current_timestamp() detected_at", "cast(null as bigint) nb_transactions_60s",
                    "moyenne moyenne_historique", "unix_millis(current_timestamp())-unix_millis(ts) latence_ms"))
    producer=None
    if engine == "double":
        alerts = build_fraud_stream(tx).unionByName(amounts)
    elif engine == "single":
        from combined import combined
        alerts = combined(tx.join(avg, "carte_id", "left"))
    elif engine=="local":
        from local_batch import start
        query,producer=start(s,tx.join(avg,"carte_id","left"),root,KAFKA_BOOTSTRAP_SERVERS,dst)
    elif engine in ("lookup","parallel","compact","fast","duo"):
        from local_batch import start
        refs=averages.select("carte_id","moyenne").limit(501).collect()
        means={r.carte_id:r.moyenne for r in refs}
        if len(refs)!=len(means) or not 0<len(means)<=500:
            raise ValueError("Le mode local exige au plus 500 moyennes uniques")
        if engine in ("fast","duo"):
            from stream_transactions import VALID_CITIES
            query,producer=start(s,source,root,KAFKA_BOOTSTRAP_SERVERS,dst,means,compact=True,cities=VALID_CITIES,
                                 grouped=engine=="duo" and os.getenv("PT_GROUPED")=="1")
        else:
            query,producer=start(s,tx,root,KAFKA_BOOTSTRAP_SERVERS,dst,means,compact=engine=="compact")
    else:
        raise ValueError(engine)
    # Une seule action Kafka, sans count ni cache du micro-batch.
    if producer is None:
        query = (build_kafka_alerts(alerts).writeStream.format("kafka")
             .options(**get_kafka_sink_options(dst))
             .option("checkpointLocation", root + "/detect")
             .trigger(processingTime="500 milliseconds").start())
    if engine=="duo":
        query.processAllAvailable()
    print("DETECT_READY", query.id, flush=True)
    if mode == "live":
        if engine=="duo" and os.environ["PT_RUN"]=="ptmain":
            import time
            marker=root+"/daily.pause"
            while not query.awaitTermination(2):
                if os.path.isfile(marker) and abs(time.time()-os.stat(marker).st_mtime)<60:
                    query.processAllAvailable()
                    query.stop()
                    producer.close()
                    print("DAILY_PAUSED",flush=True)
                    return
            raise RuntimeError("Arrêt imprévu du flux principal")
        else:
            query.awaitTermination()
    else:
        import time
        for _ in range(540 if engine=="duo" else 360):
            if query.awaitTermination(1):
                raise RuntimeError("Flux interrompu")
            if os.path.isfile(root + "/done"):
                query.processAllAvailable()
                query.stop()
                if producer is not None: producer.close()
                return
        raise TimeoutError("Fin de mesure absente")


def bronze():
    def ingest(df, batch):
        raw = parse_transactions(df)
        if raw.filter("tx_id is null or trim(tx_id)=''").take(1):
            raise ValueError("Identifiant absent, offsets non valides")
        merge(raw, "bronze.transactions", "tx_id")
    q = (read_kafka(s).writeStream.foreachBatch(ingest)
         .option("checkpointLocation", root + "/bronze").trigger(availableNow=True).start())
    q.awaitTermination()
    records = (s.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
               .option("subscribe", dst).option("startingOffsets", "earliest").load()
               .selectExpr("cast(value as string) payload")
               .selectExpr("payload", *[f"get_json_object(payload,'$.{k}') {k}"
                                       for k in ("alerte_id","tx_id","regle")]))
    merge(records, "bronze.alertes", "alerte_id")
    print("BRONZE", s.table("pt.bronze.transactions").count(), s.table("pt.bronze.alertes").count(), flush=True)


def silver():
    raw = s.table("pt.bronze.transactions")
    valid = validate_transactions(raw)
    if raw.count() != valid.count() or valid.filter(
        "ts > current_timestamp() + interval 5 minutes OR fraude_injectee IS NULL OR "
        "(fraude_injectee AND (type_fraude IS NULL OR type_fraude NOT IN ('rafale','montant_anormal')))").take(1):
        raise ValueError("Qualite Bronze invalide, Gold bloque")
    flags = sql("""SELECT tx_id, max(int(regle='rafale')) rafale,
        max(int(regle='montant_anormal')) montant_anormal FROM pt.bronze.alertes GROUP BY tx_id""")
    clean = (valid.join(flags,"tx_id","left").fillna({"rafale":0,"montant_anormal":0})
             .withColumn("jour", F.to_date("ts")))
    clean.createOrReplaceTempView("clean")
    sql("CREATE OR REPLACE TABLE pt.silver.transactions_clean USING iceberg AS SELECT * FROM clean")


def quality():
    n, u, bad = sql("""SELECT count(*),count(distinct tx_id),
        count_if(ts is null or montant is null or montant<=0 or carte_id is null or ville is null)
        FROM pt.silver.transactions_clean""").first()
    if not n or n != u or bad or n != s.table("pt.bronze.transactions").count():
        raise ValueError((n,u,bad))
    print("QUALITE",n,u,bad,flush=True)


def gold():
    quality()
    sql(f"""CREATE OR REPLACE TABLE pt.gold.kpi_journalier USING iceberg AS
        SELECT jour,ville,count(*) transactions,sum(montant) total_mad,
        sum(montant_anormal) montant_anormal,sum(rafale) rafale
        FROM pt.silver.transactions_clean WHERE jour <= DATE '{day}' GROUP BY jour,ville""")
    sql(f"""CREATE OR REPLACE TABLE pt.gold.moyenne_par_carte USING iceberg AS
        SELECT carte_id,cast(avg(montant) as decimal(18,2)) moyenne FROM (
        SELECT carte_id,montant FROM pt.gold.historique_initial UNION ALL
        SELECT carte_id,montant FROM pt.silver.transactions_clean
        WHERE jour <= DATE '{day}' AND rafale=0 AND montant_anormal=0) GROUP BY carte_id""")
    evaluations = []
    for rule in ("rafale","montant_anormal"):
        evaluations.append(f"""SELECT jour,'{rule}' regle,
            count_if(y AND p) tp,count_if(NOT y AND p) fp,
            count_if(y AND NOT p) fn,count_if(NOT y AND NOT p) tn
            FROM (SELECT jour,coalesce(fraude_injectee AND type_fraude='{rule}',false) y,
            {rule}=1 p FROM pt.silver.transactions_clean WHERE jour<=DATE '{day}') GROUP BY jour""")
    sql("""CREATE OR REPLACE TABLE pt.gold.evaluation USING iceberg AS
        SELECT *,tp/nullif(tp+fp,0) AS precision_score,tp/nullif(tp+fn,0) AS rappel FROM ("""
        + " UNION ALL ".join(evaluations) + ")")
    for table in ("evaluation","kpi_journalier"):
        for row in sql(f"SELECT * FROM pt.gold.{table} ORDER BY 1,2").toJSON().collect():
            print("GOLD",table,row,flush=True)


try:
    if mode in ("live","bench"):
        streaming()
    elif mode == "defense":
        from defense_spark import run_demo
        history()
        run_demo(s, os.environ["PT_RUN"], src, dst, root, os.environ["PT_STAGE"],
                 merge, bronze, silver, gold)
    elif mode=="snapshot":
        history()
        refs=s.table("pt.gold.moyenne_par_carte").select("carte_id","moyenne").limit(501).collect()
        if len(refs)!=500 or len({r.carte_id for r in refs})!=500:
            raise ValueError("Références de démonstration incomplètes")
        print("SNAPSHOT_GOLD "+json.dumps({r.carte_id:str(r.moyenne) for r in refs}),flush=True)
    elif mode == "daily":
        history()
        bronze()
        silver()
        gold()
    elif mode == "replay":
        bronze()
        silver()
        gold()
    else:
        {"bronze":bronze,"silver":silver,"quality":quality,"gold":gold}[mode]()
finally:
    s.stop()
