
import os
import json
import signal
import threading

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    from_json,
    coalesce,
    lit,
    min as spark_min,
    max as spark_max,
    count,
)

from pyspark.sql.streaming import StreamingQueryListener

from schemas import TRANSACTION_SCHEMA


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "transactions"
)

CHECKPOINT_LOCATION = os.getenv(
    "SPARK_CHECKPOINT_LOCATION",
    "/opt/paytanja/checkpoints/transactions-stream-v1"
)

WATERMARK_DELAY = "2 minutes"

TRIGGER_INTERVAL = "2 seconds"

MAX_OFFSETS_PER_TRIGGER = 5000

VALID_CITIES = [
    "Tanger",
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Fès",
    "Agadir",
]

STOP_EVENT = threading.Event()

PRINT_LOCK = threading.Lock()


# ============================================================
# GESTION DES SIGNAUX
# ============================================================

def request_shutdown(signum, frame):

    # Ne pas appeler Spark ou Py4J depuis le signal handler.
    STOP_EVENT.set()


# ============================================================
# LECTURE DU FLUX KAFKA
# ============================================================

def read_kafka(spark):

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option(
            "maxOffsetsPerTrigger",
            MAX_OFFSETS_PER_TRIGGER
        )
        .option("failOnDataLoss", "true")
        .load()
    )


# ============================================================
# PARSING JSON
# ============================================================

def parse_transactions(kafka_df):

    raw_df = kafka_df.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_value"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
    )

    parsed_df = raw_df.withColumn(
        "transaction",
        from_json(
            col("raw_value"),
            TRANSACTION_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "timestampFormat":
                    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
            }
        )
    )

    return parsed_df.select(
        "transaction.*",
        "kafka_key",
        "raw_value",
        "topic",
        "partition",
        "offset",
        "kafka_timestamp",
    )


# ============================================================
# VALIDATION DES TRANSACTIONS
# ============================================================

def validate_transactions(transactions_df):

    validation_condition = (

        col("tx_id").isNotNull()

        & (col("tx_id") != "")

        & col("carte_id").isNotNull()

        & (col("carte_id") != "")

        & col("ville").isin(*VALID_CITIES)

        & col("montant").isNotNull()

        & (col("montant") > 0)

        & col("ts").isNotNull()

        & col("latitude").between(-90, 90)

        & col("longitude").between(-180, 180)

        & col("commercant_id").isNotNull()

        & (col("commercant_id") != "")

        & (col("devise") == "MAD")

        & (col("kafka_key") == col("carte_id"))

    )

    validated_df = transactions_df.withColumn(
        "is_valid",
        coalesce(
            validation_condition,
            lit(False)
        )
    )

    return validated_df.filter(
        col("is_valid")
    )


# ============================================================
# EVENT TIME, WATERMARK ET DEDUPLICATION
# ============================================================

def deduplicate_transactions(valid_df):

    return (
        valid_df
        .withWatermark(
            "ts",
            WATERMARK_DELAY
        )
        .dropDuplicatesWithinWatermark(
            ["tx_id"]
        )
    )


# ============================================================
# TRAITEMENT DES MICRO-BATCHES
# ============================================================

def process_batch(batch_df, batch_id):

    batch_df.persist()

    try:

        # L'agregation consomme entierement le micro-batch.
        # Ceci est important pour les operateurs avec etat.

        stats = batch_df.agg(

            count("*").alias("total"),

            spark_min("ts").alias("min_event_time"),

            spark_max("ts").alias("max_event_time"),

        ).collect()[0]

        with PRINT_LOCK:

            print("\n" + "=" * 60)

            print(
                f"MICRO-BATCH STREAMING : {batch_id}"
            )

            print("=" * 60)

            print(
                "Transactions valides et dedupliquees :",
                stats["total"]
            )

            if stats["total"] == 0:

                print("Aucune transaction a afficher.")

                return

            print(
                "Event Time minimum :",
                stats["min_event_time"]
            )

            print(
                "Event Time maximum :",
                stats["max_event_time"]
            )

        batch_df.select(
            "tx_id",
            "carte_id",
            "ville",
            "montant",
            "ts",
            "partition",
            "offset",
        ).show(
            5,
            truncate=False
        )

    finally:

        batch_df.unpersist()


# ============================================================
# AFFICHAGE DES METRIQUES
# ============================================================

def print_progress(progress):

    if not progress:
        return

    with PRINT_LOCK:

        print("\n" + "-" * 60)

        print("METRIQUES SPARK STRUCTURED STREAMING")

        print("-" * 60)

        print(
            "Batch ID :",
            progress.get("batchId")
        )

        print(
            "Timestamp :",
            progress.get("timestamp")
        )

        print(
            "Messages entrants :",
            progress.get("numInputRows", 0)
        )

        print(
            "Debit entrant :",
            round(
                progress.get("inputRowsPerSecond", 0),
                2
            ),
            "messages/s"
        )

        print(
            "Debit de traitement :",
            round(
                progress.get("processedRowsPerSecond", 0),
                2
            ),
            "messages/s"
        )

        print(
            "Duree du micro-batch :",
            progress.get("durationMs", {}).get(
                "triggerExecution", 0
            ),
            "ms"
        )

        event_time = progress.get("eventTime", {})

        print(
            "Watermark :",
            event_time.get("watermark", "N/A")
        )

        for operator in progress.get("stateOperators", []):

            custom_metrics = operator.get(
                "customMetrics", {}
            )

            print("\nOperateur avec etat :")

            print(
                "Nom :",
                operator.get("operatorName")
            )

            print(
                "Lignes conservees en memoire d'etat :",
                operator.get("numRowsTotal", 0)
            )

            print(
                "Lignes mises a jour :",
                operator.get("numRowsUpdated", 0)
            )

            print(
                "Lignes supprimees de l'etat :",
                operator.get("numRowsRemoved", 0)
            )

            print(
                "Lignes rejetees par le watermark :",
                operator.get("numRowsDroppedByWatermark", 0)
            )

            print(
                "Doublons rejetes :",
                custom_metrics.get(
                    "numDroppedDuplicateRows", 0
                )
            )

            print(
                "Memoire utilisee :",
                operator.get("memoryUsedBytes", 0),
                "octets"
            )

            print(
                "Metriques personnalisees :",
                json.dumps(
                    custom_metrics,
                    indent=2
                )
            )

        print("-" * 60, flush=True)


# ============================================================
# LISTENER SPARK STRUCTURED STREAMING
# ============================================================

class PayTanjaStreamingListener(StreamingQueryListener):

    def onQueryStarted(self, event):

        with PRINT_LOCK:

            print("\n" + "=" * 60)

            print("EVENEMENT : DEMARRAGE DU STREAMING")

            print("Query ID :", event.id)

            print("Run ID :", event.runId)

            print("Nom :", event.name)

            print("=" * 60, flush=True)

    def onQueryProgress(self, event):

        try:

            progress = json.loads(
                event.progress.json
            )

            print_progress(progress)

        except Exception as error:

            with PRINT_LOCK:

                print(
                    "[ERREUR LISTENER]",
                    str(error),
                    flush=True
                )

    def onQueryIdle(self, event):

        # Pas d'affichage supplementaire lorsque
        # le flux reste inactif.

        pass

    def onQueryTerminated(self, event):

        with PRINT_LOCK:

            print("\n" + "=" * 60)

            print("EVENEMENT : FIN DU STREAMING")

            print("Query ID :", event.id)

            print("Run ID :", event.runId)

            if event.exception:

                print("Erreur :", event.exception)

            else:

                print("Aucune exception signalee.")

            print("=" * 60, flush=True)


# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main():

    STOP_EVENT.clear()

    spark = None

    query = None

    listener = None

    listener_registered = False

    previous_sigint = None

    previous_sigterm = None

    try:

        spark = (
            SparkSession.builder
            .appName("PayTanja-Transactions-Streaming")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        # Installer les gestionnaires apres la creation
        # du SparkContext.

        previous_sigint = signal.signal(
            signal.SIGINT,
            request_shutdown
        )

        previous_sigterm = signal.signal(
            signal.SIGTERM,
            request_shutdown
        )

        print("=" * 60)

        print("PAYTANJA - TRANSACTIONS STREAMING V2")

        print("=" * 60)

        print("Spark :", spark.version)

        print(
            "Mode :",
            spark.sparkContext.master
        )

        print("Topic Kafka :", KAFKA_TOPIC)

        print("Event Time : ts")

        print("Watermark :", WATERMARK_DELAY)

        print("Trigger :", TRIGGER_INTERVAL)

        print("Checkpoint :", CHECKPOINT_LOCATION)

        print("Metriques : StreamingQueryListener")

        # Enregistrement du listener avant le demarrage.

        listener = PayTanjaStreamingListener()

        spark.streams.addListener(listener)

        listener_registered = True

        # Lecture Kafka.

        kafka_df = read_kafka(spark)

        # Parsing JSON.

        transactions_df = parse_transactions(
            kafka_df
        )

        # Validation.

        valid_df = validate_transactions(
            transactions_df
        )

        # Watermark et deduplication.

        unique_df = deduplicate_transactions(
            valid_df
        )

        print("\nSCHEMA DU FLUX :")

        unique_df.printSchema()

        # Demarrage du streaming.

        query = (
            unique_df.writeStream
            .queryName(
                "paytanja-transactions-stream"
            )
            .outputMode("append")
            .foreachBatch(process_batch)
            .option(
                "checkpointLocation",
                CHECKPOINT_LOCATION
            )
            .trigger(
                processingTime=TRIGGER_INTERVAL
            )
            .start()
        )

        print("\nSTREAMING DEMARRE.")

        print("Ctrl+C pour demander un arret controle.")

        # Les metriques sont gerees par le listener.
        # La boucle principale surveille uniquement
        # l'execution et la demande d'arret.

        while not STOP_EVENT.is_set():

            if query.awaitTermination(1):

                break

        if STOP_EVENT.is_set():

            print("\nArret du streaming demande.")

    except KeyboardInterrupt:

        STOP_EVENT.set()

        print("\nInterruption utilisateur.")

    finally:

        try:

            if query is not None and query.isActive:

                print("Arret de la requete Spark...")

                query.stop()

        finally:

            try:

                if spark is not None and listener_registered:

                    spark.streams.removeListener(listener)

            finally:

                try:

                    if spark is not None:

                        print("Arret de la session Spark...")

                        spark.stop()

                finally:

                    if previous_sigint is not None:

                        signal.signal(
                            signal.SIGINT,
                            previous_sigint
                        )

                    if previous_sigterm is not None:

                        signal.signal(
                            signal.SIGTERM,
                            previous_sigterm
                        )

        print("\nSTREAMING ARRETE.")


if __name__ == "__main__":
    main()
