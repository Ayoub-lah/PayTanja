import json
import os
import signal
import threading
import time

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQueryListener

from fraud_config import (
    BURST_THRESHOLD,
    BURST_WINDOW_SECONDS,
    WATERMARK_DELAY_SECONDS,
)

from fraud_state import build_fraud_stream

from fraud_sink import (
    KAFKA_ALERT_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    publish_alert_batch,
)

from stream_transactions import (
    read_kafka,
    parse_transactions,
    validate_transactions,
)


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "transactions",
)

CHECKPOINT_LOCATION = os.getenv(
    "FRAUD_CHECKPOINT_LOCATION",
    "/opt/paytanja/checkpoints/fraud-kafka-v1",
)

TRIGGER_INTERVAL = os.getenv(
    "FRAUD_TRIGGER_INTERVAL",
    "2 seconds",
)

OUTPUT_MODE = os.getenv(
    "FRAUD_OUTPUT_MODE",
    "kafka",
).strip().lower()

VALID_OUTPUT_MODES = {
    "console",
    "kafka",
    "both",
}

STOP_EVENT = threading.Event()

PRINT_LOCK = threading.Lock()


# ============================================================
# VALIDATION DE LA CONFIGURATION
# ============================================================

def validate_configuration():

    if OUTPUT_MODE not in VALID_OUTPUT_MODES:

        raise ValueError(
            "FRAUD_OUTPUT_MODE invalide : "
            + OUTPUT_MODE
        )

    if not KAFKA_TOPIC.strip():

        raise ValueError(
            "Le topic source est obligatoire"
        )

    if not CHECKPOINT_LOCATION.strip():

        raise ValueError(
            "Le checkpoint est obligatoire"
        )

    if OUTPUT_MODE in {"kafka", "both"}:

        if not KAFKA_ALERT_TOPIC.strip():

            raise ValueError(
                "Le topic des alertes est obligatoire"
            )

        if KAFKA_TOPIC == KAFKA_ALERT_TOPIC:

            raise ValueError(
                "Les topics source et destination "
                "doivent etre differents"
            )


# ============================================================
# GESTION DES SIGNAUX
# ============================================================

def request_shutdown(signum, frame):

    STOP_EVENT.set()


# ============================================================
# TRAITEMENT DES MICRO-BATCHES
# ============================================================

def process_alert_batch(batch_df, batch_id):

    batch_start = time.perf_counter()

    batch_df.persist()

    try:

        total_alerts = batch_df.count()

        with PRINT_LOCK:

            print("\n" + "=" * 70)

            print(
                f"FRAUD MICRO-BATCH : {batch_id}"
            )

            print("=" * 70)

            print(
                "Nombre d'alertes :",
                total_alerts,
                flush=True,
            )

        if total_alerts == 0:

            return

        # ----------------------------------------------------
        # PUBLICATION KAFKA
        # ----------------------------------------------------

        if OUTPUT_MODE in {"kafka", "both"}:

            publish_start = time.perf_counter()

            publish_alert_batch(
                alerts_df=batch_df,
                topic=KAFKA_ALERT_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            )

            publication_ms = round(
                (
                    time.perf_counter()
                    - publish_start
                ) * 1000
            )

            with PRINT_LOCK:

                print(
                    "Publication Kafka reussie",
                    flush=True,
                )

                print(
                    "Topic destination :",
                    KAFKA_ALERT_TOPIC,
                )

                print(
                    "Alertes publiees :",
                    total_alerts,
                )

                print(
                    "Duree publication Kafka (ms) :",
                    publication_ms,
                    flush=True,
                )

        # ----------------------------------------------------
        # AFFICHAGE CONSOLE
        # ----------------------------------------------------

        if OUTPUT_MODE in {"console", "both"}:

            batch_df.select(
                "alerte_id",
                "carte_id",
                "regle",
                "montant",
                "nb_transactions_60s",
                "score",
                "ts",
                "detected_at",
                "latence_ms",
            ).show(
                20,
                truncate=False,
            )

    finally:

        batch_df.unpersist()

        duration_ms = round(
            (
                time.perf_counter()
                - batch_start
            ) * 1000
        )

        with PRINT_LOCK:

            print(
                "Duree traitement du sink (ms) :",
                duration_ms,
                flush=True,
            )


# ============================================================
# METRIQUES STRUCTURED STREAMING
# ============================================================

def print_progress(progress):

    with PRINT_LOCK:

        print("\n" + "-" * 70)

        print(
            "METRIQUES DU PIPELINE DE FRAUDE"
        )

        print("-" * 70)

        print(
            "Batch ID :",
            progress.get("batchId"),
        )

        print(
            "Timestamp :",
            progress.get("timestamp"),
        )

        print(
            "Transactions recues :",
            progress.get("numInputRows", 0),
        )

        print(
            "Debit entrant :",
            progress.get(
                "inputRowsPerSecond",
                0,
            ),
        )

        print(
            "Debit traite :",
            progress.get(
                "processedRowsPerSecond",
                0,
            ),
        )

        duration = progress.get(
            "durationMs",
            {},
        )

        print(
            "Duree du micro-batch (ms) :",
            duration.get(
                "triggerExecution",
                0,
            ),
        )

        event_time = progress.get(
            "eventTime",
            {},
        )

        print(
            "Watermark :",
            event_time.get(
                "watermark",
                "N/A",
            ),
        )

        for operator in progress.get(
            "stateOperators",
            [],
        ):

            print("\nSTATE STORE")

            print(
                "Nom :",
                operator.get(
                    "operatorName",
                ),
            )

            print(
                "Cartes dans l'etat :",
                operator.get(
                    "numRowsTotal",
                    0,
                ),
            )

            print(
                "Etats mis a jour :",
                operator.get(
                    "numRowsUpdated",
                    0,
                ),
            )

            print(
                "Etats supprimes :",
                operator.get(
                    "numRowsRemoved",
                    0,
                ),
            )

            print(
                "Lignes rejetees par Spark watermark :",
                operator.get(
                    "numRowsDroppedByWatermark",
                    0,
                ),
            )

            print(
                "Memoire du State Store (octets) :",
                operator.get(
                    "memoryUsedBytes",
                    0,
                ),
            )

            print(
                "Metriques internes :",
                json.dumps(
                    operator.get(
                        "customMetrics",
                        {},
                    )
                ),
            )

        print(
            "-" * 70,
            flush=True,
        )


# ============================================================
# STREAMING QUERY LISTENER
# ============================================================

class FraudStreamingListener(
    StreamingQueryListener
):

    def onQueryStarted(self, event):

        with PRINT_LOCK:

            print("\n" + "=" * 70)

            print(
                "REQUETE FRAUDE DEMARREE"
            )

            print(
                "Query ID :",
                event.id,
            )

            print(
                "Run ID :",
                event.runId,
            )

            print(
                "Nom :",
                event.name,
                flush=True,
            )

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
                    flush=True,
                )

    def onQueryIdle(self, event):

        pass

    def onQueryTerminated(self, event):

        with PRINT_LOCK:

            print("\n" + "=" * 70)

            print(
                "REQUETE FRAUDE TERMINEE"
            )

            print(
                "Query ID :",
                event.id,
            )

            print(
                "Run ID :",
                event.runId,
            )

            print(
                "Exception :",
                event.exception
                or "Aucune exception signalee",
                flush=True,
            )


# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main():

    STOP_EVENT.clear()

    validate_configuration()

    spark = None

    query = None

    listener = None

    listener_registered = False

    previous_sigint = None

    previous_sigterm = None

    try:

        spark = (
            SparkSession.builder
            .appName(
                "PayTanja-Fraud-Streaming-V2"
            )
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel(
            "WARN"
        )

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC",
        )

        previous_sigint = signal.signal(
            signal.SIGINT,
            request_shutdown,
        )

        previous_sigterm = signal.signal(
            signal.SIGTERM,
            request_shutdown,
        )

        print("\n" + "=" * 70)

        print(
            "PAYTANJA - FRAUD DETECTION STREAMING V2"
        )

        print("=" * 70)

        print(
            "Spark :",
            spark.version,
        )

        print(
            "Topic source :",
            KAFKA_TOPIC,
        )

        print(
            "Topic destination :",
            KAFKA_ALERT_TOPIC,
        )

        print(
            "Checkpoint :",
            CHECKPOINT_LOCATION,
        )

        print(
            "Trigger :",
            TRIGGER_INTERVAL,
        )

        print(
            "Watermark :",
            WATERMARK_DELAY_SECONDS,
            "secondes",
        )

        print(
            "Fenetre glissante :",
            BURST_WINDOW_SECONDS,
            "secondes",
        )

        print(
            "Seuil rafale :",
            BURST_THRESHOLD,
        )

        print(
            "Regle rafale : ACTIVE"
        )

        print(
            "Regle montant anormal : "
            "EN ATTENTE ICEBERG GOLD"
        )

        print(
            "Mode de sortie :",
            OUTPUT_MODE,
            flush=True,
        )

        # ----------------------------------------------------
        # LECTURE ET VALIDATION
        # ----------------------------------------------------

        kafka_df = read_kafka(spark)

        parsed_df = parse_transactions(
            kafka_df
        )

        valid_df = validate_transactions(
            parsed_df
        )

        # ----------------------------------------------------
        # DETECTION STATEFUL
        # ----------------------------------------------------

        alerts_df = build_fraud_stream(
            valid_df
        )

        # ----------------------------------------------------
        # LISTENER
        # ----------------------------------------------------

        listener = FraudStreamingListener()

        spark.streams.addListener(
            listener
        )

        listener_registered = True

        # ----------------------------------------------------
        # DEMARRAGE DU STREAMING
        # ----------------------------------------------------

        query = (
            alerts_df.writeStream
            .queryName(
                "paytanja-fraud-stream"
            )
            .outputMode("append")
            .foreachBatch(
                process_alert_batch
            )
            .option(
                "checkpointLocation",
                CHECKPOINT_LOCATION,
            )
            .trigger(
                processingTime=TRIGGER_INTERVAL
            )
            .start()
        )

        while not STOP_EVENT.is_set():

            if query.awaitTermination(1):

                break

        if STOP_EVENT.is_set():

            print(
                "\nArret demande par signal.",
                flush=True,
            )

    except KeyboardInterrupt:

        STOP_EVENT.set()

    finally:

        try:

            if (
                query is not None
                and query.isActive
            ):

                query.stop()

        finally:

            try:

                if (
                    spark is not None
                    and listener_registered
                ):

                    spark.streams.removeListener(
                        listener
                    )

            finally:

                try:

                    if spark is not None:

                        spark.stop()

                finally:

                    if previous_sigint is not None:

                        signal.signal(
                            signal.SIGINT,
                            previous_sigint,
                        )

                    if previous_sigterm is not None:

                        signal.signal(
                            signal.SIGTERM,
                            previous_sigterm,
                        )

        print(
            "\nFRAUD STREAMING ARRETE.",
            flush=True,
        )


if __name__ == "__main__":

    main()