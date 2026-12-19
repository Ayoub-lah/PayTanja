import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from alert_schema import ALERT_SCHEMA


# ============================================================
# CONFIGURATION
# ============================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092",
)

KAFKA_ALERT_TOPIC = os.getenv(
    "KAFKA_ALERT_TOPIC",
    "alertes",
)

ALERT_COLUMNS = ALERT_SCHEMA.fieldNames()

KAFKA_TIMESTAMP_FORMAT = (
    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
)


# ============================================================
# SERIALISATION DES ALERTES
# ============================================================

def build_kafka_alerts(
    alerts_df: DataFrame,
) -> DataFrame:

    """
    Convertit les alertes Spark en messages Kafka.

    key   : identifiant de la transaction
    value : alerte complete au format JSON
    """

    missing_columns = [
        column
        for column in ALERT_COLUMNS
        if column not in alerts_df.columns
    ]

    if missing_columns:

        raise ValueError(
            "Colonnes d'alerte manquantes : "
            + ", ".join(missing_columns)
        )

    return alerts_df.select(

        F.col("tx_id")
        .cast("string")
        .alias("key"),

        F.to_json(

            F.struct(
                *[
                    F.col(column)
                    for column in ALERT_COLUMNS
                ]
            ),

            options={
                "ignoreNullFields": "false",
                "timestampFormat": (
                    KAFKA_TIMESTAMP_FORMAT
                ),
                "timeZone": "UTC",
            },

        ).alias("value"),

    )


# ============================================================
# CONFIGURATION DU PRODUCTEUR KAFKA
# ============================================================

def get_kafka_sink_options(
    topic: str = KAFKA_ALERT_TOPIC,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
) -> dict:

    """
    Retourne les options du Kafka Sink Spark.
    """

    if not topic or not topic.strip():

        raise ValueError(
            "Le topic Kafka ne peut pas etre vide"
        )

    if not bootstrap_servers or not bootstrap_servers.strip():

        raise ValueError(
            "Les bootstrap servers sont obligatoires"
        )

    return {

        "kafka.bootstrap.servers": bootstrap_servers,

        "topic": topic,

        "kafka.acks": "all",

        "kafka.enable.idempotence": "true",

        "kafka.compression.type": "zstd",

        "kafka.retries": "2147483647",

        "kafka.max.in.flight.requests.per.connection": "5",

        "kafka.delivery.timeout.ms": "120000",

        "kafka.request.timeout.ms": "30000",

        "kafka.linger.ms": "10",

    }


# ============================================================
# PUBLICATION D'UN MICRO-BATCH
# ============================================================

def publish_alert_batch(
    alerts_df: DataFrame,
    topic: str = KAFKA_ALERT_TOPIC,
    bootstrap_servers: str = KAFKA_BOOTSTRAP_SERVERS,
) -> None:

    """
    Publie un micro-batch d'alertes dans Kafka.

    Toute exception est propagee a Spark afin
    d'empecher la validation d'un batch en echec.
    """

    kafka_df = build_kafka_alerts(
        alerts_df
    )

    options = get_kafka_sink_options(
        topic=topic,
        bootstrap_servers=bootstrap_servers,
    )

    (
        kafka_df.write
        .format("kafka")
        .options(**options)
        .save()
    )