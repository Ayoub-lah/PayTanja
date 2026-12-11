
import os

from pyspark.sql import SparkSession

from pyspark.sql.functions import (
    col,
    from_json,
    count,
    when,
    coalesce,
    lit,
)

from schemas import TRANSACTION_SCHEMA


# ==================================================
# CONFIGURATION
# ==================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "transactions"
)

CHECKPOINT_LOCATION = (
    "/opt/paytanja/checkpoints/kafka-reader-v1"
)

MAX_OFFSETS_PER_TRIGGER = 5000


# ==================================================
# TRAITEMENT D'UN MICRO-BATCH
# ==================================================

def process_batch(batch_df, batch_id):

    batch_df.persist()

    try:

        stats = batch_df.agg(

            count("*").alias("total"),

            count(
                when(col("is_valid"), 1)
            ).alias("valides"),

            count(
                when(~col("is_valid"), 1)
            ).alias("invalides"),

        ).collect()[0]

        print("\n" + "=" * 60)

        print(f"MICRO-BATCH SPARK : {batch_id}")

        print("=" * 60)

        print("Messages recus :", stats["total"])

        print("Transactions valides :", stats["valides"])

        print("Transactions invalides :", stats["invalides"])

        if stats["total"] == 0:
            return

        print("\nExemples de transactions valides :")

        (
            batch_df
            .filter(col("is_valid"))
            .select(
                "tx_id",
                "carte_id",
                "ville",
                "montant",
                "ts",
                "partition",
                "offset",
            )
            .show(5, truncate=False)
        )

        if stats["invalides"] > 0:

            print("\nExemples de messages invalides :")

            (
                batch_df
                .filter(~col("is_valid"))
                .select(
                    "raw_value",
                    "partition",
                    "offset",
                )
                .show(5, truncate=False)
            )

        print("=" * 60)

    finally:

        batch_df.unpersist()


# ==================================================
# PROGRAMME PRINCIPAL
# ==================================================

def main():

    spark = (
        SparkSession.builder
        .appName("PayTanja-Kafka-Reader")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    query = None

    try:

        print("=" * 60)
        print("PAYTANJA - SPARK KAFKA READER")
        print("=" * 60)

        print("Version Spark :", spark.version)

        print("Mode :", spark.sparkContext.master)

        print("Brokers Kafka :", KAFKA_BOOTSTRAP_SERVERS)

        print("Topic :", KAFKA_TOPIC)

        print("Checkpoint :", CHECKPOINT_LOCATION)

        # ------------------------------------------
        # 1. Lecture Streaming depuis Kafka
        # ------------------------------------------

        kafka_df = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS
            )
            .option(
                "subscribe",
                KAFKA_TOPIC
            )
            .option(
                "startingOffsets",
                "earliest"
            )
            .option(
                "maxOffsetsPerTrigger",
                MAX_OFFSETS_PER_TRIGGER
            )
            .option(
                "failOnDataLoss",
                "true"
            )
            .load()
        )

        # ------------------------------------------
        # 2. Conversion des messages Kafka
        # ------------------------------------------

        raw_df = kafka_df.select(

            col("key")
            .cast("string")
            .alias("kafka_key"),

            col("value")
            .cast("string")
            .alias("raw_value"),

            col("topic"),

            col("partition"),

            col("offset"),

            col("timestamp")
            .alias("kafka_timestamp"),

        )

        # ------------------------------------------
        # 3. Parsing JSON
        # ------------------------------------------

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

        transactions_df = parsed_df.select(

            "transaction.*",

            "kafka_key",

            "raw_value",

            "topic",

            "partition",

            "offset",

            "kafka_timestamp",

        )

        # ------------------------------------------
        # 4. Validation des transactions
        # ------------------------------------------

        validated_df = transactions_df.withColumn(

            "is_valid",

            coalesce(

                (
                    col("tx_id").isNotNull()
                    & (col("tx_id") != "")

                    & col("carte_id").isNotNull()
                    & (col("carte_id") != "")

                    & col("ville").isin(
                        "Tanger",
                        "Casablanca",
                        "Rabat",
                        "Marrakech",
                        "Fès",
                        "Agadir",
                    )

                    & col("montant").isNotNull()
                    & (col("montant") > 0)

                    & col("ts").isNotNull()

                    & col("latitude").between(-90, 90)

                    & col("longitude").between(-180, 180)

                    & col("commercant_id").isNotNull()
                    & (col("commercant_id") != "")

                    & (col("devise") == "MAD")

                    & (
                        col("kafka_key")
                        == col("carte_id")
                    )
                ),

                lit(False)

            )

        )

        print("\nSCHEMA DES TRANSACTIONS :")

        validated_df.printSchema()

        # ------------------------------------------
        # 5. Execution Structured Streaming
        # ------------------------------------------

        query = (

            validated_df.writeStream

            .queryName("paytanja-kafka-reader")

            .outputMode("append")

            .foreachBatch(process_batch)

            .option(
                "checkpointLocation",
                CHECKPOINT_LOCATION
            )

            .trigger(availableNow=True)

            .start()

        )

        query.awaitTermination()

        print("\n" + "=" * 60)
        print("LECTURE SPARK TERMINEE")
        print("=" * 60)

        total_read = sum(
            progress.get("numInputRows", 0)
            for progress in query.recentProgress
        )

        print(
            "Messages lus (progression recente) :",
            total_read
        )

        print("TEST SPARK-KAFKA : TERMINE")

    finally:

        if query is not None and query.isActive:

            query.stop()

        spark.stop()


if __name__ == "__main__":

    main()
