
import json
import tempfile

from pathlib import Path

import pandas as pd

from pyspark.sql import SparkSession

from pyspark.sql.streaming.state import (
    GroupStateTimeout,
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    TimestampType,
)


# ============================================================
# SCHEMA DES TRANSACTIONS
# ============================================================

INPUT_SCHEMA = StructType([
    StructField("carte_id", StringType(), False),
    StructField("ts", TimestampType(), False),
])


# ============================================================
# SCHEMA DE L'ETAT
# ============================================================

STATE_SCHEMA = StructType([
    StructField("total", LongType(), False),
])


# ============================================================
# SCHEMA DE SORTIE
# ============================================================

OUTPUT_SCHEMA = StructType([
    StructField("carte_id", StringType(), False),
    StructField("total", LongType(), False),
])


# ============================================================
# FONCTION STATEFUL
# ============================================================

def update_card_state(key, pdf_iterator, state):

    carte_id = str(key[0])

    if state.hasTimedOut:
        state.remove()
        return

    total = 0

    if state.exists:
        total = int(state.get[0])

    received = 0
    max_event_ms = None

    for pdf in pdf_iterator:

        received += len(pdf)

        if not pdf.empty:

            event_ms = int(
                pd.Timestamp(pdf["ts"].max()).value
                // 1_000_000
            )

            if max_event_ms is None:
                max_event_ms = event_ms
            else:
                max_event_ms = max(
                    max_event_ms,
                    event_ms
                )

    if received == 0:
        return

    total += received

    state.update((total,))

    if max_event_ms is not None:

        timeout_ms = max(
            max_event_ms + 180_000,
            state.getCurrentWatermarkMs() + 1
        )

        state.setTimeoutTimestamp(timeout_ms)

    yield pd.DataFrame({
        "carte_id": [carte_id],
        "total": [total],
    })


# ============================================================
# GENERATION DES FICHIERS DE TEST
# ============================================================

def write_batch(directory, batch_id, rows):

    target = directory / f"batch-{batch_id}.json"

    temporary = directory / f".batch-{batch_id}.tmp"

    with temporary.open(
        "w",
        encoding="utf-8"
    ) as file:

        for carte_id, timestamp in rows:

            record = {
                "carte_id": carte_id,
                "ts": timestamp,
            }

            file.write(
                json.dumps(record) + "\n"
            )

    temporary.replace(target)


# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main():

    spark = (
        SparkSession.builder
        .appName("PayTanja-Stateful-Execution-Test")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        with tempfile.TemporaryDirectory(
            prefix="paytanja-stateful-test-"
        ) as temp_dir:

            root = Path(temp_dir)

            input_dir = root / "input"
            checkpoint_dir = root / "checkpoint"

            input_dir.mkdir()

            print("=" * 60)
            print("PAYTANJA - TEST EXECUTION STATEFUL")
            print("=" * 60)

            print("Spark :", spark.version)
            print("Pandas :", pd.__version__)

            print(
                "Checkpoint temporaire :",
                checkpoint_dir
            )

            # Lecture streaming

            stream = (
                spark.readStream
                .schema(INPUT_SCHEMA)
                .option("maxFilesPerTrigger", 1)
                .option(
                    "timestampFormat",
                    "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
                )
                .json(str(input_dir))
            )

            # Traitement avec etat

            result = (
                stream
                .withWatermark("ts", "2 minutes")
                .groupBy("carte_id")
                .applyInPandasWithState(
                    func=update_card_state,
                    outputStructType=OUTPUT_SCHEMA,
                    stateStructType=STATE_SCHEMA,
                    outputMode="Update",
                    timeoutConf=(
                        GroupStateTimeout.EventTimeTimeout
                    ),
                )
            )

            observed = {}

            def collect_batch(batch_df, batch_id):

                rows = batch_df.collect()

                print(
                    f"\nMICRO-BATCH {batch_id}",
                    flush=True
                )

                for row in rows:

                    carte_id = row["carte_id"]
                    total = row["total"]

                    observed[carte_id] = total

                    print(
                        f"{carte_id} : {total}",
                        flush=True
                    )

            query = (
                result.writeStream
                .outputMode("update")
                .foreachBatch(collect_batch)
                .option(
                    "checkpointLocation",
                    str(checkpoint_dir)
                )
                .trigger(processingTime="2 seconds")
                .start()
            )

            try:

                batches = [
                    [
                        ("C0001", "2026-12-11T21:00:00.000Z"),
                        ("C0001", "2026-12-11T21:00:01.000Z"),
                        ("C0002", "2026-12-11T21:00:02.000Z"),
                    ],
                    [
                        ("C0001", "2026-12-11T21:00:03.000Z"),
                        ("C0001", "2026-12-11T21:00:04.000Z"),
                        ("C0002", "2026-12-11T21:00:05.000Z"),
                    ],
                    [
                        ("C0001", "2026-12-11T21:00:06.000Z"),
                        ("C0001", "2026-12-11T21:00:07.000Z"),
                    ],
                ]

                expected = [
                    {"C0001": 2, "C0002": 1},
                    {"C0001": 4, "C0002": 2},
                    {"C0001": 6, "C0002": 2},
                ]

                for batch_id, rows in enumerate(batches):

                    write_batch(
                        input_dir,
                        batch_id,
                        rows
                    )

                    query.processAllAvailable()

                    print(
                        "\nEtat observe :",
                        dict(observed)
                    )

                    print(
                        "Etat attendu :",
                        expected[batch_id]
                    )

                    assert observed == expected[batch_id], (
                        f"Etat incorrect apres batch {batch_id}"
                    )

                    print(
                        f"TEST BATCH {batch_id} REUSSI.",
                        flush=True
                    )

                print("\n" + "=" * 60)
                print("RESULTAT FINAL")
                print("=" * 60)

                print("C0001 :", observed["C0001"])
                print("C0002 :", observed["C0002"])

                print("\nMETRIQUES STATEFUL")

                for progress in query.recentProgress:

                    for operator in progress.get(
                        "stateOperators",
                        []
                    ):

                        print(
                            "Batch :", progress.get("batchId"),
                            "| Operateur :", operator.get("operatorName"),
                            "| Etat :", operator.get("numRowsTotal"),
                            "| Memoire :", operator.get("memoryUsedBytes")
                        )

                print(
                    "\nTEST EXECUTION STATEFUL REUSSI.",
                    flush=True
                )

            finally:

                if query.isActive:
                    query.stop()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
