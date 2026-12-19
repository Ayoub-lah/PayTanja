
from pyspark.sql import SparkSession
from pyspark.sql.streaming.state import (
    GroupState,
    GroupStateTimeout,
)


def main():

    spark = (
        SparkSession.builder
        .appName("PayTanja-Stateful-API-Test")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 60)
        print("PAYTANJA - VALIDATION API STATEFUL")
        print("=" * 60)

        print("Version Spark :", spark.version)

        df = spark.createDataFrame(
            [("C0001", 250.0)],
            ["carte_id", "montant"]
        )

        grouped = df.groupBy("carte_id")

        available = callable(
            getattr(
                grouped,
                "applyInPandasWithState",
                None
            )
        )

        print(
            "applyInPandasWithState disponible :",
            available
        )

        print(
            "GroupState disponible :",
            GroupState is not None
        )

        print(
            "EventTimeTimeout :",
            GroupStateTimeout.EventTimeTimeout
        )

        print(
            "ProcessingTimeTimeout :",
            GroupStateTimeout.ProcessingTimeTimeout
        )

        print(
            "NoTimeout :",
            GroupStateTimeout.NoTimeout
        )

        assert available, (
            "API applyInPandasWithState indisponible"
        )

        print("\nTEST DE DISPONIBILITE API REUSSI.")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
