
from pyspark.sql import SparkSession

from alert_schema import (
    ALERT_SCHEMA,
    RULE_BURST,
    RULE_ABNORMAL_AMOUNT,
    BURST_THRESHOLD,
    BURST_WINDOW_SECONDS,
    AMOUNT_MULTIPLIER,
    DEFAULT_FRAUD_SCORE,
)


def main():

    spark = (
        SparkSession.builder
        .appName("PayTanja-Alert-Schema-Test")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 60)
        print("PAYTANJA - VALIDATION DU SCHEMA DES ALERTES")
        print("=" * 60)

        df = spark.createDataFrame(
            [],
            ALERT_SCHEMA
        )

        df.printSchema()

        print("\nNombre de champs :", len(df.schema.fields))

        print("\nCONFIGURATION DES REGLES")

        print("Regle rafale :", RULE_BURST)

        print("Seuil rafale :", BURST_THRESHOLD)

        print("Fenetre :", BURST_WINDOW_SECONDS, "secondes")

        print("Regle montant :", RULE_ABNORMAL_AMOUNT)

        print("Multiplicateur :", AMOUNT_MULTIPLIER)

        print("Score :", DEFAULT_FRAUD_SCORE)

        assert len(df.schema.fields) == 12

        assert BURST_THRESHOLD == 5

        assert BURST_WINDOW_SECONDS == 60

        assert AMOUNT_MULTIPLIER == 10

        assert 0.0 <= DEFAULT_FRAUD_SCORE <= 1.0

        print("\nTEST DU SCHEMA REUSSI.")

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
