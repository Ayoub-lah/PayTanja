
from pyspark.sql import SparkSession


def main():

    spark = (
        SparkSession.builder
        .appName("PayTanja-Spark-Test")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        print("=" * 60)
        print("PAYTANJA - TEST APACHE SPARK")
        print("=" * 60)

        print("Version Spark :", spark.version)

        print(
            "Mode execution :",
            spark.sparkContext.master
        )

        print(
            "Memoire driver :",
            spark.sparkContext.getConf().get(
                "spark.driver.memory",
                "Non configuree"
            )
        )

        print(
            "Partitions Shuffle :",
            spark.conf.get(
                "spark.sql.shuffle.partitions"
            )
        )

        print(
            "Fuseau horaire :",
            spark.conf.get(
                "spark.sql.session.timeZone"
            )
        )

        print("-" * 60)

        # Creation d'un DataFrame de test

        df = spark.range(1, 11)

        df.show()

        # Verification du nombre de lignes

        count = df.count()

        print("Nombre de lignes :", count)

        assert count == 10, "Nombre de lignes incorrect"

        # Verification d'un calcul Spark SQL

        result = df.selectExpr(
            "sum(id) AS total"
        ).collect()[0]["total"]

        print("Somme des identifiants :", result)

        assert result == 55, "Somme incorrecte"

        print("=" * 60)
        print("TEST APACHE SPARK : OK")
        print("=" * 60)

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
