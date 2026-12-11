
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
    TimestampType,
    DoubleType,
    BooleanType,
)


TRANSACTION_SCHEMA = StructType([

    StructField("tx_id", StringType(), True),

    StructField("carte_id", StringType(), True),

    StructField("ville", StringType(), True),

    StructField("montant", DecimalType(18, 2), True),

    StructField("ts", TimestampType(), True),

    StructField("latitude", DoubleType(), True),

    StructField("longitude", DoubleType(), True),

    StructField("commercant_id", StringType(), True),

    StructField("devise", StringType(), True),

    StructField("fraude_injectee", BooleanType(), True),

    StructField("type_fraude", StringType(), True),

])
