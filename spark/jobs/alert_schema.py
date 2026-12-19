
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    DecimalType,
    TimestampType,
    LongType,
)

from fraud_config import (
    RULE_BURST,
    RULE_ABNORMAL_AMOUNT,
    BURST_THRESHOLD,
    BURST_WINDOW_SECONDS,
    AMOUNT_MULTIPLIER,
    DEFAULT_FRAUD_SCORE,
)


# ============================================================
# PAYTANJA - SCHEMA DES ALERTES
# ============================================================

ALERT_SCHEMA = StructType([

    StructField("alerte_id", StringType(), False),

    StructField("tx_id", StringType(), False),

    StructField("carte_id", StringType(), False),

    StructField("regle", StringType(), False),

    StructField("score", DoubleType(), False),

    StructField("montant", DecimalType(18, 2), False),

    StructField("ville", StringType(), False),

    StructField("ts", TimestampType(), False),

    StructField("detected_at", TimestampType(), False),

    StructField("nb_transactions_60s", LongType(), True),

    StructField("moyenne_historique", DecimalType(18, 2), True),

    StructField("latence_ms", LongType(), False),

])
