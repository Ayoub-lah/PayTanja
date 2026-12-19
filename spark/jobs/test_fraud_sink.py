import json
import unittest

from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession

from alert_schema import ALERT_SCHEMA

from fraud_sink import (
    build_kafka_alerts,
    get_kafka_sink_options,
)


class TestFraudSink(unittest.TestCase):

    @classmethod
    def setUpClass(cls):

        cls.spark = (
            SparkSession.builder
            .appName("PayTanja-Test-Fraud-Sink")
            .getOrCreate()
        )

        cls.spark.sparkContext.setLogLevel(
            "ERROR"
        )

        cls.spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC",
        )

        cls.alert = {

            "alerte_id": "TX-001:rafale",

            "tx_id": "TX-001",

            "carte_id": "C0001",

            "regle": "rafale",

            "score": 1.0,

            "montant": Decimal("250.00"),

            "ville": "Tanger",

            "ts": datetime(
                2026, 12, 11,
                22, 55, 21, 283000,
                tzinfo=timezone.utc,
            ),

            "detected_at": datetime(
                2026, 12, 11,
                22, 55, 23, 283000,
                tzinfo=timezone.utc,
            ),

            "nb_transactions_60s": 6,

            "moyenne_historique": None,

            "latence_ms": 2000,

        }

        cls.alerts_df = cls.spark.createDataFrame(
            [cls.alert],
            schema=ALERT_SCHEMA,
        )

        cls.kafka_df = build_kafka_alerts(
            cls.alerts_df
        )

        cls.kafka_row = cls.kafka_df.first()

        cls.payload = json.loads(
            cls.kafka_row["value"]
        )

    @classmethod
    def tearDownClass(cls):

        cls.spark.stop()

    # ========================================================
    # TESTS DE SERIALISATION
    # ========================================================

    def test_kafka_columns(self):

        self.assertEqual(
            self.kafka_df.columns,
            ["key", "value"],
        )

    def test_kafka_column_types(self):

        self.assertEqual(
            self.kafka_df.dtypes,
            [
                ("key", "string"),
                ("value", "string"),
            ],
        )

    def test_kafka_key(self):

        self.assertEqual(
            self.kafka_row["key"],
            "TX-001",
        )

    def test_complete_json_schema(self):

        self.assertEqual(
            set(self.payload.keys()),
            set(ALERT_SCHEMA.fieldNames()),
        )

        self.assertEqual(
            len(self.payload),
            12,
        )

    def test_alert_identifier(self):

        self.assertEqual(
            self.payload["alerte_id"],
            "TX-001:rafale",
        )

    def test_business_fields(self):

        self.assertEqual(
            self.payload["carte_id"],
            "C0001",
        )

        self.assertEqual(
            self.payload["regle"],
            "rafale",
        )

        self.assertEqual(
            self.payload["score"],
            1.0,
        )

        self.assertEqual(
            self.payload["montant"],
            250.00,
        )

        self.assertEqual(
            self.payload["nb_transactions_60s"],
            6,
        )

        self.assertEqual(
            self.payload["latence_ms"],
            2000,
        )

    def test_null_field_preserved(self):

        self.assertIn(
            "moyenne_historique",
            self.payload,
        )

        self.assertIsNone(
            self.payload["moyenne_historique"]
        )

    def test_utc_timestamp(self):

        self.assertEqual(
            self.payload["ts"],
            "2026-12-11T22:55:21.283Z",
        )

        self.assertEqual(
            self.payload["detected_at"],
            "2026-12-11T22:55:23.283Z",
        )

    def test_missing_column_rejected(self):

        invalid_df = self.alerts_df.drop(
            "tx_id"
        )

        with self.assertRaises(ValueError):

            build_kafka_alerts(
                invalid_df
            )

    def test_empty_dataframe(self):

        empty_df = self.spark.createDataFrame(
            [],
            schema=ALERT_SCHEMA,
        )

        kafka_df = build_kafka_alerts(
            empty_df
        )

        self.assertEqual(
            kafka_df.count(),
            0,
        )

    # ========================================================
    # TESTS DE CONFIGURATION KAFKA
    # ========================================================

    def test_destination_topic(self):

        options = get_kafka_sink_options(
            topic="alertes-test",
        )

        self.assertEqual(
            options["topic"],
            "alertes-test",
        )

    def test_reliable_producer_options(self):

        options = get_kafka_sink_options()

        self.assertEqual(
            options["kafka.acks"],
            "all",
        )

        self.assertEqual(
            options["kafka.enable.idempotence"],
            "true",
        )

        self.assertEqual(
            options["kafka.compression.type"],
            "zstd",
        )

        self.assertLessEqual(
            int(
                options[
                    "kafka.max.in.flight.requests.per.connection"
                ]
            ),
            5,
        )

    def test_empty_topic_rejected(self):

        with self.assertRaises(ValueError):

            get_kafka_sink_options(
                topic=""
            )

    def test_empty_bootstrap_servers_rejected(self):

        with self.assertRaises(ValueError):

            get_kafka_sink_options(
                bootstrap_servers=""
            )


if __name__ == "__main__":

    unittest.main(
        verbosity=2
    )