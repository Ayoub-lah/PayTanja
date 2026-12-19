
import json
import unittest

from decimal import Decimal

import pandas as pd

from fraud_rules import (
    FraudTransaction,
    CardFraudState,
    process_burst_transactions,
)

from fraud_state import (
    STATE_VERSION,
    ALERT_COLUMNS,
    serialize_state,
    deserialize_state,
    timestamp_to_ms,
    ms_to_timestamp,
    detections_to_dataframe,
    update_fraud_state,
)


BASE_TIME_MS = 1_800_000_000_000


def make_transaction(index):

    return FraudTransaction(

        tx_id=f"T{index}",

        carte_id="C0001",

        event_time_ms=(

            BASE_TIME_MS + index * 1000

        ),

        montant=Decimal("250.37"),

        ville="Tanger",

    )


# ============================================================
# SIMULATION DE GROUPSTATE
# ============================================================

class FakeGroupState:

    def __init__(
        self,
        payload=None,
        watermark_ms=0,
        timed_out=False,
    ):

        self.payload = payload

        self.watermark_ms = watermark_ms

        self.hasTimedOut = timed_out

        self.timeout_ms = None

    @property
    def exists(self):

        return self.payload is not None

    @property
    def get(self):

        if not self.exists:

            raise ValueError(
                "Etat absent"
            )

        return (self.payload,)

    def update(self, value):

        self.payload = value[0]

    def remove(self):

        self.payload = None

        self.timeout_ms = None

    def getCurrentWatermarkMs(self):

        return self.watermark_ms

    def setTimeoutTimestamp(self, timestamp):

        self.timeout_ms = timestamp


def make_dataframe(transactions):

    return pd.DataFrame([

        {

            "tx_id": transaction.tx_id,

            "carte_id": transaction.carte_id,

            "montant": transaction.montant,

            "ville": transaction.ville,

            "ts": ms_to_timestamp(
                transaction.event_time_ms
            ),

        }

        for transaction in transactions

    ])


# ============================================================
# TESTS DE SERIALISATION
# ============================================================

class TestFraudStateSerialization(unittest.TestCase):

    def test_empty_state(self):

        state = CardFraudState()

        restored = deserialize_state(

            serialize_state(state)

        )

        self.assertEqual(state, restored)

    def test_state_roundtrip(self):

        state = CardFraudState()

        process_burst_transactions(

            "C0001",

            state,

            [make_transaction(i) for i in range(6)],

        )

        payload = serialize_state(state)

        restored = deserialize_state(payload)

        self.assertEqual(state, restored)

        self.assertEqual(

            restored.emitted_burst_ids,

            {"T5"},

        )

    def test_decimal_precision(self):

        transaction = make_transaction(1)

        state = CardFraudState(

            transactions={

                transaction.tx_id: transaction

            }

        )

        restored = deserialize_state(

            serialize_state(state)

        )

        self.assertEqual(

            restored.transactions["T1"].montant,

            Decimal("250.37"),

        )

    def test_state_version(self):

        payload = json.loads(

            serialize_state(CardFraudState())

        )

        self.assertEqual(

            payload["version"],

            STATE_VERSION,

        )

    def test_invalid_version(self):

        payload = json.dumps({

            "version": 999,

            "transactions": [],

            "emitted_burst_ids": [],

        })

        with self.assertRaises(ValueError):

            deserialize_state(payload)

    def test_inconsistent_alert_ids(self):

        payload = json.dumps({

            "version": STATE_VERSION,

            "transactions": [],

            "emitted_burst_ids": ["UNKNOWN"],

        })

        with self.assertRaises(ValueError):

            deserialize_state(payload)


# ============================================================
# TESTS DE CONVERSION
# ============================================================

class TestFraudStateConversion(unittest.TestCase):

    def test_timestamp_roundtrip(self):

        timestamp = ms_to_timestamp(

            BASE_TIME_MS + 123

        )

        self.assertEqual(

            timestamp_to_ms(timestamp),

            BASE_TIME_MS + 123,

        )

    def test_alert_dataframe(self):

        state = CardFraudState()

        result = process_burst_transactions(

            "C0001",

            state,

            [make_transaction(i) for i in range(6)],

        )

        pdf = detections_to_dataframe(

            result.alerts,

            BASE_TIME_MS + 6000,

        )

        self.assertEqual(

            list(pdf.columns),

            ALERT_COLUMNS,

        )

        self.assertEqual(len(pdf), 1)

        row = pdf.iloc[0]

        self.assertEqual(

            row["alerte_id"],

            "T5:rafale",

        )

        self.assertEqual(

            row["nb_transactions_60s"],

            6,

        )

        self.assertEqual(

            row["latence_ms"],

            1000,

        )

        self.assertEqual(

            row["montant"],

            Decimal("250.37"),

        )


# ============================================================
# TESTS DE L'ADAPTATEUR GROUPSTATE
# ============================================================

class TestFraudStateAdapter(unittest.TestCase):

    def test_state_across_batches(self):

        group_state = FakeGroupState()

        first = make_dataframe([

            make_transaction(i)

            for i in range(5)

        ])

        output = list(

            update_fraud_state(

                ("C0001",),

                iter([first]),

                group_state,

            )

        )

        self.assertEqual(output, [])

        self.assertTrue(group_state.exists)

        second = make_dataframe([

            make_transaction(5)

        ])

        output = list(

            update_fraud_state(

                ("C0001",),

                iter([second]),

                group_state,

            )

        )

        self.assertEqual(len(output), 1)

        self.assertEqual(len(output[0]), 1)

        self.assertEqual(

            output[0].iloc[0]["alerte_id"],

            "T5:rafale",

        )

        restored = deserialize_state(

            group_state.payload

        )

        self.assertEqual(

            len(restored.transactions),

            6,

        )

    def test_duplicate_after_state_restore(self):

        group_state = FakeGroupState()

        first = make_dataframe([

            make_transaction(i)

            for i in range(6)

        ])

        list(update_fraud_state(

            ("C0001",),

            iter([first]),

            group_state,

        ))

        restored_group = FakeGroupState(

            payload=group_state.payload

        )

        duplicate = make_dataframe([

            make_transaction(5)

        ])

        output = list(update_fraud_state(

            ("C0001",),

            iter([duplicate]),

            restored_group,

        ))

        self.assertEqual(output, [])

    def test_timeout_timestamp(self):

        group_state = FakeGroupState()

        pdf = make_dataframe([

            make_transaction(5)

        ])

        list(update_fraud_state(

            ("C0001",),

            iter([pdf]),

            group_state,

        ))

        self.assertEqual(

            group_state.timeout_ms,

            BASE_TIME_MS + 65_000,

        )

    def test_expired_state_removed(self):

        group_state = FakeGroupState()

        pdf = make_dataframe([

            make_transaction(5)

        ])

        list(update_fraud_state(

            ("C0001",),

            iter([pdf]),

            group_state,

        ))

        group_state.watermark_ms = (

            BASE_TIME_MS + 70_000

        )

        group_state.hasTimedOut = True

        output = list(update_fraud_state(

            ("C0001",),

            iter([]),

            group_state,

        ))

        self.assertEqual(output, [])

        self.assertFalse(group_state.exists)

    def test_late_transaction_ignored(self):

        group_state = FakeGroupState(

            watermark_ms=BASE_TIME_MS + 10_000

        )

        pdf = make_dataframe([

            make_transaction(5)

        ])

        output = list(update_fraud_state(

            ("C0001",),

            iter([pdf]),

            group_state,

        ))

        self.assertEqual(output, [])

        self.assertFalse(group_state.exists)


if __name__ == "__main__":

    unittest.main(verbosity=2)
