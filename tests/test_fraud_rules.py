
import sys
import unittest

from decimal import Decimal

from pathlib import Path


# Permet d'importer les modules metier sans PySpark.

JOBS_DIRECTORY = (

    Path(__file__).resolve().parents[1]

    / "spark"

    / "jobs"

)

sys.path.insert(
    0,
    str(JOBS_DIRECTORY)
)


from fraud_rules import (
    FraudTransaction,
    CardFraudState,
    process_burst_transactions,
    detect_abnormal_amount,
)


BASE_TIME_MS = 1_800_000_000_000


def make_transaction(
    tx_id,
    seconds,
    carte_id="C0001",
    montant="250.00",
):

    return FraudTransaction(

        tx_id=tx_id,

        carte_id=carte_id,

        event_time_ms=(
            BASE_TIME_MS + int(seconds * 1000)
        ),

        montant=Decimal(montant),

        ville="Tanger",

    )


class TestBurstRule(unittest.TestCase):

    def setUp(self):

        self.state = CardFraudState()

    def process(
        self,
        transactions,
        watermark_ms=None,
    ):

        return process_burst_transactions(

            carte_id="C0001",

            state=self.state,

            incoming=transactions,

            watermark_ms=watermark_ms,

        )

    # --------------------------------------------------------
    # TEST 1 - Cinq transactions : aucune alerte
    # --------------------------------------------------------

    def test_five_transactions_no_alert(self):

        transactions = [

            make_transaction(f"T{i}", i * 5)

            for i in range(5)

        ]

        result = self.process(transactions)

        self.assertEqual(result.accepted, 5)

        self.assertEqual(len(result.alerts), 0)

    # --------------------------------------------------------
    # TEST 2 - Sixieme transaction : alerte
    # --------------------------------------------------------

    def test_sixth_transaction_alert(self):

        transactions = [

            make_transaction(f"T{i}", i * 5)

            for i in range(6)

        ]

        result = self.process(transactions)

        self.assertEqual(len(result.alerts), 1)

        alert = result.alerts[0]

        self.assertEqual(
            alert.transaction.tx_id,
            "T5"
        )

        self.assertEqual(
            alert.nb_transactions_60s,
            6
        )

        self.assertEqual(
            alert.alerte_id,
            "T5:rafale"
        )

    # --------------------------------------------------------
    # TEST 3 - Septieme transaction : nouvelle alerte
    # --------------------------------------------------------

    def test_seventh_transaction_alert(self):

        first = [

            make_transaction(f"T{i}", i * 5)

            for i in range(6)

        ]

        self.process(first)

        result = self.process([

            make_transaction("T6", 30)

        ])

        self.assertEqual(len(result.alerts), 1)

        self.assertEqual(
            result.alerts[0].transaction.tx_id,
            "T6"
        )

        self.assertEqual(
            result.alerts[0].nb_transactions_60s,
            7
        )

    # --------------------------------------------------------
    # TEST 4 - Doublon ignore
    # --------------------------------------------------------

    def test_duplicate_ignored(self):

        transaction = make_transaction("T1", 10)

        result = self.process([

            transaction,

            transaction,

        ])

        self.assertEqual(result.accepted, 1)

        self.assertEqual(result.duplicates, 1)

        self.assertEqual(
            len(self.state.transactions),
            1
        )

    # --------------------------------------------------------
    # TEST 5 - Pas de repetition d'une alerte
    # --------------------------------------------------------

    def test_alert_not_repeated(self):

        transactions = [

            make_transaction(f"T{i}", i * 5)

            for i in range(6)

        ]

        first = self.process(transactions)

        second = self.process([transactions[-1]])

        self.assertEqual(len(first.alerts), 1)

        self.assertEqual(len(second.alerts), 0)

        self.assertEqual(second.duplicates, 1)

    # --------------------------------------------------------
    # TEST 6 - Fenetre glissante : borne exacte
    # --------------------------------------------------------

    def test_exact_sixty_second_boundary(self):

        transactions = [

            make_transaction("T0", 0),

            make_transaction("T1", 10),

            make_transaction("T2", 20),

            make_transaction("T3", 30),

            make_transaction("T4", 40),

            make_transaction("T5", 60),

        ]

        result = self.process(transactions)

        self.assertEqual(len(result.alerts), 0)

    # --------------------------------------------------------
    # TEST 7 - Transaction juste avant la borne
    # --------------------------------------------------------

    def test_inside_sixty_second_boundary(self):

        transactions = [

            make_transaction("T0", 0),

            make_transaction("T1", 10),

            make_transaction("T2", 20),

            make_transaction("T3", 30),

            make_transaction("T4", 40),

            make_transaction("T5", 59.999),

        ]

        result = self.process(transactions)

        self.assertEqual(len(result.alerts), 1)

        self.assertEqual(
            result.alerts[0].nb_transactions_60s,
            6
        )

    # --------------------------------------------------------
    # TEST 8 - Transaction desordonnee
    # --------------------------------------------------------

    def test_out_of_order_transaction(self):

        first = [

            make_transaction("T0", 0),

            make_transaction("T1", 10),

            make_transaction("T2", 20),

            make_transaction("T3", 30),

            make_transaction("T5", 50),

        ]

        result = self.process(first)

        self.assertEqual(len(result.alerts), 0)

        result = self.process(

            [make_transaction("T4", 40)],

            watermark_ms=BASE_TIME_MS - 60_000,

        )

        self.assertEqual(len(result.alerts), 1)

        self.assertEqual(
            result.alerts[0].transaction.tx_id,
            "T5"
        )

    # --------------------------------------------------------
    # TEST 9 - Transaction trop tardive
    # --------------------------------------------------------

    def test_late_transaction_ignored(self):

        result = self.process(

            [make_transaction("T1", 10)],

            watermark_ms=BASE_TIME_MS + 20_000,

        )

        self.assertEqual(result.late, 1)

        self.assertEqual(result.accepted, 0)

        self.assertEqual(
            len(self.state.transactions),
            0
        )

    # --------------------------------------------------------
    # TEST 10 - Transaction exactement au watermark
    # --------------------------------------------------------

    def test_watermark_boundary(self):

        result = self.process(

            [make_transaction("T1", 10)],

            watermark_ms=BASE_TIME_MS + 10_000,

        )

        self.assertEqual(result.late, 1)

        self.assertEqual(result.accepted, 0)

    # --------------------------------------------------------
    # TEST 11 - Nettoyage de l'etat
    # --------------------------------------------------------

    def test_expired_transactions_removed(self):

        transactions = [

            make_transaction("T0", 0),

            make_transaction("T1", 10),

            make_transaction("T2", 50),

        ]

        self.process(transactions)

        result = self.process(

            [],

            watermark_ms=BASE_TIME_MS + 80_000,

        )

        self.assertEqual(result.expired, 2)

        self.assertEqual(
            set(self.state.transactions),
            {"T2"}
        )

    # --------------------------------------------------------
    # TEST 12 - Historique encore utile
    # --------------------------------------------------------

    def test_history_before_watermark_retained(self):

        transactions = [

            make_transaction(f"T{i}", i * 10)

            for i in range(5)

        ]

        self.process(transactions)

        result = self.process(

            [make_transaction("T5", 50)],

            watermark_ms=BASE_TIME_MS + 35_000,

        )

        self.assertEqual(len(result.alerts), 1)

        self.assertEqual(
            result.alerts[0].nb_transactions_60s,
            6
        )

    # --------------------------------------------------------
    # TEST 13 - Isolation des cartes
    # --------------------------------------------------------

    def test_card_isolation(self):

        first_state = CardFraudState()

        second_state = CardFraudState()

        first = process_burst_transactions(

            "C0001",

            first_state,

            [

                make_transaction(f"A{i}", i)

                for i in range(4)

            ],

        )

        second = process_burst_transactions(

            "C0002",

            second_state,

            [

                make_transaction(
                    f"B{i}",
                    i,
                    carte_id="C0002"
                )

                for i in range(4)

            ],

        )

        self.assertEqual(len(first.alerts), 0)

        self.assertEqual(len(second.alerts), 0)

    # --------------------------------------------------------
    # TEST 14 - Carte incorrecte
    # --------------------------------------------------------

    def test_wrong_card_rejected(self):

        with self.assertRaises(ValueError):

            self.process([

                make_transaction(

                    "T1",

                    10,

                    carte_id="C0002",

                )

            ])

    # --------------------------------------------------------
    # TEST 15 - Timestamps identiques
    # --------------------------------------------------------

    def test_identical_timestamps(self):

        transactions = [

            make_transaction(f"T{i}", 10)

            for i in range(6)

        ]

        result = self.process(transactions)

        self.assertEqual(len(result.alerts), 6)

        for alert in result.alerts:

            self.assertEqual(
                alert.nb_transactions_60s,
                6
            )

    # --------------------------------------------------------
    # TEST 16 - Suppression des identifiants d'alertes expires
    # --------------------------------------------------------

    def test_expired_alert_ids_removed(self):

        transactions = [

            make_transaction(f"T{i}", i)

            for i in range(6)

        ]

        self.process(transactions)

        self.assertIn(
            "T5",
            self.state.emitted_burst_ids
        )

        self.process(

            [],

            watermark_ms=BASE_TIME_MS + 70_000,

        )

        self.assertEqual(
            len(self.state.transactions),
            0
        )

        self.assertEqual(
            len(self.state.emitted_burst_ids),
            0
        )


class TestAbnormalAmountRule(unittest.TestCase):

    # --------------------------------------------------------
    # TEST 17 - Montant normal
    # --------------------------------------------------------

    def test_normal_amount(self):

        transaction = make_transaction(

            "T1",

            0,

            montant="500.00",

        )

        result = detect_abnormal_amount(

            transaction,

            Decimal("100.00"),

        )

        self.assertIsNone(result)

    # --------------------------------------------------------
    # TEST 18 - Montant exactement egal au seuil
    # --------------------------------------------------------

    def test_exact_threshold(self):

        transaction = make_transaction(

            "T1",

            0,

            montant="1000.00",

        )

        result = detect_abnormal_amount(

            transaction,

            Decimal("100.00"),

        )

        self.assertIsNone(result)

    # --------------------------------------------------------
    # TEST 19 - Montant superieur au seuil
    # --------------------------------------------------------

    def test_abnormal_amount(self):

        transaction = make_transaction(

            "T1",

            0,

            montant="1000.01",

        )

        result = detect_abnormal_amount(

            transaction,

            Decimal("100.00"),

        )

        self.assertIsNotNone(result)

        self.assertEqual(

            result.alerte_id,

            "T1:montant_anormal",

        )

        self.assertEqual(result.score, 1.0)

    # --------------------------------------------------------
    # TEST 20 - Moyenne historique absente
    # --------------------------------------------------------

    def test_missing_historical_mean(self):

        transaction = make_transaction("T1", 0)

        result = detect_abnormal_amount(

            transaction,

            None,

        )

        self.assertIsNone(result)

    # --------------------------------------------------------
    # TEST 21 - Moyennes historiques invalides
    # --------------------------------------------------------

    def test_invalid_historical_mean(self):

        transaction = make_transaction("T1", 0)

        for mean in [

            Decimal("0"),

            Decimal("-100"),

            Decimal("NaN"),

            Decimal("Infinity"),

        ]:

            with self.subTest(mean=mean):

                result = detect_abnormal_amount(

                    transaction,

                    mean,

                )

                self.assertIsNone(result)


if __name__ == "__main__":

    unittest.main(verbosity=2)
