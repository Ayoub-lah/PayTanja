import uuid

from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from producer.settings import KAFKA_BOOTSTRAP_SERVERS

from tests.test_fraud_streaming import (
    create_transaction,
    publish_transactions,
    wait_for_spark,
    print_test,
    DELIVERY_TIMEOUT,
)


# ============================================================
# CONFIGURATION
# ============================================================

REFERENCE_TIME = datetime.fromisoformat(
    "2026-12-11T22:55:26.283+00:00"
)


# ============================================================
# CREATION DES TRANSACTIONS
# ============================================================

def make_transaction(carte_id, seconds, tx_id=None):

    transaction = create_transaction(
        event_time=REFERENCE_TIME + timedelta(
            seconds=seconds
        ),
        tx_id=tx_id or str(uuid.uuid4()),
    )

    transaction["carte_id"] = carte_id

    return transaction


# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main():

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })

    print_test(
        "PAYTANJA - TESTS AVANCES DE FRAUDE"
    )

    print(
        "Reference UTC :",
        REFERENCE_TIME,
    )

    try:

        # ----------------------------------------------------
        # T5 : ISOLATION DES CARTES
        # ----------------------------------------------------

        print_test(
            "T5 - ISOLATION DES CARTES"
        )

        transactions = []

        for carte_id in ["C0002", "C0003"]:

            for seconds in [-40, -30, -20, -10]:

                transactions.append(
                    make_transaction(
                        carte_id,
                        seconds,
                    )
                )

        publish_transactions(
            producer,
            transactions,
        )

        wait_for_spark(
            "8 transactions, 4 par carte. "
            "Aucune nouvelle alerte."
        )

        # ----------------------------------------------------
        # T6 : LIMITE EXACTE DE 60 SECONDES
        # ----------------------------------------------------

        print_test(
            "T6 - LIMITE EXACTE DE 60 SECONDES"
        )

        transactions = [
            make_transaction(
                "C0004",
                seconds,
            )
            for seconds in [
                -60,
                -50,
                -40,
                -30,
                -20,
                0,
            ]
        ]

        publish_transactions(
            producer,
            transactions,
        )

        wait_for_spark(
            "6 transactions sur exactement "
            "60 secondes. Aucune nouvelle alerte."
        )

        # ----------------------------------------------------
        # T7 : TRANSACTION DESORDONNEE
        # ----------------------------------------------------

        print_test(
            "T7-A - CINQ TRANSACTIONS INITIALES"
        )

        transactions = [
            make_transaction(
                "C0005",
                seconds,
            )
            for seconds in [
                -50,
                -40,
                -30,
                -20,
                0,
            ]
        ]

        target_transaction = transactions[-1]

        publish_transactions(
            producer,
            transactions,
        )

        wait_for_spark(
            "5 transactions pour C0005. "
            "Aucune nouvelle alerte."
        )

        print_test(
            "T7-B - TRANSACTION DESORDONNEE"
        )

        out_of_order_transaction = make_transaction(
            "C0005",
            -10,
        )

        publish_transactions(
            producer,
            [out_of_order_transaction],
        )

        print(
            "TX_ID attendu dans l'alerte :",
            target_transaction["tx_id"],
        )

        print(
            "ALERTE_ID attendu :",
            target_transaction["tx_id"] + ":rafale",
        )

        wait_for_spark(
            "1 nouvelle alerte retroactive "
            "pour C0005, compteur = 6."
        )

        # ----------------------------------------------------
        # T8 : TRANSACTION TROP TARDIVE
        # ----------------------------------------------------

        print_test(
            "T8 - TRANSACTION TROP TARDIVE"
        )

        late_transaction = make_transaction(
            "C0006",
            -300,
        )

        publish_transactions(
            producer,
            [late_transaction],
        )

        wait_for_spark(
            "Transaction trop tardive rejetee. "
            "Aucune nouvelle alerte. "
            "Verifier la metrique watermark."
        )

        # ----------------------------------------------------
        # T9 : EXPIRATION DE L'ETAT
        # ----------------------------------------------------

        print_test(
            "T9 - EXPIRATION DE L'ETAT"
        )

        # Avancer le temps evenementiel avec
        # une nouvelle carte independante.

        advance_time = max(
            datetime.now(timezone.utc),
            REFERENCE_TIME + timedelta(
                seconds=300
            ),
        )

        advance_transaction = create_transaction(
            event_time=advance_time,
        )

        advance_transaction["carte_id"] = "C0500"

        print(
            "Nouvel Event Time :",
            advance_time,
        )

        print(
            "Watermark attendu :",
            advance_time - timedelta(
                seconds=120
            ),
        )

        publish_transactions(
            producer,
            [advance_transaction],
        )

        wait_for_spark(
            "Aucune nouvelle alerte. "
            "Attendre la progression du watermark "
            "et verifier la suppression des anciens etats."
        )

        # ----------------------------------------------------
        # BILAN
        # ----------------------------------------------------

        print_test(
            "BILAN DES TESTS AVANCES"
        )

        print("Messages Kafka publies : 22")
        print("Alertes supplementaires attendues : 1")
        print("Transactions tardives injectees : 1")
        print("Anciens etats a supprimer : 5")

        print(
            "Scenarios termines avec "
            "validation manuelle."
        )

    finally:

        producer.flush(
            DELIVERY_TIMEOUT
        )


if __name__ == "__main__":

    main()