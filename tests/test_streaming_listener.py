
from datetime import datetime, timedelta

from confluent_kafka import Producer

from producer.settings import KAFKA_BOOTSTRAP_SERVERS

from tests.test_watermark import (
    TEST_TOPIC,
    DELIVERY_TIMEOUT,
    create_transaction,
    publish,
    wait_for_spark,
)


# ============================================================
# CONFIGURATION
# ============================================================

REFERENCE_TIME = datetime.fromisoformat(
    "2026-12-10T19:35:41.397+00:00"
)

WATERMARK_DELAY = timedelta(minutes=2)

EXPECTED_WATERMARK = (
    REFERENCE_TIME - WATERMARK_DELAY
)


# ============================================================
# TEST DU STREAMING QUERY LISTENER
# ============================================================

def main():

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })

    # Transaction normale.
    transaction_f = create_transaction(
        event_time=REFERENCE_TIME
    )

    # Transaction en retard de 30 secondes.
    transaction_g = create_transaction(
        event_time=REFERENCE_TIME - timedelta(seconds=30)
    )

    # Transaction en retard de 5 minutes.
    transaction_h = create_transaction(
        event_time=REFERENCE_TIME - timedelta(minutes=5)
    )

    print("=" * 60)
    print("PAYTANJA - TEST STREAMING QUERY LISTENER")
    print("=" * 60)

    print("Topic :", TEST_TOPIC)

    print(
        "Watermark attendu :",
        EXPECTED_WATERMARK.isoformat()
    )

    try:

        # ----------------------------------------------------
        # ETAPE 1 : TRANSACTION NORMALE
        # ----------------------------------------------------

        print("\nETAPE 1 : TRANSACTION F")

        publish(
            producer,
            "F",
            transaction_f
        )

        wait_for_spark(
            "Verifier que F est acceptee, "
            "que le listener affiche ses metriques "
            "et attendre le watermark attendu."
        )

        # ----------------------------------------------------
        # ETAPE 2 : DOUBLON
        # ----------------------------------------------------

        print("\nETAPE 2 : DOUBLON F BIS")

        publish(
            producer,
            "F bis",
            transaction_f
        )

        wait_for_spark(
            "Verifier : 0 transaction en sortie, "
            "1 doublon rejete et 0 rejet par le watermark."
        )

        # ----------------------------------------------------
        # ETAPE 3 : RETARD ACCEPTABLE
        # ----------------------------------------------------

        print("\nETAPE 3 : TRANSACTION G")

        publish(
            producer,
            "G",
            transaction_g
        )

        wait_for_spark(
            "Verifier : 1 transaction en sortie, "
            "0 doublon et 0 rejet par le watermark."
        )

        # ----------------------------------------------------
        # ETAPE 4 : EVENEMENT TROP TARDIF
        # ----------------------------------------------------

        print("\nETAPE 4 : TRANSACTION H")

        publish(
            producer,
            "H",
            transaction_h
        )

        wait_for_spark(
            "Verifier : 0 transaction en sortie, "
            "0 doublon et 1 rejet par le watermark."
        )

        # ----------------------------------------------------
        # BILAN ATTENDU
        # ----------------------------------------------------

        print("\n" + "=" * 60)
        print("BILAN DU TEST STREAMING QUERY LISTENER")
        print("=" * 60)

        print("Messages publies : 4")
        print("Identifiants uniques : 3")
        print("Transactions attendues en sortie : 2")
        print("Doublons attendus : 1")
        print("Evenements tardifs attendus : 1")

        print("\nIdentifiants attendus en sortie :")

        print("F :", transaction_f["tx_id"])
        print("G :", transaction_g["tx_id"])

        print("\nIdentifiant tardif a rejeter :")

        print("H :", transaction_h["tx_id"])

        print("\nSCENARIO DE PUBLICATION TERMINE.")
        print("Validation finale a partir des logs Spark.")

        print("=" * 60)

    finally:

        producer.flush(DELIVERY_TIMEOUT)


if __name__ == "__main__":
    main()
