
import uuid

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
# CONFIGURATION DU TEST
# ============================================================

ORIGINAL_TX_ID = "6c54d2f0-434d-4da2-9065-97108e2b055c"

ORIGINAL_EVENT_TIME = datetime.fromisoformat(
    "2026-12-10T19:35:21.397+00:00"
)

EXPECTED_WATERMARK = datetime.fromisoformat(
    "2026-12-10T19:33:21.397+00:00"
)


# ============================================================
# TEST DE RESTAURATION DU STATE STORE
# ============================================================

def main():

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })

    # Reconstruction de la transaction B deja traitee
    transaction_b = create_transaction(
        event_time=ORIGINAL_EVENT_TIME,
        tx_id=ORIGINAL_TX_ID,
    )

    # Creation d'une nouvelle transaction E
    transaction_e = create_transaction(
        event_time=ORIGINAL_EVENT_TIME + timedelta(seconds=10),
        tx_id=str(uuid.uuid4()),
    )

    print("=" * 60)
    print("PAYTANJA - TEST RESTAURATION DU STATE STORE")
    print("=" * 60)

    print("Topic :", TEST_TOPIC)

    print(
        "Watermark avant le test :",
        EXPECTED_WATERMARK.isoformat()
    )

    print("Transaction B :", ORIGINAL_TX_ID)

    print(
        "Event Time B :",
        ORIGINAL_EVENT_TIME.isoformat()
    )

    try:

        # ----------------------------------------------------
        # ETAPE 1 : DOUBLON APRES REDEMARRAGE
        # ----------------------------------------------------

        print("\nETAPE 1 : DOUBLON APRES REDEMARRAGE")

        publish(
            producer,
            "B bis",
            transaction_b
        )

        wait_for_spark(
            "Verifier que Spark rejette B bis avec "
            "numDroppedDuplicateRows = 1 et "
            "numRowsDroppedByWatermark = 0."
        )

        # ----------------------------------------------------
        # ETAPE 2 : NOUVELLE TRANSACTION
        # ----------------------------------------------------

        print("\nETAPE 2 : NOUVELLE TRANSACTION")

        publish(
            producer,
            "E",
            transaction_e
        )

        wait_for_spark(
            "Verifier que E est acceptee par Spark "
            "et qu'aucun doublon ni retard n'est detecte."
        )

        # ----------------------------------------------------
        # BILAN ATTENDU
        # ----------------------------------------------------

        print("\n" + "=" * 60)
        print("BILAN DU TEST DE RESTAURATION")
        print("=" * 60)

        print("Messages publies : 2")
        print("Transactions attendues en sortie : 1")
        print("Doublons attendus : 1")
        print("Evenements tardifs attendus : 0")

        print("\nIdentifiant attendu en sortie :")
        print(transaction_e["tx_id"])

        print("\nIdentifiant duplique a rejeter :")
        print(transaction_b["tx_id"])

        print("\nSCENARIO DE PUBLICATION TERMINE.")
        print("Validation finale a partir des logs Spark.")

        print("=" * 60)

    finally:

        producer.flush(DELIVERY_TIMEOUT)


if __name__ == "__main__":
    main()
