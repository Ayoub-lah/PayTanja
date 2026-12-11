
import json
import uuid

from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from producer.settings import KAFKA_BOOTSTRAP_SERVERS


# ============================================================
# CONFIGURATION
# ============================================================

TEST_TOPIC = "transactions-test"

CARD_ID = "C0001"

DELIVERY_TIMEOUT = 30


# ============================================================
# CREATION DES TRANSACTIONS
# ============================================================

def create_transaction(event_time, tx_id=None):

    return {
        "tx_id": tx_id or str(uuid.uuid4()),
        "carte_id": CARD_ID,
        "ville": "Tanger",
        "montant": 250.00,
        "ts": event_time.isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z"),
        "latitude": 35.7595,
        "longitude": -5.8340,
        "commercant_id": "M0001",
        "devise": "MAD",
        "fraude_injectee": False,
        "type_fraude": None,
    }


# ============================================================
# PUBLICATION KAFKA
# ============================================================

def publish(producer, label, transaction):

    delivery_results = []

    def delivery_report(error, message):

        delivery_results.append(error)

        if error is not None:

            print(
                f"[ERREUR] {label} : {error}"
            )

        else:

            print(
                f"[KAFKA OK] {label} | "
                f"partition={message.partition()} | "
                f"offset={message.offset()}"
            )

    producer.produce(
        topic=TEST_TOPIC,
        key=transaction["carte_id"].encode("utf-8"),
        value=json.dumps(
            transaction,
            ensure_ascii=False
        ).encode("utf-8"),
        on_delivery=delivery_report,
    )

    remaining = producer.flush(DELIVERY_TIMEOUT)

    if (
        remaining != 0
        or not delivery_results
        or delivery_results[0] is not None
    ):
        raise RuntimeError(
            f"Echec de publication : {label}"
        )

    print("Transaction :", label)
    print("tx_id       :", transaction["tx_id"])
    print("Event Time  :", transaction["ts"])
    print("-" * 60)


# ============================================================
# SYNCHRONISATION MANUELLE AVEC SPARK
# ============================================================

def wait_for_spark(message):

    print("\nVERIFICATION DANS LE TERMINAL SPARK")
    print(message)

    answer = input(
        "Saisir OK pour continuer : "
    ).strip().upper()

    if answer != "OK":

        raise RuntimeError(
            "Test interrompu par l'utilisateur."
        )


# ============================================================
# SCENARIO DE TEST
# ============================================================

def main():

    producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })

    reference_time = datetime.now(timezone.utc)

    time_a = reference_time - timedelta(seconds=60)

    time_b = reference_time

    time_c = time_b - timedelta(seconds=30)

    time_d = time_b - timedelta(minutes=5)

    transaction_a = create_transaction(time_a)

    transaction_b = create_transaction(time_b)

    transaction_c = create_transaction(time_c)

    transaction_d = create_transaction(time_d)

    expected_watermark = time_b - timedelta(minutes=2)

    print("=" * 60)
    print("PAYTANJA - TEST WATERMARK ET DEDUPLICATION")
    print("=" * 60)

    print("Topic :", TEST_TOPIC)

    print(
        "Watermark final attendu :",
        expected_watermark.isoformat(
            timespec="milliseconds"
        )
    )

    try:

        # ----------------------------------------------------
        # ETAPE A : TRANSACTION NORMALE
        # ----------------------------------------------------

        print("\nETAPE A : TRANSACTION NORMALE")

        publish(
            producer,
            "A",
            transaction_a
        )

        wait_for_spark(
            "Verifier que A est acceptee par Spark."
        )

        # ----------------------------------------------------
        # ETAPE A BIS : DOUBLON EXACT
        # ----------------------------------------------------

        print("\nETAPE A BIS : DOUBLON")

        publish(
            producer,
            "A bis",
            transaction_a
        )

        wait_for_spark(
            "Verifier que numDroppedDuplicateRows = 1 "
            "et que A bis ne figure pas dans la sortie."
        )

        # ----------------------------------------------------
        # ETAPE B : AVANCEMENT DU WATERMARK
        # ----------------------------------------------------

        print("\nETAPE B : AVANCEMENT DU WATERMARK")

        publish(
            producer,
            "B",
            transaction_b
        )

        wait_for_spark(
            "Verifier que B est acceptee et attendre "
            "que le Watermark atteigne la valeur "
            "finale attendue affichee au debut du test."
        )

        # ----------------------------------------------------
        # ETAPE C : RETARD TOLERE
        # ----------------------------------------------------

        print("\nETAPE C : RETARD DE 30 SECONDES")

        publish(
            producer,
            "C",
            transaction_c
        )

        wait_for_spark(
            "Verifier que C est acceptee par Spark."
        )

        # ----------------------------------------------------
        # ETAPE D : EVENEMENT TROP TARDIF
        # ----------------------------------------------------

        print("\nETAPE D : RETARD DE 5 MINUTES")

        publish(
            producer,
            "D",
            transaction_d
        )

        wait_for_spark(
            "Verifier que numRowsDroppedByWatermark = 1 "
            "et que D ne figure pas dans la sortie."
        )

        # ----------------------------------------------------
        # BILAN
        # ----------------------------------------------------

        print("\n" + "=" * 60)
        print("BILAN DU SCENARIO")
        print("=" * 60)

        print("Messages publies : 5")
        print("Identifiants uniques publies : 4")
        print("Transactions attendues en sortie : 3")
        print("Doublons attendus : 1")
        print("Evenements tardifs attendus : 1")

        print("\nIdentifiants attendus en sortie :")

        for label, transaction in [
            ("A", transaction_a),
            ("B", transaction_b),
            ("C", transaction_c),
        ]:

            print(
                f"{label} : {transaction['tx_id']}"
            )

        print("\nIdentifiant tardif a rejeter :")
        print(transaction_d["tx_id"])

        print("\nSCENARIO DE PUBLICATION TERMINE.")
        print("Validation finale a partir des logs Spark.")

        print("=" * 60)

    finally:

        producer.flush(DELIVERY_TIMEOUT)


if __name__ == "__main__":
    main()
