import json
import uuid

from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

from producer.settings import KAFKA_BOOTSTRAP_SERVERS


# ============================================================
# CONFIGURATION
# ============================================================

TEST_TOPIC = "transactions-fraud-test"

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

def publish_transactions(producer, transactions):

    delivered = []
    errors = []

    def delivery_report(error, message):

        if error is not None:

            errors.append(str(error))

            print(
                "ERREUR KAFKA :",
                error,
                flush=True,
            )

            return

        delivered.append(message.offset())

        print(
            f"Kafka OK | "
            f"Partition : {message.partition()} | "
            f"Offset : {message.offset()}",
            flush=True,
        )

    for transaction in transactions:

        producer.produce(
            topic=TEST_TOPIC,
            key=transaction["carte_id"].encode("utf-8"),
            value=json.dumps(
                transaction,
                ensure_ascii=False,
            ).encode("utf-8"),
            on_delivery=delivery_report,
        )

        producer.poll(0)

        print(
            "Transaction :",
            transaction["tx_id"],
        )

        print(
            "Event time :",
            transaction["ts"],
        )

    remaining = producer.flush(DELIVERY_TIMEOUT)

    if remaining != 0:

        raise RuntimeError(
            f"{remaining} messages non confirmes"
        )

    if errors:

        raise RuntimeError(
            f"Erreurs Kafka : {errors}"
        )

    if len(delivered) != len(transactions):

        raise RuntimeError(
            "Nombre de confirmations incorrect"
        )

    print(
        f"\nMessages confirmes : "
        f"{len(delivered)}/{len(transactions)}"
    )


# ============================================================
# VALIDATION MANUELLE
# ============================================================

def wait_for_spark(expected):

    print()
    print("RESULTAT ATTENDU :")
    print(expected)
    print()

    answer = input(
        "Verifier le terminal Spark puis saisir OK : "
    )

    if answer.strip().upper() != "OK":

        raise RuntimeError(
            "Test interrompu par l'utilisateur"
        )


def print_test(title):

    print()
    print("=" * 70)
    print(title)
    print("=" * 70)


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

    reference_time = datetime.now(timezone.utc)

    transactions = [
        create_transaction(
            reference_time - timedelta(seconds=30)
            + timedelta(seconds=5 * index)
        )
        for index in range(7)
    ]

    print_test(
        "PAYTANJA - TEST FRAUDE STREAMING"
    )

    print("Topic :", TEST_TOPIC)
    print("Carte :", CARD_ID)
    print("Reference UTC :", reference_time)
    print("Transactions uniques prevues : 7")
    print("Messages Kafka prevus : 8")

    try:

        # ----------------------------------------------------
        # T1 : CINQ TRANSACTIONS
        # ----------------------------------------------------

        print_test(
            "T1 - CINQ TRANSACTIONS NORMALES"
        )

        publish_transactions(
            producer,
            transactions[:5],
        )

        wait_for_spark(
            "5 transactions recues, aucune alerte."
        )

        # ----------------------------------------------------
        # T2 : SIXIEME TRANSACTION
        # ----------------------------------------------------

        print_test(
            "T2 - SIXIEME TRANSACTION"
        )

        publish_transactions(
            producer,
            [transactions[5]],
        )

        print(
            "TX_ID attendu dans l'alerte :",
            transactions[5]["tx_id"],
        )

        wait_for_spark(
            "1 nouvelle alerte rafale, compteur = 6."
        )

        # ----------------------------------------------------
        # T3 : SEPTIEME TRANSACTION
        # ----------------------------------------------------

        print_test(
            "T3 - SEPTIEME TRANSACTION"
        )

        publish_transactions(
            producer,
            [transactions[6]],
        )

        print(
            "TX_ID attendu dans l'alerte :",
            transactions[6]["tx_id"],
        )

        wait_for_spark(
            "1 nouvelle alerte rafale, compteur = 7."
        )

        # ----------------------------------------------------
        # T4 : DOUBLON
        # ----------------------------------------------------

        print_test(
            "T4 - DOUBLON DE LA SEPTIEME TRANSACTION"
        )

        publish_transactions(
            producer,
            [transactions[6]],
        )

        wait_for_spark(
            "Aucune nouvelle alerte."
        )

        # ----------------------------------------------------
        # BILAN
        # ----------------------------------------------------

        print_test(
            "BILAN DES TESTS T1 A T4"
        )

        print("Messages Kafka publies : 8")
        print("Transactions uniques : 7")
        print("Doublons injectes : 1")
        print("Alertes attendues : 2")

        print(
            "Scenarios termines avec validation manuelle."
        )

    finally:

        producer.flush(DELIVERY_TIMEOUT)


if __name__ == "__main__":

    main()