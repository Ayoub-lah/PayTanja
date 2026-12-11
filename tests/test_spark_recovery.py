
import json
import time
from pathlib import Path

from producer.generator import TransactionGenerator
from producer.outbox import TransactionOutbox
from producer.kafka_producer import KafkaTransactionProducer


TOTAL_TRANSACTIONS = 500

REFERENCE_FILE = Path(
    "data/expected_spark_recovery_ids.json"
)

TIMEOUT_SECONDS = 180


def main():

    generator = TransactionGenerator()
    outbox = TransactionOutbox()
    kafka = None

    try:

        if outbox.count() != 0:
            raise RuntimeError(
                "L'Outbox doit etre vide avant le test."
            )

        if REFERENCE_FILE.exists():
            raise RuntimeError(
                "Un manifeste de test existe deja."
            )

        transactions = [
            generator.generate()
            for _ in range(TOTAL_TRANSACTIONS)
        ]

        expected_ids = [
            transaction["tx_id"]
            for transaction in transactions
        ]

        if len(set(expected_ids)) != TOTAL_TRANSACTIONS:
            raise RuntimeError(
                "Identifiants generes non uniques."
            )

        REFERENCE_FILE.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        REFERENCE_FILE.write_text(
            json.dumps(expected_ids, indent=2),
            encoding="utf-8"
        )

        kafka = KafkaTransactionProducer(outbox)

        print("=" * 60)
        print("PAYTANJA - TEST DE REPRISE SPARK")
        print("=" * 60)

        print(
            "Transactions attendues :",
            TOTAL_TRANSACTIONS
        )

        print("Manifeste :", REFERENCE_FILE)

        # Persistance locale avant publication Kafka

        for transaction in transactions:
            outbox.add(transaction)

        print(
            "Transactions persistees :",
            outbox.count()
        )

        start_time = time.monotonic()

        # Publication Kafka

        while outbox.count() > 0:

            if time.monotonic() - start_time > TIMEOUT_SECONDS:
                raise TimeoutError(
                    "Delai maximal de publication depasse."
                )

            kafka.send_pending()

            print(
                f"Confirmees={kafka.stats['ok']} | "
                f"Outbox={outbox.count()} | "
                f"Erreurs={kafka.stats['erreur']} | "
                f"Reconnexions={kafka.stats['reconnexions']}"
            )

            time.sleep(0.2)

        confirmed = kafka.stats["ok"]
        remaining = outbox.count()

        duration = time.monotonic() - start_time

        print("\n" + "=" * 60)
        print("RESULTATS DU TEST")
        print("=" * 60)

        print("Transactions attendues :", TOTAL_TRANSACTIONS)
        print("Transactions confirmees :", confirmed)
        print("Transactions restantes :", remaining)
        print("Erreurs Kafka :", kafka.stats["erreur"])
        print("Duree :", round(duration, 2), "secondes")

        if confirmed != TOTAL_TRANSACTIONS or remaining != 0:
            raise RuntimeError(
                "Le test de publication a echoue."
            )

        print("=" * 60)
        print("PUBLICATION DES 500 TRANSACTIONS : OK")
        print("=" * 60)

    finally:

        try:
            if kafka is not None:
                kafka.close()
        finally:
            outbox.close()


if __name__ == "__main__":
    main()
