
import json
import time
from pathlib import Path

from producer.generator import TransactionGenerator
from producer.outbox import TransactionOutbox
from producer.kafka_producer import KafkaTransactionProducer


TOTAL_TRANSACTIONS = 1000
REFERENCE_FILE = Path("data/expected_tx_ids.json")


def main():

    generator = TransactionGenerator()
    outbox = TransactionOutbox()

    if outbox.count() != 0:
        outbox.close()
        raise RuntimeError("L'Outbox doit etre vide avant le test.")

    kafka = KafkaTransactionProducer(outbox)

    transactions = [
        generator.generate()
        for _ in range(TOTAL_TRANSACTIONS)
    ]

    expected_ids = [
        transaction["tx_id"]
        for transaction in transactions
    ]

    if len(set(expected_ids)) != TOTAL_TRANSACTIONS:
        raise RuntimeError("Identifiants generes non uniques.")

    REFERENCE_FILE.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    REFERENCE_FILE.write_text(
        json.dumps(expected_ids, indent=2),
        encoding="utf-8"
    )

    print("=" * 60)
    print("TEST CONTROLE : ABSENCE DE PERTES")
    print("=" * 60)

    print("Transactions attendues :", TOTAL_TRANSACTIONS)
    print("Fichier de reference :", REFERENCE_FILE)

    try:

        for transaction in transactions:
            outbox.add(transaction)

        print("Transactions persistees :", outbox.count())

        while outbox.count() > 0:

            kafka.send_pending()

            print(
                f"Confirmees={kafka.stats['ok']} | "
                f"Outbox={outbox.count()} | "
                f"Erreurs={kafka.stats['erreur']} | "
                f"Reconnexions={kafka.stats['reconnexions']}"
            )

            time.sleep(0.2)

        print("\nToutes les transactions sont confirmees.")

    except KeyboardInterrupt:

        print("\nTest interrompu.")

    finally:

        try:
            kafka.close()
        finally:
            print("Transactions confirmees :", kafka.stats["ok"])
            print("Transactions restantes :", outbox.count())
            outbox.close()


if __name__ == "__main__":
    main()
