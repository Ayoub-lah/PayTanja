
import time

from producer.generator import TransactionGenerator
from producer.kafka_producer import KafkaTransactionProducer
from producer.outbox import TransactionOutbox

from producer.settings import (
    TRANSACTIONS_PER_SECOND,
    KAFKA_TOPIC,
)


def main():

    generator = TransactionGenerator()
    outbox = TransactionOutbox()

    initial_pending = outbox.count()

    kafka = KafkaTransactionProducer(outbox)

    interval = 1 / TRANSACTIONS_PER_SECOND

    start_time = time.monotonic()
    next_send = start_time
    last_report = start_time
    last_confirmed = 0

    generated_count = 0
    fraud_count = 0

    print("=" * 60)
    print("PAYTANJA - PRODUCTEUR DE TRANSACTIONS")
    print("=" * 60)
    print(f"Topic : {KAFKA_TOPIC}")
    print(f"Debit cible : {TRANSACTIONS_PER_SECOND} tx/s")
    print(f"Transactions a recuperer : {initial_pending}")
    print("Persistance SQLite : ACTIVE")
    print("Appuyez sur Ctrl+C pour arreter.")
    print("=" * 60)

    try:

        while True:

            transaction = generator.generate()

            # Stockage SQLite avant publication Kafka.
            outbox.add(transaction)

            generated_count += 1

            if transaction["fraude_injectee"]:
                fraud_count += 1

            # Publication des transactions en attente.
            kafka.send_pending()

            now = time.monotonic()

            if now - last_report >= 5:

                elapsed = now - last_report
                confirmed = kafka.stats["ok"]

                rate = (
                    confirmed - last_confirmed
                ) / elapsed

                print(
                    f"[STATS] "
                    f"Generees={generated_count} | "
                    f"Tentatives={kafka.stats['envoyees']} | "
                    f"Confirmees={confirmed} | "
                    f"Outbox={outbox.count()} | "
                    f"Fraudes={fraud_count} | "
                    f"Erreurs={kafka.stats['erreur']} | "
                    f"Reconnexions={kafka.stats['reconnexions']} | "
                    f"Debit={rate:.2f} tx/s"
                )

                last_report = now
                last_confirmed = confirmed

            next_send += interval

            delay = next_send - time.monotonic()

            if delay > 0:
                time.sleep(delay)
            else:
                next_send = time.monotonic()

    except KeyboardInterrupt:

        print("\nArret du producteur...")

    finally:

        try:

            kafka.close()

        finally:

            remaining = outbox.count()

            duration = time.monotonic() - start_time

            confirmed = kafka.stats["ok"]

            average_rate = (
                confirmed / duration
                if duration > 0 else 0
            )

            expected = (
                initial_pending + generated_count
            )

            difference = (
                expected - confirmed - remaining
            )

            print("\n" + "=" * 60)
            print("BILAN FINAL PAYTANJA")
            print("=" * 60)

            print(f"Duree : {duration:.2f} secondes")
            print(f"Outbox initiale : {initial_pending}")
            print(f"Transactions generees : {generated_count}")
            print(f"Tentatives Kafka : {kafka.stats['envoyees']}")
            print(f"Transactions confirmees : {confirmed}")
            print(f"Erreurs de livraison : {kafka.stats['erreur']}")
            print(f"Reconnexions : {kafka.stats['reconnexions']}")
            print(f"Transactions conservees : {remaining}")
            print(f"Fraudes generees : {fraud_count}")
            print(f"Debit moyen : {average_rate:.2f} tx/s")

            print("-" * 60)
            print("VERIFICATION DE COHERENCE LOCALE")
            print(f"Transactions attendues : {expected}")
            print(f"Confirmees + conservees : {confirmed + remaining}")
            print(f"Ecart : {difference}")

            if difference == 0:
                print("Coherence locale : OK")
            else:
                print("Coherence locale : A VERIFIER")

            print("=" * 60)

            outbox.close()


if __name__ == "__main__":
    main()
