
import json
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition, KafkaError

from producer.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
)


EXPECTED_TOTAL = 1000
REFERENCE_FILE = Path("data/expected_tx_ids.json")


def main():

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "paytanja-verification",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "enable.partition.eof": True,
    })

    tx_ids = Counter()

    total = 0
    invalid = 0
    completed = set()
    end_offsets = {}
    assignments = []

    try:

        metadata = consumer.list_topics(
            KAFKA_TOPIC,
            timeout=15
        )

        topic = metadata.topics[KAFKA_TOPIC]

        if topic.error is not None:
            raise RuntimeError(str(topic.error))

        print("=" * 60)
        print("VERIFICATION DES TRANSACTIONS KAFKA")
        print("=" * 60)

        # Recuperation des offsets de chaque partition

        for partition in sorted(topic.partitions):

            tp = TopicPartition(
                KAFKA_TOPIC,
                partition
            )

            low, high = consumer.get_watermark_offsets(
                tp,
                timeout=10
            )

            end_offsets[partition] = high

            print(
                f"Partition {partition} : "
                f"debut={low}, fin={high}"
            )

            if low >= high:
                completed.add(partition)

            else:
                assignments.append(
                    TopicPartition(
                        KAFKA_TOPIC,
                        partition,
                        low
                    )
                )

        if assignments:
            consumer.assign(assignments)

        last_progress = time.monotonic()

        # Lecture des messages Kafka

        while len(completed) < len(end_offsets):

            if time.monotonic() - last_progress > 30:
                raise TimeoutError(
                    "Lecture incomplete apres 30 secondes "
                    "sans progression."
                )

            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():

                if msg.error().code() == KafkaError._PARTITION_EOF:

                    partition = msg.partition()

                    if (
                        partition not in completed
                        and msg.offset() >= end_offsets[partition]
                    ):
                        completed.add(partition)
                        last_progress = time.monotonic()

                    continue

                raise RuntimeError(str(msg.error()))

            partition = msg.partition()

            if partition in completed:
                continue

            if msg.offset() >= end_offsets[partition]:
                completed.add(partition)
                last_progress = time.monotonic()
                continue

            last_progress = time.monotonic()

            total += 1

            # Validation du contenu du message

            try:

                if msg.value() is None:
                    raise ValueError("Message vide")

                transaction = json.loads(
                    msg.value().decode("utf-8")
                )

                if not isinstance(transaction, dict):
                    raise ValueError("Transaction invalide")

                tx_id = transaction["tx_id"]

                if not isinstance(tx_id, str) or not tx_id.strip():
                    raise ValueError("tx_id invalide")

                tx_ids[tx_id] += 1

            except (ValueError, KeyError, TypeError):
                invalid += 1

            if msg.offset() + 1 >= end_offsets[partition]:
                completed.add(partition)

        # Detection des doublons

        duplicates = {
            tx_id: count
            for tx_id, count in tx_ids.items()
            if count > 1
        }

        duplicate_messages = sum(
            count - 1
            for count in duplicates.values()
        )

        duplicate_rate = (
            duplicate_messages / total * 100
            if total > 0 else 0
        )

        # Bilan general

        print("\n" + "=" * 60)
        print("BILAN DE VERIFICATION")
        print("=" * 60)

        print(f"Messages lus : {total}")
        print(f"Transactions uniques : {len(tx_ids)}")
        print(f"Messages invalides : {invalid}")
        print(f"Identifiants dupliques : {len(duplicates)}")
        print(f"Messages en double : {duplicate_messages}")
        print(f"Taux de doublons : {duplicate_rate:.2f} %")
        print(f"Partitions analysees : {len(completed)}")

        if duplicates:

            print("\nExemples de doublons :")

            for tx_id, count in list(duplicates.items())[:10]:
                print(f"{tx_id} : {count} occurrences")

        else:

            print("\nAucun doublon detecte.")

        print("=" * 60)

        # Verification de l'absence de pertes

        if REFERENCE_FILE.exists():

            reference_ids = json.loads(
                REFERENCE_FILE.read_text(encoding="utf-8")
            )

            if not isinstance(reference_ids, list):
                raise ValueError(
                    "Le fichier de reference doit contenir une liste."
                )

            if any(
                not isinstance(tx_id, str) or not tx_id.strip()
                for tx_id in reference_ids
            ):
                raise ValueError(
                    "Identifiants invalides dans le fichier de reference."
                )

            expected = set(reference_ids)

            if (
                len(reference_ids) != EXPECTED_TOTAL
                or len(expected) != EXPECTED_TOTAL
            ):
                raise ValueError(
                    f"Le fichier de reference doit contenir "
                    f"{EXPECTED_TOTAL} identifiants uniques."
                )

            received = set(tx_ids)

            missing = expected - received

            found = expected & received

            test_duplicates = sum(
                tx_ids[tx_id] - 1
                for tx_id in found
            )

            recovery_rate = (
                len(found) / len(expected) * 100
            )

            print("\n" + "=" * 60)
            print("VERIFICATION DE L'ABSENCE DE PERTES")
            print("=" * 60)

            print(f"Transactions attendues : {len(expected)}")
            print(f"Transactions retrouvees : {len(found)}")
            print(f"Transactions manquantes : {len(missing)}")
            print(f"Doublons du test : {test_duplicates}")
            print(f"Taux de recuperation : {recovery_rate:.2f} %")

            if missing:

                print("\nExemples de transactions manquantes :")

                for tx_id in sorted(missing)[:10]:
                    print(tx_id)

            if (
                len(expected) == EXPECTED_TOTAL
                and not missing
                and test_duplicates == 0
            ):

                print("\nTEST ABSENCE DE PERTES ET DOUBLONS : OK")
                exit_code = 0

            else:

                print("\nTEST ABSENCE DE PERTES ET DOUBLONS : ECHEC")
                exit_code = 1

            print("=" * 60)

            if invalid > 0 or duplicate_messages > 0:
                exit_code = 1

            return exit_code

        else:

            print("\n[INFO] Fichier de reference absent.")
            print("[INFO] Verification de l'absence de pertes non executee.")
            print("[INFO] Lancez python -m tests.test_no_loss")

            return 1

    finally:

        consumer.close()


if __name__ == "__main__":
    raise SystemExit(main())
