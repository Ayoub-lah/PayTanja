
import argparse
import json
import time
from collections import Counter
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition, KafkaError

from producer.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
)


DEFAULT_EXPECTED_TOTAL = 1000

DEFAULT_REFERENCE_FILE = Path(
    "data/expected_tx_ids.json"
)

READ_TIMEOUT_SECONDS = 30


# ============================================================
# GESTION DES ARGUMENTS
# ============================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Verification des transactions Kafka PayTanja"
    )

    parser.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_REFERENCE_FILE,
        help="Chemin du fichier contenant les tx_id attendus"
    )

    parser.add_argument(
        "--expected-total",
        type=int,
        default=DEFAULT_EXPECTED_TOTAL,
        help="Nombre de transactions attendues"
    )

    args = parser.parse_args()

    if args.expected_total <= 0:
        parser.error(
            "--expected-total doit etre strictement positif"
        )

    if not args.manifest.is_file():
        parser.error(
            f"Manifeste introuvable : {args.manifest}"
        )

    return args


# ============================================================
# CHARGEMENT ET VALIDATION DU MANIFESTE
# ============================================================

def load_reference_ids(reference_file, expected_total):

    reference_ids = json.loads(
        reference_file.read_text(encoding="utf-8")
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
        len(reference_ids) != expected_total
        or len(expected) != expected_total
    ):
        raise ValueError(
            f"Le fichier de reference doit contenir "
            f"{expected_total} identifiants uniques."
        )

    return expected


# ============================================================
# PROGRAMME PRINCIPAL
# ============================================================

def main():

    args = parse_args()

    reference_file = args.manifest
    expected_total = args.expected_total

    print("=" * 60)
    print("PAYTANJA - VERIFICATION KAFKA")
    print("=" * 60)

    print("Manifeste utilise :", reference_file)
    print("Nombre attendu :", expected_total)

    # Validation du manifeste avant connexion a Kafka

    expected = load_reference_ids(
        reference_file,
        expected_total
    )

    # Initialisation du consommateur Kafka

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

        # ====================================================
        # RECUPERATION DES METADONNEES KAFKA
        # ====================================================

        metadata = consumer.list_topics(
            KAFKA_TOPIC,
            timeout=15
        )

        if KAFKA_TOPIC not in metadata.topics:
            raise RuntimeError(
                f"Topic Kafka introuvable : {KAFKA_TOPIC}"
            )

        topic = metadata.topics[KAFKA_TOPIC]

        if topic.error is not None:
            raise RuntimeError(str(topic.error))

        if not topic.partitions:
            raise RuntimeError(
                "Aucune partition Kafka disponible."
            )

        print("\n" + "=" * 60)
        print("VERIFICATION DES TRANSACTIONS KAFKA")
        print("=" * 60)

        # ====================================================
        # RECUPERATION DES OFFSETS DES PARTITIONS
        # ====================================================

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

        # ====================================================
        # LECTURE DES MESSAGES KAFKA
        # ====================================================

        while len(completed) < len(end_offsets):

            if (
                time.monotonic() - last_progress
                > READ_TIMEOUT_SECONDS
            ):
                raise TimeoutError(
                    f"Lecture incomplete apres "
                    f"{READ_TIMEOUT_SECONDS} secondes "
                    f"sans progression."
                )

            msg = consumer.poll(1.0)

            if msg is None:
                continue

            # Gestion des erreurs Kafka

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

            # Ignorer les partitions deja analysees

            if partition in completed:
                continue

            # Respecter les offsets de fin captures au debut

            if msg.offset() >= end_offsets[partition]:

                completed.add(partition)
                last_progress = time.monotonic()

                continue

            last_progress = time.monotonic()

            total += 1

            # =================================================
            # VALIDATION DU CONTENU DU MESSAGE
            # =================================================

            try:

                if msg.value() is None:
                    raise ValueError("Message vide")

                transaction = json.loads(
                    msg.value().decode("utf-8")
                )

                if not isinstance(transaction, dict):
                    raise ValueError("Transaction invalide")

                tx_id = transaction["tx_id"]

                if (
                    not isinstance(tx_id, str)
                    or not tx_id.strip()
                ):
                    raise ValueError("tx_id invalide")

                tx_ids[tx_id] += 1

            except (ValueError, KeyError, TypeError):

                invalid += 1

            # Verification de la fin de partition

            if msg.offset() + 1 >= end_offsets[partition]:
                completed.add(partition)

        # ====================================================
        # DETECTION DES DOUBLONS
        # ====================================================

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

        # ====================================================
        # BILAN GENERAL
        # ====================================================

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

                print(
                    f"{tx_id} : {count} occurrences"
                )

        else:

            print("\nAucun doublon detecte.")

        print("=" * 60)

        # ====================================================
        # VERIFICATION DE L'ABSENCE DE PERTES
        # ====================================================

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

        print(f"Manifeste : {reference_file}")
        print(f"Transactions attendues : {len(expected)}")
        print(f"Transactions retrouvees : {len(found)}")
        print(f"Transactions manquantes : {len(missing)}")
        print(f"Doublons du test : {test_duplicates}")
        print(f"Taux de recuperation : {recovery_rate:.2f} %")

        if missing:

            print("\nExemples de transactions manquantes :")

            for tx_id in sorted(missing)[:10]:
                print(tx_id)

        # ====================================================
        # RESULTAT FINAL
        # ====================================================

        success = (
            len(expected) == expected_total
            and not missing
            and test_duplicates == 0
            and invalid == 0
            and duplicate_messages == 0
            and len(completed) == len(end_offsets)
        )

        if success:

            print(
                "\nTEST ABSENCE DE PERTES ET DOUBLONS : OK"
            )

            exit_code = 0

        else:

            print(
                "\nTEST ABSENCE DE PERTES ET DOUBLONS : ECHEC"
            )

            exit_code = 1

        print("=" * 60)

        return exit_code

    finally:

        consumer.close()


# ============================================================
# POINT D'ENTREE
# ============================================================

if __name__ == "__main__":

    try:

        raise SystemExit(main())

    except KeyboardInterrupt:

        print("\n[INFO] Verification interrompue.")

        raise SystemExit(130)

    except Exception as error:

        print(f"\n[ERREUR] {error}")

        raise SystemExit(1)
