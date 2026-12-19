import argparse
import json
import math
import time
import uuid

from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from confluent_kafka import (
    Consumer,
    KafkaError,
    TopicPartition,
)

from producer.settings import (
    KAFKA_BOOTSTRAP_SERVERS,
)


# ============================================================
# CONFIGURATION
# ============================================================

DEFAULT_TOPIC = "alertes-test"

DEFAULT_MANIFEST = (
    "tests/fixtures/expected_fraud_alerts.json"
)

POLL_TIMEOUT = 1.0

NO_PROGRESS_TIMEOUT = 30

EXPECTED_PARTITIONS = 6

REQUIRED_FIELDS = {
    "alerte_id",
    "tx_id",
    "carte_id",
    "regle",
    "score",
    "montant",
    "ville",
    "ts",
    "detected_at",
    "nb_transactions_60s",
    "moyenne_historique",
    "latence_ms",
}

VALID_RULES = {
    "rafale",
    "montant_anormal",
}

VALID_CITIES = {
    "Tanger",
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Fès",
    "Agadir",
}


# ============================================================
# ARGUMENTS
# ============================================================

def parse_arguments():

    parser = argparse.ArgumentParser(
        description=(
            "Verification automatique "
            "des alertes Kafka PayTanja"
        )
    )

    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
    )

    parser.add_argument(
        "--manifest",
        default=DEFAULT_MANIFEST,
    )

    parser.add_argument(
        "--expected-total",
        type=int,
        default=3,
    )

    return parser.parse_args()


# ============================================================
# CHARGEMENT DU MANIFESTE
# ============================================================

def load_manifest(path, expected_total):

    manifest_path = Path(path)

    with manifest_path.open(
        "r",
        encoding="utf-8",
    ) as file:

        records = json.load(file)

    if not isinstance(records, list):

        raise ValueError(
            "Le manifeste doit etre une liste"
        )

    if not records:

        raise ValueError(
            "Le manifeste est vide"
        )

    if len(records) != expected_total:

        raise ValueError(
            "Nombre d'alertes incorrect "
            "dans le manifeste"
        )

    expected = {}

    for record in records:

        if not isinstance(record, dict):

            raise ValueError(
                "Entree de manifeste invalide"
            )

        alert_id = record.get("alerte_id")

        if not isinstance(alert_id, str) or not alert_id:

            raise ValueError(
                "alerte_id manquant ou invalide"
            )

        if alert_id in expected:

            raise ValueError(
                f"Doublon dans le manifeste : {alert_id}"
            )

        expected[alert_id] = record

    return expected


# ============================================================
# VALIDATION DES TYPES
# ============================================================

def is_number(value):

    return (
        type(value) in (int, float)
        and math.isfinite(value)
    )


def parse_utc_timestamp(value):

    if not isinstance(value, str):

        raise ValueError(
            "Timestamp non textuel"
        )

    timestamp = datetime.fromisoformat(
        value.replace("Z", "+00:00")
    )

    if timestamp.utcoffset() != timedelta(0):

        raise ValueError(
            "Timestamp non UTC"
        )

    return timestamp


# ============================================================
# VALIDATION D'UNE ALERTE
# ============================================================

def validate_alert(key, alert):

    errors = []

    if not isinstance(alert, dict):

        return [
            "Le JSON doit etre un objet"
        ]

    if set(alert.keys()) != REQUIRED_FIELDS:

        missing = REQUIRED_FIELDS - set(alert.keys())

        extra = set(alert.keys()) - REQUIRED_FIELDS

        return [
            f"Schema incorrect : "
            f"manquants={missing}, "
            f"supplementaires={extra}"
        ]

    # --------------------------------------------------------
    # IDENTIFIANTS
    # --------------------------------------------------------

    tx_id = alert["tx_id"]

    for field in (
        "alerte_id",
        "tx_id",
        "carte_id",
        "regle",
        "ville",
    ):

        if (
            not isinstance(alert[field], str)
            or not alert[field].strip()
        ):

            errors.append(
                f"Champ invalide : {field}"
            )

    try:

        uuid.UUID(tx_id)

    except (ValueError, TypeError, AttributeError):

        errors.append(
            "tx_id non UUID"
        )

    if key != tx_id:

        errors.append(
            "Cle Kafka differente de tx_id"
        )

    rule = alert["regle"]

    if alert["alerte_id"] != f"{tx_id}:{rule}":

        errors.append(
            "alerte_id non deterministe"
        )

    if not isinstance(rule, str) or rule not in VALID_RULES:

        errors.append(
            "Regle inconnue"
        )

    # --------------------------------------------------------
    # CHAMPS METIER
    # --------------------------------------------------------

    score = alert["score"]

    if not is_number(score) or not 0 <= score <= 1:

        errors.append(
            "Score hors intervalle [0, 1]"
        )

    amount = alert["montant"]

    if not is_number(amount) or amount <= 0:

        errors.append(
            "Montant invalide"
        )

    city = alert["ville"]

    if not isinstance(city, str) or city not in VALID_CITIES:

        errors.append(
            "Ville invalide"
        )

    # --------------------------------------------------------
    # REGLE RAFALE
    # --------------------------------------------------------

    if rule == "rafale":

        count = alert["nb_transactions_60s"]

        if type(count) is not int or count <= 5:

            errors.append(
                "Compteur rafale invalide"
            )

        if alert["moyenne_historique"] is not None:

            errors.append(
                "Moyenne historique attendue a null"
            )

    # --------------------------------------------------------
    # REGLE MONTANT ANORMAL
    # --------------------------------------------------------

    if rule == "montant_anormal":

        mean = alert["moyenne_historique"]

        if not is_number(mean) or mean <= 0:

            errors.append(
                "Moyenne historique invalide"
            )

        elif is_number(amount) and amount <= 10 * mean:

            errors.append(
                "Seuil montant anormal non respecte"
            )

        if alert["nb_transactions_60s"] is not None:

            errors.append(
                "Compteur rafale attendu a null"
            )

    # --------------------------------------------------------
    # TIMESTAMPS ET LATENCE
    # --------------------------------------------------------

    try:

        event_time = parse_utc_timestamp(
            alert["ts"]
        )

        detected_at = parse_utc_timestamp(
            alert["detected_at"]
        )

        delta = detected_at - event_time

        expected_latency = (
            delta.days * 86400000
            + delta.seconds * 1000
            + delta.microseconds // 1000
        )

        latency = alert["latence_ms"]

        if type(latency) is not int:

            errors.append(
                "latence_ms doit etre un entier"
            )

        elif latency != expected_latency:

            errors.append(
                "Latence incoherente : "
                f"{latency} != {expected_latency}"
            )

    except (ValueError, TypeError, OverflowError) as error:

        errors.append(
            f"Timestamp invalide : {error}"
        )

    return errors


# ============================================================
# COMPARAISON AVEC LE MANIFESTE
# ============================================================

def compare_expected(alert, expected):

    errors = []

    for field, expected_value in expected.items():

        actual_value = alert.get(field)

        if actual_value != expected_value:

            errors.append(
                f"{field} : "
                f"attendu={expected_value!r}, "
                f"obtenu={actual_value!r}"
            )

    return errors


# ============================================================
# CAPTURE DES OFFSETS KAFKA
# ============================================================

def get_partition_snapshot(consumer, topic):

    metadata = consumer.list_topics(
        topic=topic,
        timeout=10,
    )

    topic_metadata = metadata.topics.get(topic)

    if topic_metadata is None:

        raise RuntimeError(
            f"Topic introuvable : {topic}"
        )

    if topic_metadata.error is not None:

        raise RuntimeError(
            str(topic_metadata.error)
        )

    partitions = sorted(
        topic_metadata.partitions.keys()
    )

    if len(partitions) != EXPECTED_PARTITIONS:

        raise RuntimeError(
            "Nombre de partitions incorrect : "
            f"{len(partitions)}"
        )

    snapshot = {}

    for partition in partitions:

        low, high = consumer.get_watermark_offsets(

            TopicPartition(
                topic,
                partition,
            ),

            timeout=10,

            cached=False,
        )

        snapshot[partition] = {
            "low": low,
            "high": high,
        }

    return snapshot


# ============================================================
# PROGRAMME DE VERIFICATION
# ============================================================

def verify(topic, expected):

    consumer = Consumer({

        "bootstrap.servers": (
            KAFKA_BOOTSTRAP_SERVERS
        ),

        "group.id": (
            f"paytanja-alert-verifier-{uuid.uuid4()}"
        ),

        "enable.auto.commit": False,

        "enable.partition.eof": True,

        "auto.offset.reset": "error",

        "allow.auto.create.topics": False,

    })

    counters = Counter()

    errors = []

    observed = {}

    publication_delays = []

    total_messages = 0

    try:

        snapshot = get_partition_snapshot(
            consumer,
            topic,
        )

        print("\nSNAPSHOT KAFKA")

        print("-" * 70)

        assignments = []

        remaining = set()

        for partition, bounds in snapshot.items():

            low = bounds["low"]

            high = bounds["high"]

            print(
                f"Partition {partition} | "
                f"low={low} | high={high}"
            )

            if low < high:

                assignments.append(

                    TopicPartition(
                        topic,
                        partition,
                        low,
                    )
                )

                remaining.add(partition)

        if assignments:

            consumer.assign(assignments)

        last_progress = time.monotonic()

        # ----------------------------------------------------
        # CONSOMMATION DU SNAPSHOT
        # ----------------------------------------------------

        while remaining:

            if (
                time.monotonic() - last_progress
                > NO_PROGRESS_TIMEOUT
            ):

                errors.append(
                    "Timeout : partitions non terminees "
                    f"{sorted(remaining)}"
                )

                break

            message = consumer.poll(
                POLL_TIMEOUT
            )

            if message is None:

                continue

            partition = message.partition()

            if message.error():

                if (
                    message.error().code()
                    == KafkaError._PARTITION_EOF
                ):

                    if (
                        partition in remaining
                        and message.offset()
                        >= snapshot[partition]["high"]
                    ):

                        remaining.discard(partition)

                        consumer.pause([
                            TopicPartition(
                                topic,
                                partition,
                            )
                        ])

                        last_progress = time.monotonic()

                    continue

                errors.append(
                    f"Erreur Kafka : {message.error()}"
                )

                break

            if partition not in remaining:

                continue

            high = snapshot[partition]["high"]

            if message.offset() >= high:

                remaining.discard(partition)

                consumer.pause([
                    TopicPartition(
                        topic,
                        partition,
                    )
                ])

                last_progress = time.monotonic()

                continue

            total_messages += 1

            last_progress = time.monotonic()

            location = (
                f"P{partition}/O{message.offset()}"
            )

            # ------------------------------------------------
            # DECODAGE DU MESSAGE
            # ------------------------------------------------

            try:

                key = message.key().decode("utf-8")

                alert = json.loads(
                    message.value().decode("utf-8")
                )

            except (
                UnicodeDecodeError,
                json.JSONDecodeError,
                AttributeError,
            ) as error:

                errors.append(
                    f"{location} : message invalide : {error}"
                )

            else:

                validation_errors = validate_alert(
                    key,
                    alert,
                )

                if validation_errors:

                    for error in validation_errors:

                        errors.append(
                            f"{location} : {error}"
                        )

                else:

                    alert_id = alert["alerte_id"]

                    counters[alert_id] += 1

                    observed[alert_id] = alert

                    print(
                        f"\nALERTE VALIDE | {location}"
                    )

                    print(
                        "ID :",
                        alert_id,
                    )

                    print(
                        "Carte :",
                        alert["carte_id"],
                    )

                    print(
                        "Regle :",
                        alert["regle"],
                    )

                    print(
                        "Compteur :",
                        alert["nb_transactions_60s"],
                    )

                    # ----------------------------------------
                    # COMPARAISON METIER
                    # ----------------------------------------

                    if alert_id in expected:

                        differences = compare_expected(
                            alert,
                            expected[alert_id],
                        )

                        for difference in differences:

                            errors.append(
                                f"{alert_id} : {difference}"
                            )

                    # ----------------------------------------
                    # HORODATAGE KAFKA
                    # ----------------------------------------

                    timestamp_type, kafka_timestamp = (
                        message.timestamp()
                    )

                    if (
                        timestamp_type == 1
                        and kafka_timestamp >= 0
                    ):

                        detected_at = parse_utc_timestamp(
                            alert["detected_at"]
                        )

                        detected_ms = round(
                            detected_at.timestamp() * 1000
                        )

                        delay = (
                            kafka_timestamp - detected_ms
                        )

                        publication_delays.append(delay)

                        print(
                            "Detection -> Kafka CreateTime :",
                            delay,
                            "ms",
                        )

            # ------------------------------------------------
            # FIN DE PARTITION
            # ------------------------------------------------

            if message.offset() + 1 >= high:

                remaining.discard(partition)

                consumer.pause([
                    TopicPartition(
                        topic,
                        partition,
                    )
                ])

        # ----------------------------------------------------
        # BILAN GLOBAL
        # ----------------------------------------------------

        expected_ids = set(expected)

        observed_ids = set(observed)

        missing = expected_ids - observed_ids

        unexpected = observed_ids - expected_ids

        duplicates = sum(

            count - 1

            for count in counters.values()

            if count > 1
        )

        if missing:

            errors.append(
                f"Alertes manquantes : {sorted(missing)}"
            )

        if unexpected:

            errors.append(
                f"Alertes inattendues : {sorted(unexpected)}"
            )

        if duplicates:

            errors.append(
                f"Doublons detectes : {duplicates}"
            )

        if total_messages != len(expected):

            errors.append(
                "Nombre total de messages incorrect"
            )

        print("\n" + "=" * 70)

        print("BILAN DE VERIFICATION DES ALERTES")

        print("=" * 70)

        print(
            "Topic :",
            topic,
        )

        print(
            "Partitions terminees :",
            len(snapshot) - len(remaining),
            "/",
            len(snapshot),
        )

        print(
            "Messages lus :",
            total_messages,
        )

        print(
            "Alertes attendues :",
            len(expected),
        )

        print(
            "Alertes uniques valides :",
            len(observed),
        )

        print(
            "Alertes attendues retrouvees :",
            len(expected_ids & observed_ids),
        )

        print(
            "Alertes manquantes :",
            len(missing),
        )

        print(
            "Alertes inattendues :",
            len(unexpected),
        )

        print(
            "Doublons :",
            duplicates,
        )

        print(
            "Erreurs :",
            len(errors),
        )

        if publication_delays:

            average = (
                sum(publication_delays)
                / len(publication_delays)
            )

            print(
                "Delai CreateTime moyen (ms) :",
                round(average, 2),
            )

            print(
                "Delai CreateTime min (ms) :",
                min(publication_delays),
            )

            print(
                "Delai CreateTime max (ms) :",
                max(publication_delays),
            )

        if errors:

            print("\nDETAIL DES ERREURS")

            for error in errors:

                print("-", error)

            print("\nRESULTAT : ECHEC")

            return 1

        print("\nRESULTAT : SUCCES")

        return 0

    finally:

        consumer.close()


# ============================================================
# POINT D'ENTREE
# ============================================================

def main():

    args = parse_arguments()

    try:

        expected = load_manifest(
            args.manifest,
            args.expected_total,
        )

        return verify(
            args.topic,
            expected,
        )

    except Exception as error:

        print(
            "\nERREUR DE VERIFICATION :",
            error,
        )

        return 1


if __name__ == "__main__":

    raise SystemExit(main())