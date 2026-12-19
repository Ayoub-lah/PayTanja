import argparse
import json
import uuid

from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer

from producer.settings import KAFKA_BOOTSTRAP_SERVERS

TEST_TOPIC = "transactions-fraud-test"

CARD_ID = "C0100"

DELIVERY_TIMEOUT_SECONDS = 30

SCENARIO_PATH = Path(
    "data/resilience/fraud_scenario.json"
)

BASE_MANIFEST_PATH = Path(
    "tests/fixtures/expected_fraud_alerts.json"
)

EXTENDED_MANIFEST_PATH = Path(
    "data/resilience/expected_alerts_after_crash.json"
)

def create_transaction(event_time):
    return {
        "tx_id": str(uuid.uuid4()),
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

def write_json(path, content):
    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    path.write_text(
        json.dumps(
            content,
            indent=2,
            ensure_ascii=False,
        ) + "\n",
        encoding="utf-8",
    )

def read_json(path):
    return json.loads(
        path.read_text(encoding="utf-8")
    )

def prepare_scenario():
    if SCENARIO_PATH.exists() or EXTENDED_MANIFEST_PATH.exists():
        raise RuntimeError(
            "Un scenario existe deja. "
            "Ne pas le remplacer pendant le test."
        )

    baseline = read_json(BASE_MANIFEST_PATH)

    if len(baseline) != 3:
        raise RuntimeError(
            "Le manifeste initial doit contenir 3 alertes."
        )

    reference_time = (
        datetime.now(timezone.utc)
        - timedelta(seconds=25)
    )

    transactions = [
        create_transaction(
            reference_time
            + timedelta(seconds=5 * index)
        )
        for index in range(6)
    ]

    scenario = {
        "version": 1,
        "topic": TEST_TOPIC,
        "carte_id": CARD_ID,
        "transactions": transactions,
        "phase": "prepared",
    }

    sixth = transactions[5]

    expected_alert = {
        "alerte_id": (
            f"{sixth['tx_id']}:rafale"
        ),
        "tx_id": sixth["tx_id"],
        "carte_id": sixth["carte_id"],
        "regle": "rafale",
        "score": 1.0,
        "montant": sixth["montant"],
        "ville": sixth["ville"],
        "ts": sixth["ts"],
        "nb_transactions_60s": 6,
        "moyenne_historique": None,
    }

    write_json(
        SCENARIO_PATH,
        scenario,
    )

    write_json(
        EXTENDED_MANIFEST_PATH,
        baseline + [expected_alert],
    )

    print("\nSCENARIO PREPARE")
    print("-" * 65)

    for index, transaction in enumerate(
        transactions,
        start=1,
    ):
        print(
            f"TX{index} | "
            f"{transaction['tx_id']} | "
            f"{transaction['ts']}"
        )

    print(
        "\nScenario :",
        SCENARIO_PATH,
    )

    print(
        "Manifeste final :",
        EXTENDED_MANIFEST_PATH,
    )

    print(
        "Aucune transaction publiee."
    )

def publish_transactions(transactions):
    producer = Producer({
        "bootstrap.servers": (
            KAFKA_BOOTSTRAP_SERVERS
        ),
        "acks": "all",
        "enable.idempotence": True,
        "delivery.timeout.ms": 30000,
    })

    delivered = []
    errors = []

    def delivery_report(error, message):
        if error is not None:
            errors.append(str(error))

            print(
                "ERREUR KAFKA :",
                error,
            )

            return

        transaction = json.loads(
            message.value().decode("utf-8")
        )

        delivered.append(
            transaction["tx_id"]
        )

        print(
            f"CONFIRMEE | "
            f"P{message.partition()}/"
            f"O{message.offset()} | "
            f"{transaction['tx_id']}"
        )

    for transaction in transactions:
        producer.produce(
            topic=TEST_TOPIC,
            key=transaction["carte_id"].encode(
                "utf-8"
            ),
            value=json.dumps(
                transaction,
                ensure_ascii=False,
            ).encode("utf-8"),
            on_delivery=delivery_report,
        )

        producer.poll(0)

    remaining = producer.flush(
        DELIVERY_TIMEOUT_SECONDS
    )

    print("\nBILAN DE PUBLICATION")
    print("-" * 65)
    print("Attendues :", len(transactions))
    print("Confirmees :", len(delivered))
    print("Erreurs :", len(errors))
    print("En attente :", remaining)

    expected_ids = {
        transaction["tx_id"]
        for transaction in transactions
    }

    if (
        errors
        or remaining != 0
        or len(delivered) != len(transactions)
        or set(delivered) != expected_ids
    ):
        raise RuntimeError(
            "Publication incomplete ou incertaine. "
            "Verifier Kafka avant toute nouvelle tentative."
        )

def publish_phase(phase):
    scenario = read_json(SCENARIO_PATH)

    if scenario["topic"] != TEST_TOPIC:
        raise RuntimeError(
            "Topic du scenario incorrect."
        )

    if scenario["carte_id"] != CARD_ID:
        raise RuntimeError(
            "Carte du scenario incorrecte."
        )

    if phase == "before":
        expected_phase = "prepared"
        publishing_phase = "publishing_before"
        next_phase = "before_published"

        transactions = scenario[
            "transactions"
        ][:5]

    else:
        expected_phase = "before_published"
        publishing_phase = "publishing_during"
        next_phase = "during_published"

        transactions = scenario[
            "transactions"
        ][5:]

    if scenario["phase"] != expected_phase:
        raise RuntimeError(
            f"Phase incorrecte : "
            f"{scenario['phase']}. "
            f"Attendu : {expected_phase}"
        )

    # Marquer la publication avant l'envoi.
    # En cas d'echec, ne pas republier aveuglement.
    scenario["phase"] = publishing_phase

    write_json(
        SCENARIO_PATH,
        scenario,
    )

    publish_transactions(transactions)

    scenario["phase"] = next_phase

    write_json(
        SCENARIO_PATH,
        scenario,
    )

    print(
        "\nPhase enregistree :",
        next_phase,
    )

def main():
    parser = argparse.ArgumentParser(
        description=(
            "Test de resilience du pipeline "
            "de fraude PayTanja."
        )
    )

    parser.add_argument(
        "phase",
        choices=[
            "prepare",
            "before",
            "during",
        ],
    )

    args = parser.parse_args()

    try:
        if args.phase == "prepare":
            prepare_scenario()
        else:
            publish_phase(args.phase)

    except Exception as error:
        print("\nERREUR :", error)
        return 1

    return 0

if __name__ == "__main__":
    raise SystemExit(main())

