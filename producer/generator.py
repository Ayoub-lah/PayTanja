
import random
import uuid

from collections import deque
from datetime import datetime, timezone

from producer.settings import (
    NUM_CARDS,
    NUM_MERCHANTS,
    CITIES,
    CURRENCY,
    FRAUD_AMOUNT_RATE,
    FRAUD_BURST_RATE,
)


class TransactionGenerator:

    def __init__(self):

        # Les 500 cartes bancaires fictives
        self.cards = [
            f"C{i:04d}"
            for i in range(1, NUM_CARDS + 1)
        ]

        # Les 100 commerçants fictifs
        self.merchants = [
            f"M{i:04d}"
            for i in range(1, NUM_MERCHANTS + 1)
        ]

        # File d'attente pour les rafales
        self.pending = deque()

    def create_transaction(
        self,
        carte_id=None,
        ville=None,
        montant=None,
        type_fraude=None
    ):

        if carte_id is None:
            carte_id = random.choice(self.cards)

        if ville is None:
            ville = random.choice(list(CITIES))

        latitude, longitude = CITIES[ville]

        if montant is None:
            montant = max(
                0.01,
                round(random.expovariate(1 / 350), 2)
            )

        return {
            "tx_id": str(uuid.uuid4()),
            "carte_id": carte_id,
            "ville": ville,
            "montant": montant,
            "ts": datetime.now(timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z"),
            "latitude": latitude,
            "longitude": longitude,
            "commercant_id": random.choice(
                self.merchants
            ),
            "devise": CURRENCY,
            "fraude_injectee": type_fraude is not None,
            "type_fraude": type_fraude,
        }

    def generate(self):

        # Continuer une rafale en cours
        if self.pending:
            carte_id, ville = self.pending.popleft()

            return self.create_transaction(
                carte_id=carte_id,
                ville=ville,
                type_fraude="rafale"
            )

        probability = random.random()

        # Scénario 1 : montant anormal
        if probability < FRAUD_AMOUNT_RATE:

            return self.create_transaction(
                montant=round(
                    random.uniform(10000, 25000), 2
                ),
                type_fraude="montant_anormal"
            )

        # Scénario 2 : rafale
        if probability < (
            FRAUD_AMOUNT_RATE + FRAUD_BURST_RATE
        ):

            carte_id = random.choice(self.cards)
            ville = random.choice(list(CITIES))

            # Sept transactions supplémentaires
            for _ in range(7):
                self.pending.append(
                    (carte_id, ville)
                )

            # Première transaction de la rafale
            return self.create_transaction(
                carte_id=carte_id,
                ville=ville,
                type_fraude="rafale"
            )

        # Transaction normale
        return self.create_transaction()
