
import os

# Configuration Kafka
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:19092,localhost:29092,localhost:39092"
)

KAFKA_TOPIC = "transactions"

# Configuration du générateur
TRANSACTIONS_PER_SECOND = 25
NUM_CARDS = 500
NUM_MERCHANTS = 100

# Probabilités d'injection des fraudes
FRAUD_AMOUNT_RATE = 0.02
FRAUD_BURST_RATE = 0.01

# Villes marocaines et coordonnées GPS
CITIES = {
    "Tanger": (35.7595, -5.8340),
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Fès": (34.0331, -5.0003),
    "Agadir": (30.4278, -9.5981),
}

# Devise
CURRENCY = "MAD"

# Configuration de la fiabilite du producteur
OUTBOX_DB_PATH = "data/outbox.db"

KAFKA_DELIVERY_TIMEOUT_MS = 120000

KAFKA_RECONNECT_DELAY_SECONDS = 5

MAX_IN_FLIGHT_TRANSACTIONS = 250
