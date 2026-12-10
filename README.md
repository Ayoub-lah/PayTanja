# PayTanja — Real-Time Fraud Detection

## Présentation

PayTanja est un projet Big Data de détection de fraude bancaire en temps réel sur des transactions simulées.

## Architecture cible

- Python : génération des transactions.
- Apache Kafka : ingestion distribuée.
- Apache Spark Structured Streaming : détection de fraude en temps réel.
- Apache Cassandra : consultation de l'historique récent.
- Apache Iceberg : stockage analytique Bronze, Silver et Gold.
- Apache Airflow : orchestration des traitements batch.

## Prérequis

- Docker et Docker Compose
- Python 3.10
- Git

## Démarrage de Kafka

```bash
docker compose up -d
```

## Installation du producteur Python

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt
```

## Lancement du producteur

```bash
python -m producer.main
```

Le producteur génère environ 25 transactions par seconde et utilise une Outbox SQLite persistante pour conserver les transactions non confirmées.

## Validation

Les résultats des tests de fiabilité sont disponibles dans `docs/kafka-validation.md`.

## État du projet

- Cluster Kafka : opérationnel.
- Producteur Python : opérationnel.
- Persistance SQLite : opérationnelle.
- Tests de récupération : validés.
- Spark, Cassandra, Iceberg et Airflow : à implémenter.

## Utilisation de l'intelligence artificielle

ChatGPT a été utilisé comme assistant pour la conception technique, la génération et la révision du code, le diagnostic des erreurs et la documentation. Les commandes et les tests ont été exécutés dans l'environnement de développement du projet.
