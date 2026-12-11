# PayTanja — Plateforme Big Data de détection de fraude bancaire

## 1. Présentation

PayTanja est un projet académique Big Data consacré au traitement des transactions bancaires et à la détection de fraude en temps réel.

Le projet repose sur une architecture combinant ingestion distribuée, traitement Streaming, stockage opérationnel, Data Lake et orchestration de traitements batch.

## 2. Objectifs

- Générer un flux continu de transactions bancaires simulées.
- Assurer une ingestion résiliente avec Apache Kafka.
- Traiter les transactions en temps réel avec Apache Spark Structured Streaming.
- Détecter les comportements frauduleux.
- Publier les alertes de fraude dans Kafka.
- Stocker les transactions récentes dans Cassandra.
- Construire un Data Lake avec Apache Iceberg.
- Orchestrer les traitements quotidiens avec Apache Airflow.
- Évaluer la précision, le rappel et la latence de détection.

## 3. Architecture

```text
Producteur Python
       |
       v
SQLite Outbox
       |
       v
Cluster Kafka (3 brokers)
       |
       v
Topic transactions
       |
       v
Apache Spark Structured Streaming
       |
       +--> Validation et deduplication
       |
       +--> Detection de fraude (a implementer)
       |          |
       |          v
       |    Topic alertes
       |
       +--> Cassandra (a implementer)
       |
       +--> Iceberg (a implementer)
                  |
                  v
            Apache Airflow
```

## 4. Technologies

| Technologie | Version | Rôle |
|---|---|---|
| Ubuntu Server | 22.04.5 LTS | Environnement Linux |
| Docker | 29.10.1 | Conteneurisation |
| Docker Compose | 5.8.1 | Orchestration locale |
| Python | 3.10 | Génération et traitement |
| Apache Kafka | 3.9.1 | Ingestion distribuée |
| Apache Spark | 3.5.5 | Traitement Streaming |
| Scala | 2.12.18 | Runtime Spark |
| Java | 17.0.14 | Runtime JVM |
| SQLite | Bibliothèque Python | Outbox persistante |
| Cassandra | À définir | Stockage opérationnel |
| Apache Iceberg | À définir | Data Lake |
| Apache Airflow | À définir | Orchestration batch |

Spark 3.5.5 constitue une adaptation de la pile technique du sujet. La compatibilité avec les connecteurs Cassandra et Iceberg devra être validée.

## 5. Prérequis

- Linux ou environnement Linux virtualisé.
- Docker Engine.
- Docker Compose.
- Python 3.10.
- Git.
- Connexion Internet pour télécharger les images et dépendances.

Environnement actuellement utilisé :

- 4 vCPU.
- 10 Gio de RAM.
- 4 Gio de Swap.
- Disque virtuel de 80 Gio.

## 6. Structure du projet

```text
PayTanja/
├── producer/
│   ├── __init__.py
│   ├── generator.py
│   ├── kafka_producer.py
│   ├── main.py
│   ├── outbox.py
│   ├── requirements.txt
│   └── settings.py
├── spark/
│   ├── config/
│   │   └── spark-defaults.conf
│   ├── jobs/
│   │   ├── schemas.py
│   │   ├── test_spark.py
│   │   ├── read_kafka.py
│   │   └── stream_transactions.py
│   └── checkpoints/
├── cassandra/
├── iceberg/
├── airflow/
│   └── dags/
├── config/
├── scripts/
├── tests/
│   ├── verify_kafka.py
│   ├── test_no_loss.py
│   ├── test_spark_recovery.py
│   ├── test_watermark.py
│   ├── test_state_recovery.py
│   └── test_streaming_listener.py
├── docs/
│   ├── kafka-validation.md
│   └── spark-validation.md
├── data/
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

Les répertoires de données, checkpoints et environnements virtuels ne sont pas versionnés.

## 7. Installation

Depuis la racine du projet :

```bash
docker compose up -d
```

Vérifier les conteneurs :

```bash
docker compose ps
```

Créer l'environnement virtuel Python :

```bash
python3 -m venv .venv

source .venv/bin/activate

pip install -r producer/requirements.txt
```

## 8. Configuration Kafka

Le cluster Kafka utilise trois brokers en mode KRaft.

| Broker | Adresse interne | Adresse externe |
|---|---|---|
| Kafka 1 | kafka-1:9092 | localhost:19092 |
| Kafka 2 | kafka-2:9092 | localhost:29092 |
| Kafka 3 | kafka-3:9092 | localhost:39092 |

Le topic principal utilise :

- 6 partitions.
- Facteur de réplication de 3.
- Minimum de 2 réplicas synchronisés.
- Partitionnement par carte_id.
- Producteur idempotent.
- Acknowledgments configurés sur all.

Créer le topic principal si nécessaire :

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --create \
  --if-not-exists \
  --topic transactions \
  --partitions 6 \
  --replication-factor 3 \
  --config min.insync.replicas=2
```

Créer le topic de test :

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --create \
  --if-not-exists \
  --topic transactions-test \
  --partitions 6 \
  --replication-factor 3 \
  --config min.insync.replicas=2
```

Vérifier le topic principal :

```bash
docker compose exec kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic transactions
```

## 9. Exécution du producteur

```bash
source .venv/bin/activate

python -m producer.main
```

Configuration actuelle :

- Débit cible : 25 transactions par seconde.
- 500 cartes bancaires.
- 100 commerçants.
- 6 villes marocaines.
- Devise MAD.
- Horodatage UTC.
- Identifiants UUID.
- Injection de montants anormaux.
- Injection de rafales de transactions.

Les indicateurs de fraude injectée servent à l'évaluation des règles de détection et ne doivent pas être utilisés comme critères de détection.

## 10. Résilience du producteur

Le producteur utilise une Outbox persistante SQLite.

Les transactions sont enregistrées localement avant leur publication dans Kafka.

Une transaction est supprimée de l'Outbox uniquement après confirmation de livraison par Kafka.

En cas d'indisponibilité du cluster, les transactions non confirmées restent dans l'Outbox pour une nouvelle tentative.

Cette architecture améliore la résistance aux interruptions du réseau, aux pannes des brokers et aux redémarrages du producteur.

La garantie intersessions est de type At-Least-Once. Une déduplication par tx_id reste nécessaire en aval.

## 11. Exécution de Spark

Préparer les permissions des répertoires lors d'une première installation :

```bash
mkdir -p spark/checkpoints

sudo chown -R 185:185 spark/checkpoints

sudo chmod 775 spark/checkpoints

docker compose exec -u 0 spark \
  chown -R 185:185 /opt/paytanja/ivy
```

### Test de l'installation

```bash
docker compose exec spark \
  /opt/spark/bin/spark-submit \
  /opt/paytanja/jobs/test_spark.py
```

### Lecture historique Kafka

```bash
docker compose exec spark \
  /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  /opt/paytanja/jobs/read_kafka.py
```

### Streaming continu

```bash
docker compose exec spark \
  /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  /opt/paytanja/jobs/stream_transactions.py
```

### Streaming sur le topic de test

```bash
docker compose exec \
  -e KAFKA_TOPIC=transactions-test \
  -e SPARK_CHECKPOINT_LOCATION=/opt/paytanja/checkpoints/transactions-test-v1 \
  spark \
  /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  /opt/paytanja/jobs/stream_transactions.py
```

Ne jamais exécuter simultanément deux applications Streaming utilisant le même checkpoint.

## 12. Configuration Spark Structured Streaming

| Paramètre | Valeur |
|---|---|
| Mode | local[2] |
| Mémoire Driver | 1 Gio |
| Limite mémoire conteneur | 2 Gio |
| Partitions Shuffle | 4 |
| Event Time | ts |
| Watermark | 2 minutes |
| Trigger | 2 secondes |
| Déduplication | tx_id |
| Max offsets par trigger | 5 000 |
| Mode de sortie | Append |
| Supervision | StreamingQueryListener |

Le traitement Streaming valide le schéma des transactions, élimine les doublons dans les limites du Watermark et rejette les événements trop tardifs.

Les checkpoints permettent de restaurer les offsets Kafka et l'état de déduplication.

## 13. Tests et validation

### Kafka et producteur

Les tests réalisés couvrent :

- Fonctionnement nominal.
- Indisponibilité d'un broker.
- Indisponibilité de deux brokers.
- Accumulation des transactions dans l'Outbox.
- Reprise après restauration du cluster.
- Arrêt brutal du producteur.
- Vérification des identifiants de transactions.

Un scénario contrôlé de 1 000 transactions a confirmé la récupération de tous les identifiants attendus.

### Spark Structured Streaming

| Test | Résultat observé |
|---|---|
| Lecture historique | 26 487 transactions valides |
| Reprise incrémentale | 500 nouvelles transactions |
| Relecture sans nouvelles données | 0 transaction |
| Déduplication | Validée |
| Gestion des événements tardifs | Validée |
| Restauration fonctionnelle du State Store | Validée |
| StreamingQueryListener | Validé |
| Arrêt effectif de Spark | Confirmé |
| Arrêt sans exception Py4J | À confirmer |

Les scripts de test avec des horodatages fixes dépendent de l'état du topic de test et de son checkpoint. Ils ne doivent pas être relancés aveuglément sur un scénario déjà exécuté.

## 14. Documentation technique

- [Validation Kafka et producteur](docs/kafka-validation.md)
- [Validation Apache Spark Structured Streaming](docs/spark-validation.md)

## 15. État d'avancement

- [x] Préparation de l'environnement.
- [x] Installation du cluster Kafka.
- [x] Génération des transactions.
- [x] Producteur Kafka résilient.
- [x] Outbox SQLite persistante.
- [x] Installation Apache Spark.
- [x] Lecture Kafka avec Spark.
- [x] Validation des transactions.
- [x] Event Time et Watermark.
- [x] Déduplication Streaming.
- [x] Reprise par checkpoints.
- [x] Supervision StreamingQueryListener.
- [ ] Détection de fraude par rafale.
- [ ] Détection de fraude par montant anormal.
- [ ] Publication des alertes Kafka.
- [ ] Intégration Cassandra.
- [ ] Intégration Iceberg Bronze.
- [ ] Construction des couches Silver et Gold.
- [ ] Orchestration Airflow.
- [ ] Évaluation précision et rappel.
- [ ] Validation de la latence de bout en bout.
- [ ] Automatisation complète du démarrage.
- [ ] Rapport final et démonstration.

## 16. Limites actuelles

La déduplication Spark est limitée par le Watermark et ne constitue pas une garantie d'unicité permanente.

Le premier micro-batch après redémarrage peut présenter un coût supplémentaire lié à la restauration de l'état.

La latence de détection de fraude de bout en bout n'a pas encore été mesurée.

Les futurs systèmes de stockage devront assurer leurs propres mécanismes d'idempotence.

Le démarrage complet en une seule commande reste à automatiser.

## 17. Arrêt de l'environnement

Arrêter les applications Python et Spark avec Ctrl+C.

Arrêter les conteneurs :

```bash
docker compose stop
```

Redémarrer les conteneurs :

```bash
docker compose up -d
```

Ne pas utiliser docker compose down -v pour un arrêt normal, car cette commande peut supprimer les volumes persistants.

Ne pas supprimer les checkpoints Spark lors d'un redémarrage normal.

## 18. Déclaration d'utilisation de l'intelligence artificielle

ChatGPT est utilisé comme assistant technique pour accompagner la conception de l'architecture, la configuration des services, la génération et l'amélioration du code, le diagnostic des erreurs et la rédaction de la documentation.

Les configurations et programmes sont exécutés et testés dans l'environnement du projet. Les résultats expérimentaux sont distingués des résultats attendus.

Les membres du projet restent responsables de la compréhension, de la validation et de la présentation des solutions implémentées.
