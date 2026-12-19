# PayTanja

Détection de fraude sur des paiements **synthétiques**. Deux règles repèrent les montants anormaux et les rafales de paiements. L’interface montre les alertes, les délais et l’état des services.

[Rapport illustré (PDF)](docs/Rapport-PayTanja.pdf) · [Soutenance (PPTX)](docs/Soutenance.pptx) · [Résultats Spark (CSV)](resultats/alertes-spark.csv)

![Délais mesurés sur le flux principal](docs/delais.png)

## Résultats et limites

| Scénario | Mesure |
| --- | --- |
| Charge isolée de 5 minutes, environ 25 paiements/s | 7 501 paiements, 626 alertes de montant et 500 de rafale |
| Délai de publication après démarrage | 1 126 sur 1 126 sous 5 s, maximum 4,092 s et 95ᵉ percentile 2,057 s |
| Flux principal, 7 paiements à Tanger | 7 retrouvés dans Cassandra, 2 alertes détectées en 4,001 s et 1,039 s |

Sur le flux principal, le délai va du paiement à la détection Spark. L’affichage dans le navigateur peut prendre davantage de temps. Ces essais ne garantissent ni une latence continue sous cinq secondes ni une stabilité de plusieurs heures. Les règles sont évaluées sur des données générées.

## Architecture

```mermaid
flowchart LR
  P[Producteur Python] --> K[Kafka transactions]
  K --> S[Spark Structured Streaming]
  S --> A[Kafka alertes]
  K --> R[Projection Python]
  R --> C[Cassandra]
  F[Airflow] --> B[Traitement quotidien]
  B --> I[Iceberg Bronze / Silver / Gold]
  K --> M[Surveillance SSH]
  A --> M
  M --> U[Interface locale]
```

Kafka utilise trois brokers, six partitions par topic et trois répliques, avec deux répliques synchronisées requises pour les écritures confirmées par tous. Les conteneurs partagent une VM. La démonstration Cassandra utilise un nœud. Voir le [rapport](docs/Rapport-PayTanja.pdf) pour la reprise, le watermark, le modèle de données et les limites de ce déploiement.

## Démarrer sur Ubuntu

Prévoir Docker avec Compose v2 accessible au compte courant, Git, Python 3.10 avec venv, curl, procps, util-linux, cron et Internet. Le contrôle de charge vérifie notamment 3 Gio de mémoire disponible et plus de 5 Gio libres sur disque. Prévoir de la marge pour les images et les JVM. Les scripts utilisent le chemin `~/PayTanja`.

```bash
git clone https://github.com/Ayoub-lah/PayTanja.git ~/PayTanja
cd ~/PayTanja
bash suite/install.sh
```

Le script démarre Kafka, Spark et Cassandra, prépare les environnements Python et Iceberg, puis lance les tests locaux. Attendre `INSTALLATION_OK`. Sur une nouvelle VM, les montages Spark sans accès en écriture sont attribués à l’utilisateur 185 du conteneur. Le code de sortie 75 signale notamment une machine trop chargée ou un verrou occupé.

### Choisir un scénario

- Pour reproduire la mesure isolée, lancer `bash suite/balanced.sh` avant le flux principal, sur une machine au repos.
- Pour lancer la projection Cassandra et le traitement principal, exécuter `bash suite/online.sh verification`. Le scénario ajoute sept paiements seulement si les deux topics sont vides. Omettre `verification` pour démarrer sans injection.
- Pour activer le bilan quotidien, lancer `bash suite/install_daily.sh` avec cron actif et une journée à traiter. Le script vérifie le premier traitement et son non-rejeu avant d’ajouter un contrôle toutes les quinze minutes. Retirer cette entrée avec `bash suite/install_daily.sh remove`.

### Ouvrir l’interface

Après clonage sur le poste de consultation, ouvrir `resultats/PayTanja.html` pour consulter les mesures enregistrées hors ligne. La reconstruction depuis les journaux d’origine nécessite des fichiers locaux exclus du dépôt.

Pour le direct, vérifier d’abord l’identité de la VM avec `ssh utilisateur@hote`. Depuis la racine du clone, lancer `python -m suite.live_server` avec Python 3 et OpenSSH. Saisir la destination SSH ou définir `PAYTANJA_SSH`. Ouvrir [la surveillance locale](http://127.0.0.1:8765/#direct). Ctrl+C ferme le serveur local.

Sous Windows, `PayTanjaDirect.cmd` ouvre la surveillance seule. `ServicesPayTanja.cmd` **remplace les scripts Python, Bash et Java de premier niveau dans suite sur la VM** et lance le scénario de vérification. Utiliser cette option sur une copie dédiée sans changements locaux.

![Reprise du flux](docs/reprise.png)

## Vérifier le code

```bash
python3 -B -m unittest suite.test_monitor suite.test_guard suite.test_daily suite.test_local suite.test_batch suite.test_publisher
```

Le JDK permet de tester la publication Java. Les scénarios d’intégration de `tests/` nécessitent les services correspondants. Les validations historiques sont dans [Kafka](docs/kafka-validation.md), [Spark](docs/spark-validation.md) et [le journal des essais](suite/Rapport.md). Les relevés publiés sont ceux des essais sur la VM du projet. L’installation complète sur une VM vierge reste à valider.

## Assistance IA

Codex a contribué au développement, aux tests, au diagnostic de la VM, à l’interface, à la documentation et à la préparation du dépôt public. Les deux commits initiaux ont été repris avec leurs dates et leur contenu, en remplaçant les coordonnées Git par une adresse GitHub de confidentialité.
