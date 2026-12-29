# Validation sur Ubuntu et reprise de Spark

Ce complément au [rapport](Rapport-PayTanja.pdf) présente l’essai du 19 décembre 2026. Le [guide de soutenance](Soutenance.md) explique comment le reproduire. Les identifiants changent à chaque exécution.

## Installation sur une VM neuve

L’essai a utilisé Ubuntu Server 22.04.5 LTS, 4 processeurs virtuels, 8 Gio de RAM, 3 Gio de swap et un disque virtuel de 40 Gio. Les prérequis incluaient Python 3.10.12, Docker 29.10.2 et Docker Compose 5.8.1.

Après installation des [prérequis](../README.md#installation), le dépôt public a été cloné dans `~/PayTanja` à la révision `48fe568`. La commande `bash suite/install.sh` a démarré trois brokers Kafka, Spark et Cassandra. Les contrôles des pilotes, d’Airflow et d’Iceberg ont abouti. Les 27 tests intégrés ont réussi et le script a affiché `INSTALLATION_OK` avec un code de sortie nul.

## Panne entre deux lots confirmés

La démonstration a ensuite été ajoutée à ce clone par avance rapide jusqu’à `d63ee87`. La commande `bash suite/defense.sh --panne` a créé l’essai `ptjurye43bda7497c5`. Voici les lignes utiles du journal, dans leur ordre d’apparition.

```text
REQUETE_SPARK f5124e19-b4a4-4002-8cc2-edd379ddd517
LOT_STOCKE 0
BRONZE_UNIQUE 6
PANNE_APRES_VALIDATION ptjurye43bda7497c5
KAFKA_CASSANDRA_OK 6 paiements, 1 alertes
TX6_PUBLIEE_PENDANT_ARRET ff3bda3b-7690-4ae5-8e62-82486c888424
REQUETE_SPARK f5124e19-b4a4-4002-8cc2-edd379ddd517
LOT_STOCKE 1
BRONZE_UNIQUE 7
BRONZE 7 2
BRONZE_UNIQUE 7
QUALITE 7 7 0
REJEU_GOLD_OK 7 5500 1 1
KAFKA_CASSANDRA_OK 7 paiements, 2 alertes
ALERTE rafale ff3bda3b-7690-4ae5-8e62-82486c888424 compteur 6
SOUTENANCE_OK ptjurye43bda7497c5
```

Spark a repris la même requête. L’identifiant de TX6 correspond à celui de l’alerte de rafale. Les cinq achats précédents sont donc bien entrés dans le calcul après redémarrage. Le rejeu intégral a laissé sept identifiants uniques dans Bronze. La lecture par carte dans Cassandra a retrouvé les mêmes paiements que Kafka, du plus récent au plus ancien.

Le flux de supervision a reçu deux alertes sans erreur de décodage. À Tanger, le bilan Gold donne 4 000 MAD sur C0400 et six fois 250 MAD sur C0401, soit **5 500 MAD**, une alerte de montant et une alerte de rafale.

## Portée des résultats

| Contrôle | Conclusion |
| --- | --- |
| Reprise | Le scénario vérifie une panne après validation du lot. Une panne entre envoi Kafka et confirmation locale peut encore nécessiter une déduplication par `alerte_id`. |
| Airflow | Le scénario appelle les fonctions de calcul directement. Les preuves du DAG concernent le 16 décembre. Les dix lignes du [calcul initial](../resultats/daily.txt), du [rejeu](../resultats/replay.txt) et du [DAG](../resultats/airflow.txt) coïncident après tri, avec 301 paiements et 46 alertes dans six villes. |
| Latence | Le [CSV du profil équilibré](../resultats/alertes-spark.csv) contient 1 126 délais inférieurs à 5 s, avec un maximum de 4,092 s. La démonstration utilise des horodatages simulés et ne mesure pas le délai de reprise. |
| Versions | Le test Ubuntu porte sur les révisions indiquées ci-dessus. Le réglage IPv4 du client Kafka de soutenance et la correction du test Java 11 ont été ajoutés ensuite. |
