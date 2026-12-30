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
| Airflow | Le scénario appelle les fonctions de calcul directement. Le 16 décembre, les dix lignes du [calcul initial](../resultats/daily.txt), du [rejeu](../resultats/replay.txt) et du [DAG](../resultats/airflow.txt) coïncidaient après tri, avec 301 paiements et 46 alertes dans six villes. Le test planifié est détaillé ci-dessous. |
| Latence | Le [CSV du profil équilibré](../resultats/alertes-spark.csv) contient 1 126 délais inférieurs à 5 s, avec un maximum de 4,092 s. La démonstration utilise des horodatages simulés et ne mesure pas le délai de reprise. |
| Versions | Le test Ubuntu porte sur les révisions indiquées ci-dessus. Le réglage IPv4 du client Kafka de soutenance et la correction du test Java 11 ont été ajoutés ensuite. |

## Déclenchement automatique du 30 décembre 2026

Sur la VM de validation réglée en UTC, cron a lancé le [bilan quotidien](../README.md#bilan-quotidien) à 18 h 30 pour la journée du 29 décembre. Les sept paiements synthétiques et les deux alertes provenaient des topics principaux de cette VM. La VM disposait de 6,5 Gio de RAM pendant cet essai.

Le contrôle de charge a bloqué les deux premières tentatives avec le code 75. Kafka 3 redémarrait en boucle. Après vérification des deux répliques encore synchronisées, le fichier de suivi de réplication illisible a été sauvegardé et le broker a reconstruit son état. Les trois répliques se sont resynchronisées.

La tâche en échec a été remise en attente manuellement. À 18 h 35, une entrée cron temporaire a relancé le même lanceur. Cette entrée a ensuite été retirée. Airflow a terminé la même exécution planifiée.

```text
ETAT_DAG scheduled__2026-12-29T00:00:00+00:00 success success
ENTREE_KAFKA 7 2
BRONZE 7 2
QUALITE 7 7 0
JOURNEE_OK 2026-12-30
```

Gold a comptabilisé 5 500 MAD à Tanger, une alerte de montant et une alerte de rafale. Deux contrôles supplémentaires ont renvoyé `DEJA_TRAITE`. La base Airflow contenait une seule exécution pour cet intervalle et la crontab une seule entrée permanente. Le prochain déclenchement prévu par Airflow était le 31 décembre à 00 h 00 UTC. Ce test a vérifié le rattrapage en journée. Le passage à minuit reste à observer.
