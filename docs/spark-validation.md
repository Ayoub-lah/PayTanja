# PayTanja — Validation Apache Spark Structured Streaming

## 1. Objectif

Cette phase valide les fondations du traitement distribué des transactions bancaires du projet PayTanja avant l'intégration des règles de détection de fraude et des systèmes de stockage.

Les tests couvrent :

- La connexion entre Apache Spark et Apache Kafka.
- La lecture des transactions historiques.
- La validation du schéma des transactions.
- La reprise incrémentale après redémarrage.
- Le traitement en continu.
- La gestion du temps événementiel (Event Time).
- La gestion des événements tardifs (Watermark).
- La déduplication des transactions.
- La persistance et la restauration du State Store.
- La supervision des micro-batches.
- L'arrêt de l'application Streaming.

## 2. Environnement technique

| Composant | Configuration |
|---|---|
| Système | Ubuntu Server 22.04.5 LTS |
| Mémoire VM | 10 Gio |
| Processeurs virtuels | 4 vCPU |
| Swap | 4 Gio |
| Apache Kafka | 3.9.1 |
| Apache Spark | 3.5.5 |
| Scala | 2.12.18 |
| Java | 17.0.14 |
| Python | 3.10.12 dans Spark |
| Mode Spark | local[2] |
| Mémoire Driver | 1 Gio |
| Limite mémoire du conteneur | 2 Gio |
| Partitions Shuffle | 4 |
| Fuseau horaire | UTC |

Spark est exécuté dans un conteneur Docker connecté au réseau interne paytanja-network.

Le choix de Spark 3.5.5 constitue une adaptation de la pile technique du sujet. La compatibilité avec les futurs connecteurs Iceberg et Cassandra devra être vérifiée avant leur intégration.

## 3. Configuration Kafka

Le cluster Kafka comporte trois brokers.

Adresses internes :

- kafka-1:9092
- kafka-2:9092
- kafka-3:9092

Deux topics sont utilisés pendant cette phase :

| Topic | Partitions | Réplication | Min ISR |
|---|---:|---:|---:|
| transactions | 6 | 3 | 2 |
| transactions-test | 6 | 3 | 2 |

Le topic transactions contient les transactions générées par le producteur principal.

Le topic transactions-test permet d'exécuter des scénarios contrôlés sans modifier les données du topic principal.

## 4. Validation de l'installation Spark

Un premier programme Spark a été exécuté afin de vérifier le fonctionnement de PySpark.

Le programme génère les nombres de 1 à 10 et calcule leur nombre ainsi que leur somme.

| Indicateur | Attendu | Observé |
|---|---:|---:|
| Nombre de lignes | 10 | 10 |
| Somme | 55 | 55 |

Résultat : test réussi.

## 5. Lecture historique depuis Kafka

Le programme spark/jobs/read_kafka.py utilise Spark Structured Streaming avec le déclencheur AvailableNow.

Les transactions sont désérialisées depuis JSON à l'aide d'un schéma explicite.

Les principales validations concernent :

- La présence des identifiants de transaction et de carte.
- La validité du montant.
- La présence de l'horodatage.
- La validité de la ville et des coordonnées géographiques.
- La devise MAD.
- La présence de l'identifiant du commerçant.
- La correspondance entre la clé Kafka et carte_id.

### Résultats

| Indicateur | Valeur |
|---|---:|
| Transactions lues | 26 487 |
| Transactions valides | 26 487 |
| Transactions invalides | 0 |
| Micro-batches | 6 |
| Taux de validité | 100 % |

Checkpoint :

spark/checkpoints/kafka-reader-v1

Résultat : lecture historique réussie.

## 6. Reprise incrémentale après redémarrage

Le programme de lecture Kafka a été redémarré avec le même checkpoint.

Sans publication supplémentaire, aucune nouvelle transaction n'a été consommée.

Un scénario contrôlé de 500 nouvelles transactions a ensuite été exécuté avec le script tests/test_spark_recovery.py.

| Indicateur | Valeur |
|---|---:|
| Nouvelles transactions générées | 500 |
| Publications Kafka confirmées | 500 |
| Nouvelles transactions lues par Spark | 500 |
| Transactions valides | 500 |
| Transactions invalides | 0 |
| Identifiants retrouvés dans Kafka | 500/500 |
| Transactions historiques relues | 0 |

Le micro-batch 6 a traité les nouvelles transactions.

Le nombre total de transactions uniques vérifiées dans Kafka après ce scénario est de 26 987.

Résultat : reprise incrémentale réussie.

Cette validation concerne les offsets de lecture et ne constitue pas encore une garantie Exactly-Once pour les futurs systèmes de stockage externes.

## 7. Streaming continu

Le programme spark/jobs/stream_transactions.py utilise les paramètres suivants :

| Paramètre | Valeur |
|---|---|
| Source | Kafka |
| Mode de sortie | Append |
| Event Time | ts |
| Watermark | 2 minutes |
| Trigger | 2 secondes |
| Déduplication | tx_id |
| Max offsets par trigger | 5 000 |
| Traitement des batches | foreachBatch |
| State Store | HDFSBackedStateStoreProvider |
| Compression | LZ4 |

La déduplication est réalisée avec dropDuplicatesWithinWatermark.

Les checkpoints permettent de conserver les offsets Kafka et l'état de déduplication.

## 8. Test du Watermark et de la déduplication

Script : tests/test_watermark.py

Date : 10 décembre 2026.

Le scénario contient cinq messages :

| Message | Comportement attendu | Résultat |
|---|---|---|
| A | Transaction normale | Acceptée |
| A bis | Doublon de A | Rejetée |
| B | Transaction normale | Acceptée |
| C | Retard acceptable | Acceptée |
| D | Retard supérieur au Watermark | Rejetée |

### Bilan

| Indicateur | Attendu | Observé |
|---|---:|---:|
| Messages publiés | 5 | 5 |
| Transactions acceptées | 3 | 3 |
| Doublons rejetés | 1 | 1 |
| Événements tardifs rejetés | 1 | 1 |

Watermark final :

2026-12-10T19:33:21.397Z

Résultat : test réussi.

## 9. Restauration du State Store

Script : tests/test_state_recovery.py

Date : 11 décembre 2026.

Après redémarrage de l'environnement, Spark a été relancé avec le checkpoint existant :

spark/checkpoints/transactions-test-v1

Deux messages ont été publiés :

- B bis : réutilisation de l'identifiant de la transaction B.
- E : nouvelle transaction avec un nouvel identifiant.

| Message | Attendu | Observé |
|---|---|---|
| B bis | Rejet du doublon | Aucune transaction en sortie |
| E | Acceptation | Une transaction en sortie |

Le Watermark a progressé jusqu'à :

2026-12-10T19:33:31.397Z

L'offset final de la partition 0 est passé à 7.

La restauration fonctionnelle de l'état est confirmée par le rejet de B bis et l'acceptation de E.

Cependant, le mécanisme initial de consultation de lastProgress n'a pas capturé toutes les métriques intermédiaires. Le compteur de doublons du batch correspondant à B bis n'a donc pas été directement enregistré.

## 10. Amélioration du programme Streaming V2

La version V2 introduit :

- StreamingQueryListener.
- onQueryStarted.
- onQueryProgress.
- onQueryIdle.
- onQueryTerminated.
- Affichage des métriques de chaque micro-batch traité par le listener.
- Affichage explicite des doublons rejetés.
- Affichage des lignes mises à jour dans le State Store.
- Gestion des signaux SIGINT et SIGTERM.
- Utilisation de threading.Event pour demander l'arrêt.
- Libération des ressources dans des blocs finally.

Cette amélioration conserve le plan de traitement et les checkpoints existants.

Le listener fournit une supervision en temps réel, mais ses événements ne constituent pas un journal durable.

## 11. Validation du StreamingQueryListener

Script : tests/test_streaming_listener.py

Date : 11 décembre 2026.

Quatre messages supplémentaires ont été publiés.

| Transaction | Offset Kafka | Event Time UTC | Résultat |
|---|---:|---|---|
| F | 7 | 19:35:41.397 | Acceptée |
| F bis | 8 | 19:35:41.397 | Doublon rejeté |
| G | 9 | 19:35:11.397 | Retard accepté |
| H | 10 | 19:30:41.397 | Retard rejeté |

### Métriques observées

| Batch | Entrées | Sorties | Doublons | Retards rejetés | Durée (ms) |
|---:|---:|---:|---:|---:|---:|
| 10 | 1 | 1 | 0 | 0 | 8734 |
| 11 | 0 | 0 | 0 | 0 | 995 |
| 12 | 1 | 0 | 1 | 0 | 1615 |
| 13 | 2 | 1 | 0 | 1 | 1755 |
| Total | 4 | 2 | 1 | 1 | 13099 |

Les transactions G et H ont été traitées dans le même micro-batch.

Le batch 11, sans nouvelle transaction, a permis notamment la progression du Watermark.

### État final

| Indicateur | Valeur |
|---|---|
| Dernier batch | 13 |
| Offset de fin partition 0 | 11 |
| Watermark final | 2026-12-10T19:33:41.397Z |
| Identifiants conservés dans l'état | 6 |
| Mémoire du State Store | 3 352 octets |
| Durée moyenne hors premier batch | 1 455 ms |

Résultat : toutes les attentes fonctionnelles du scénario sont satisfaites.

## 12. Analyse des performances

Le premier micro-batch après reprise a duré 8 734 ms.

Les logs indiquent un chargement de l'état depuis les fichiers du checkpoint.

Les trois micro-batches suivants ont duré moins de deux secondes.

Le dépassement initial du trigger est donc observé et doit être pris en compte lors des futurs tests de performance.

Ces mesures ne représentent pas une latence de détection de fraude de bout en bout.

La validation de l'objectif de latence inférieur à cinq secondes nécessitera un test dédié avec génération continue des transactions et publication effective des alertes.

## 13. Vérification des checkpoints

Les fichiers offsets et commits du batch 13 sont présents.

Offset final :

```json
{"transactions-test":{"2":0,"5":0,"4":0,"1":0,"3":0,"0":11}}
```

Commit final :

```json
{"nextBatchWatermarkMs":1796931221397}
```

Les checkpoints sont exclus du dépôt Git afin de ne pas versionner les données d'exécution.

## 14. Vérification de l'arrêt de Spark

Après la demande d'arrêt de Spark V2 :

- Aucun processus Java Spark actif.
- Aucun processus Python Streaming actif.
- Ports 4040, 4041 et 4042 libres.
- Conteneur Spark toujours démarré.
- Trois brokers Kafka toujours démarrés.

Deux processus Python zombies ont été observés. Ils ne réalisent plus aucun traitement.

L'ajout ultérieur de init: true dans la configuration Docker pourra améliorer la gestion des processus enfants terminés.

L'arrêt effectif est confirmé. L'absence d'exceptions Py4J pendant la procédure d'arrêt contrôlé n'a pas été confirmée par les logs de terminaison.

## 15. Consommation des ressources après arrêt

| Conteneur | Mémoire utilisée | Limite |
|---|---:|---:|
| Spark | 155,7 Mio | 2 Gio |
| Kafka 1 | 382 Mio | 768 Mio |
| Kafka 2 | 409,7 Mio | 768 Mio |
| Kafka 3 | 411,6 Mio | 768 Mio |

État de la VM :

- Mémoire totale : 10 Gio.
- Mémoire disponible : 8,3 Gio.
- Swap utilisé : 0 octet.

Les ressources restent suffisantes à ce stade du projet.

## 16. Limites et améliorations futures

- La déduplication Streaming est limitée par le Watermark et ne garantit pas une unicité permanente des transactions.
- Les événements trop tardifs sont exclus du flux de détection en temps réel.
- L'ingestion Bronze devra conserver les transactions brutes indépendamment du Watermark de détection.
- L'idempotence des écritures Iceberg devra être assurée par tx_id.
- Le premier micro-batch après redémarrage présente un coût supplémentaire.
- Les performances sous charge continue restent à mesurer.
- Les métriques du listener ne sont pas encore persistées.
- L'arrêt contrôlé sans exception reste à confirmer.
- Les règles métier de fraude ne sont pas encore implémentées.
- La compatibilité des futurs connecteurs doit être validée.

## 17. Conclusion

Les tests réalisés valident les principales fondations techniques du traitement Spark Structured Streaming de PayTanja.

La lecture Kafka, la validation des transactions, la reprise incrémentale, le Watermark, la déduplication et la restauration fonctionnelle du State Store ont été vérifiés expérimentalement.

Le projet peut passer à l'implémentation des règles métier de détection de fraude, puis à l'intégration des systèmes de stockage Cassandra et Iceberg.