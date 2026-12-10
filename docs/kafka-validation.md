# PayTanja — Validation du producteur Kafka

## 1. Configuration technique

- Apache Kafka 3.9.1
- Architecture KRaft
- 3 brokers
- Topic : transactions
- Nombre de partitions : 6
- Facteur de réplication : 3
- min.insync.replicas : 2
- acks : all
- enable.idempotence : true
- Clé de partitionnement : carte_id
- Débit cible : 25 transactions/seconde

## 2. Fiabilisation du producteur

Le producteur utilise une Outbox SQLite persistante.

Chaque transaction est enregistrée localement avant sa publication dans Kafka. Elle est supprimée de l'Outbox uniquement après confirmation de livraison.

La base SQLite utilise le mode WAL et synchronous=FULL.

Les transactions non confirmées restent disponibles pour une publication ultérieure.

## 3. Résultats expérimentaux

| Test | Résultat |
|---|---|
| Fonctionnement normal | 1 414 transactions confirmées |
| Débit normal moyen | 24,96 tx/s |
| Panne d'un broker | 2 549 transactions confirmées |
| Panne prolongée de deux brokers | 7 010 transactions confirmées |
| Expirations de livraison récupérées | 250 |
| Arrêt brutal du producteur | 2 174 transactions conservées |
| Intégrité SQLite après crash | OK |
| Transactions confirmées après redémarrage | 3 346 |
| Test contrôlé de récupération | 1 000/1 000 |
| Transactions manquantes du lot contrôlé | 0 |
| Messages Kafka analysés | 26 487 |
| Identifiants uniques | 26 487 |
| Doublons détectés | 0 |
| Messages invalides | 0 |

## 4. Conclusion

Les tests démontrent la capacité du producteur à maintenir un débit supérieur à 20 transactions par seconde en fonctionnement normal.

Le cluster tolère la perte d'un broker. Lors d'une panne de deux brokers, les transactions sont conservées localement puis republiées après restauration du cluster.

Le test d'arrêt brutal du producteur confirme la persistance des transactions dans SQLite.

Le test contrôlé de 1 000 transactions démontre une récupération complète sans perte ni doublon observé.

## 5. Limites

- La stratégie de livraison repose sur une sémantique at-least-once.
- L'absence de doublons observée ne constitue pas une garantie exactly-once entre plusieurs sessions du producteur.
- La déduplication par tx_id reste nécessaire dans les traitements en aval.
- La persistance SQLite ne protège pas contre la destruction du disque local.
- La recréation automatique du client Kafka après une erreur fatale reste à valider expérimentalement.
- L'absence de pertes a été vérifiée sur le lot contrôlé, et non sur toutes les transactions historiques.

## 6. Scripts de validation

- tests/test_no_loss.py
- tests/verify_kafka.py
