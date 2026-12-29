# Soutenance PayTanja

**Ayoub Lahlaibi et EL Mehdi EL Khaldi** · [Rapport](Rapport-PayTanja.pdf) · [Diaporama](Soutenance.pptx) · [Accueil](../README.md)

La question à démontrer est simple. Après cinq paiements sur une carte, Spark s’arrête. Si Kafka reçoit un sixième paiement pendant l’arrêt, Spark saura-t-il encore reconnaître la rafale ?

Les [résultats de la répétition sur Ubuntu](Validation-Ubuntu.md) permettent de comparer le journal obtenu avec un essai réussi.

## Avant le passage

Sur une VM Ubuntu dédiée, [installer le projet](../README.md#installation). Laisser les trois brokers Kafka, le conteneur Spark et Cassandra démarrés. **Exécuter la soutenance avant de lancer le flux principal**, sur une VM au repos. Un autre traitement Spark actif bloque le lancement. Le script ne l’interrompt pas.

```bash
cd ~/PayTanja
docker compose ps
docker inspect -f '{{.State.Status}}' paytanja-cass
bash suite/health.sh
```

Le premier démarrage télécharge le connecteur Spark Cassandra 3.5.1 depuis Maven Central et vérifie son empreinte SHA-256. Spark télécharge aussi les dépendances Kafka dans son volume Ivy. Faire une répétition avec Internet avant la présentation.

## Démonstration en une commande

```bash
bash suite/defense.sh --panne
```

Sans `--panne`, le script fait un arrêt propre. Avec `--panne`, il interrompt brutalement **la seule JVM locale de l’essai** après confirmation du premier lot. Il vérifie le nom de l’application et le préfixe des topics. Ni la VM ni les conteneurs ne sont arrêtés. Le code 42 est attendu uniquement avec le marqueur de panne.

Le script crée un identifiant `ptjury` suivi de douze caractères hexadécimaux, deux topics Kafka, un keyspace Cassandra et un répertoire de sauvegarde propres à cet essai. Il connecte temporairement Cassandra au réseau Docker du projet si nécessaire. Il conserve les preuves et les données de chaque passage. Surveiller l’espace disque si les répétitions sont nombreuses.

### Ce que le jury peut vérifier

| Moment | Action | Preuve attendue |
| --- | --- | --- |
| Avant la panne | Publier un paiement de 4 000 MAD sur C0400 et cinq achats de 250 MAD sur C0401. | 6 paiements distincts dans Bronze, les mêmes identifiants dans Cassandra et Kafka, une alerte de montant. |
| Interruption | Arrêter le moteur de test puis publier TX6 sur C0401. | `TX6_PUBLIEE_PENDANT_ARRET` et l’identifiant de TX6. |
| Reprise | Relancer Spark en réutilisant les deux checkpoints. | Même identifiant `REQUETE_SPARK` et alerte de rafale pour TX6 avec compteur 6. |
| Rejeu | Relire toutes les opérations avec un autre checkpoint et refaire le `MERGE`. | `BRONZE_UNIQUE 7` avant et après le rejeu. |
| Bilan | Calculer Silver puis Gold et comparer les identifiants Kafka et Cassandra. | 7 paiements, 5 500 MAD, 1 alerte par règle et `SOUTENANCE_OK`. |

Le test échoue si des identifiants manquent ou se répètent, si une règle, un score ou le compteur est incorrect ou si les totaux divergent. Les dates des événements sont fixées à une seconde d’intervalle pour simuler des achats dans une même minute. TX6 est réellement **publiée pendant l’arrêt**. Ce test de reprise ne mesure donc pas la latence.

### Ouvrir l’interface depuis le poste de présentation

Vérifier une première fois l’identité SSH de la VM. Dans un deuxième terminal, depuis la racine du dépôt sur le poste de consultation, reprendre la commande affichée par le script en remplaçant `IDENTIFIANT` par la valeur de la ligne `ESSAI`.

```bash
python -m suite.live_server --jury IDENTIFIANT
```

Saisir `utilisateur@hote` et ouvrir [le journal de la soutenance](http://127.0.0.1:8765/#demo). Les alertes déjà publiées apparaissent dans l’historique. La rubrique de santé « flux principal » concerne le traitement permanent. Les messages du topic de soutenance restent consultables après l’arrêt de la JVM de test.

Les journaux sont sous `data/suite/IDENTIFIANT/`. Consulter `panne.log` (ou `avant.log`), `reprise.log` et `paiements.json`. Si le lanceur indique un code 75, vérifier la charge et les verrous avant de recommencer. Ne pas supprimer les points de sauvegarde du flux principal.

## Comparaison des profils

```mermaid
flowchart LR
    K["Kafka · paiements isolés"] --> J["Jointure Spark sur carte_id"]
    G["Iceberg Gold · moyennes"] --> J
    J --> E["État Spark et watermark de 2 min"]
    E --> A["Kafka · alertes isolées"]
    K --> B["Spark foreachBatch"]
    B --> C["Cassandra · 20 derniers paiements"]
    B --> I["Iceberg Bronze · MERGE par tx_id"]
    A --> Q["Silver et contrôle qualité"]
    I --> Q
    Q --> F["Gold · agrégats et évaluation"]
```

| Choix | Profil de soutenance | Profil équilibré du rapport |
| --- | --- | --- |
| Finalité | Montrer le chemin Spark demandé par le sujet et contrôler la reprise. | Mesurer les délais de réception Kafka pendant cinq minutes. |
| Règles | [Jointure flux-table](../suite/defense_spark.py) avec Gold, puis [état natif](../suite/combined.py) par carte, `withWatermark` et `applyInPandasWithState`. | Spark traite les micro-lots. Le pilote consulte en mémoire les 500 moyennes Gold et enregistre l’état par carte dans SQLite. Ce choix limite les échanges entre processus sur une seule VM. |
| Consultation | Spark écrit depuis `foreachBatch` avec le connecteur Cassandra et `LOCAL_QUORUM`. | Un consommateur Python séparé alimente Cassandra même pendant une pause de Spark. Son avancement peut différer de celui des alertes. |
| Historique | Une deuxième requête Spark avec `availableNow` traite les messages disponibles avant chaque arrêt. Le rejeu intégral vérifie la déduplication. | Le traitement quotidien regroupe les écritures pour limiter la concurrence entre JVM. Kafka doit conserver les données jusqu’à leur ingestion. |
| Bilan | Le script appelle directement les mêmes fonctions Bronze, Silver et Gold pour vérifier le contenu. | Le [DAG Airflow](../suite/dags/paytanja_daily.py) orchestre le traitement quotidien. La reprise recharge les moyennes Gold. |

Cette démonstration complète le scénario historique de 36 paiements du rapport. Elle se concentre sur 7 paiements et n’utilise pas les topics principaux. Les 1 126 délais du rapport proviennent exclusivement de l’essai de charge isolé. Pour le reproduire, utiliser `bash suite/balanced.sh` séparément, avant le flux principal.

## Limites à expliquer

- Une interruption après la confirmation Kafka mais avant la validation locale peut répéter une alerte. La clé `alerte_id` permet aux consommateurs de reconnaître ce cas. Le test de soutenance couvre une panne **entre lots confirmés**.
- Le test de reprise sollicite deux démarrages de Spark. Un bon résultat sur les identifiants ne garantit pas le délai de cinq secondes pendant la remise en route.
- Les scores de précision et de rappel dépendent du jeu synthétique. Le producteur aléatoire peut marquer une série entière comme frauduleuse, tandis que le scénario contrôlé étiquette les transactions qui dépassent le seuil. Ne pas extrapoler les scores du scénario contrôlé aux paiements réels.
- Les technologies du dépôt restent Spark 3.5.5 et Iceberg 1.8.1. Les versions du TP mentionnées dans le sujet (Spark 4.1 et Iceberg 1.12) nécessiteraient une validation distincte.
