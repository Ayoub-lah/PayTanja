<div align="center">

# PayTanja

**Détection de fraude en temps réel sur les paiements par carte**

Mini-projet Big Data · Réalisé par **Ayoub Lahlaibi** et **El Mehdi El Khaldi**

[Rapport PDF · 19 pages](docs/Rapport-PayTanja.pdf) · [Source LaTeX](docs/Rapport-PayTanja.tex) · [Présentation PowerPoint](docs/Soutenance.pptx) · [Guide de soutenance](docs/Soutenance.md) · [Validation sur Ubuntu](docs/Validation-Ubuntu.md)

</div>

PayTanja simule les paiements de **500 cartes** auprès de **100 commerçants** dans **six villes marocaines**. Le système signale les montants inhabituels et les achats rapprochés, conserve les transactions pour l’audit et produit chaque jour un bilan par ville. Toutes les données sont synthétiques.

## Résultats clés

Lors du [test de charge de cinq minutes](#latence-sur-cinq-minutes), le consommateur Kafka a reçu les **1 126 alertes en moins de cinq secondes** chacune.

| Paiements traités | Alertes de montant | Alertes de rafale | Délai maximal | Alertes hors délai |
| ---: | ---: | ---: | ---: | ---: |
| 7 501 | 626 | 500 | 4,092 s | 0 |

![Tableau de bord PayTanja montrant le débit et les délais de réception des alertes](docs/captures/synthese.png)

*Le délai va de l’envoi du paiement à la réception de l’alerte dans Kafka. Le démarrage de Spark précède la mesure.* [Consulter les 1 126 mesures au format CSV](resultats/alertes-spark.csv)

## Sommaire

| Objectif | Sections |
| --- | --- |
| Comprendre le projet | [Règles de détection](#détection) · [Architecture](#architecture) |
| Reproduire la démonstration | [Installation](#installation) · [Panne et reprise](#démonstration) · [Interface](#interface) |
| Exploiter le pipeline | [Bilan quotidien](#bilan-quotidien) · [Tests](#tests) · [Dépannage](#dépannage) |
| Examiner les preuves | [Résultats détaillés](#résultats) · [Structure du dépôt](#structure-du-dépôt) · [Assistance IA](#assistance-ia) |

## Détection

| Règle | Déclenchement | Exemple |
| --- | --- | --- |
| Montant anormal | Le montant dépasse strictement 10 fois la moyenne de la carte. | Avec une moyenne de 350 MAD, 3 500 MAD reste au seuil et 4 000 MAD déclenche une alerte. |
| Rafale | Une même carte dépasse cinq paiements dans une fenêtre de 60 secondes. | Six achats de 250 MAD à Tanger déclenchent une alerte au sixième achat. |

Spark utilise l’heure du paiement pour calculer la fenêtre de 60 secondes. Le *watermark* de deux minutes laisse une marge aux événements tardifs et borne la durée de conservation de l’état. Une arrivée très tardive peut échapper au calcul.

Chaque alerte contient le paiement concerné (`tx_id`), la règle (`regle`) et un score de 1 lorsque la règle se déclenche. La clé `alerte_id` associe le paiement à la règle. Le champ `fraude_injectee` sert uniquement à l’évaluation. Voir les [règles Spark](spark/jobs/fraud_rules.py) et le [traitement des micro-lots](suite/local_batch.py).

## Architecture

Deux profils partagent les mêmes règles. Le **profil équilibré** sert aux mesures de latence et au flux principal. Le **profil de soutenance** exécute la jointure Spark avec Gold et écrit directement depuis Spark dans Cassandra et Iceberg. Le [schéma de soutenance et la justification des choix](docs/Soutenance.md#comparaison-des-profils) détaillent les différences.

### Du paiement à l’alerte

Le schéma décrit le profil équilibré utilisé pour le flux principal.

Le [générateur Python](producer/generator.py) vise 25 paiements par seconde. La clé `carte_id` dirige les opérations d’une même carte vers la même partition Kafka, ce qui permet de suivre leur ordre de publication.

```mermaid
flowchart LR
    P["Producteur Python"] --> Q["File SQLite"]
    Q --> T["Kafka · transactions"]
    T --> S["Spark Structured Streaming"]
    G["Moyennes Iceberg Gold"] -.->|Au démarrage| S
    S --> A["Kafka · alertes"]
    T --> R["Consommateur Python"]
    R --> C["Cassandra"]
    T --> M["Surveillance sur Ubuntu"]
    A --> M
    M -->|SSH| U["Interface locale"]
```

| Composant | Choix technique | Raison |
| --- | --- | --- |
| [Producteur](producer/kafka_producer.py) | File SQLite, idempotence et `acks=all` | Conserver les envois en attente et attendre la confirmation des répliques synchronisées. |
| [Kafka 3.9.1](docker-compose.yml) | 3 brokers, 6 partitions par topic, réplication de 3, au moins 2 répliques synchronisées | Traiter plusieurs cartes en parallèle et tolérer la perte d’un broker si les deux autres restent synchronisés. |
| [Spark 3.5.5](suite/pipeline.py) | Calcul en temps événementiel et points de sauvegarde | Reprendre les positions de lecture et retrouver les paiements précédents après un arrêt. |
| [Cassandra 4.1](suite/recent.py) | Partition par carte, dates décroissantes, identifiants croissants | Retrouver les 20 derniers paiements sans parcourir tout l’historique. |

Les trois brokers partagent la même VM. Une panne de cet hôte interrompt donc tout le cluster. Cassandra utilise un seul nœud dans `dc_tanger`. Avec trois répliques sur des nœuds distincts, `LOCAL_QUORUM` demanderait deux réponses sur trois en lecture et en écriture.

### De l’historique au bilan quotidien

Le [DAG Airflow 2.10.5](suite/dags/paytanja_daily.py) pilote Spark. Les tables [Iceberg 1.8.1](suite/pipeline.py) conservent les données à chaque étape.

```mermaid
flowchart TD
    CR["Cron · contrôle toutes les 15 minutes"] --> D["DAG paytanja_daily"]
    D --> B["Bronze · ingestion avec Spark"]
    T["Kafka · transactions et alertes"] --> B
    B --> S["Silver · paiements et règles déclenchées"]
    S --> Q{"Qualité conforme ?"}
    Q -->|Non| X["Arrêt du calcul Gold"]
    Q -->|Oui| G["Gold · indicateurs et évaluation"]
    G --> V["Bilan par date et par ville"]
    G --> M["Moyennes par carte"]
    M -.->|À la reprise| F["Détection Spark"]
```

- **Bronze** élimine les répétitions au sein du micro-lot. Le traitement utilise `MERGE` sur `tx_id` pour les paiements et sur `alerte_id` pour les alertes.
- **Silver** associe chaque paiement aux règles déclenchées. Le contrôle compare le volume aux identifiants distincts et vérifie les champs obligatoires et les montants positifs.
- **Gold** calcule les volumes, les montants, le nombre d’alertes par règle et les scores de détection. La moyenne de chaque carte combine la référence initiale et les paiements sans alerte.

## Installation

### Prérequis sur Ubuntu

Prévoir Git, Docker avec **`docker compose`** (plugin v2 ou ultérieur) accessible au compte courant, Python 3.10 avec `venv`, `curl`, `procps`, `util-linux` et un accès Internet. Le bilan automatique utilise `cron`. Les scripts attendent le projet dans `~/PayTanja`.

La VM de référence disposait de 4 processeurs virtuels et d’environ 10 Gio de mémoire. Le [contrôle de charge](suite/health.sh) exige notamment 3 Gio de mémoire disponible et plus de 5 Gio libres sur disque. Prévoir de la marge pour les images Docker et les JVM.

```bash
git clone https://github.com/Ayoub-lah/PayTanja.git ~/PayTanja
cd ~/PayTanja
bash suite/install.sh
```

Le [script d’installation](suite/install.sh) démarre les trois brokers et Spark, crée les topics `transactions` et `alertes`, puis prépare Cassandra, Iceberg, Airflow et les environnements Python. Il lance ensuite une série de tests locaux. Attendre le message `INSTALLATION_OK`.

> Sur une installation neuve, le script peut attribuer les deux répertoires de montage Spark à l’utilisateur 185 du conteneur s’il ne peut pas y écrire. Utiliser une VM dédiée. [Voir les résultats sur une VM Ubuntu vierge](docs/Validation-Ubuntu.md).

## Démonstration

Exécuter les commandes depuis `~/PayTanja` sur Ubuntu. Les essais et le flux principal partagent le conteneur Spark. Ne pas les lancer en parallèle.

### 1. Simuler une panne pendant la soutenance

Suivre le [guide de soutenance](docs/Soutenance.md) sur une VM au repos après l’installation et **avant** le lancement du flux principal.

```bash
bash suite/defense.sh --panne
```

Le script crée des topics et des points de sauvegarde propres à chaque essai. Avec `--panne`, il interrompt uniquement la JVM Spark de cet essai après validation du premier lot. Sans cette option, Spark s’arrête proprement.

| Étape | Ce que le jury peut vérifier |
| --- | --- |
| Avant la panne | Un paiement de 4 000 MAD sur C0400 déclenche une alerte. La carte C0401 a effectué cinq achats de 250 MAD. |
| Pendant l’arrêt | Kafka reçoit le sixième achat de C0401. Le journal affiche `TX6_PUBLIEE_PENDANT_ARRET`. |
| Après la reprise | Spark retrouve le même identifiant de requête et signale une rafale sur TX6 avec un compteur de six. |
| Après le rejeu | Bronze conserve sept paiements distincts. Gold totalise 5 500 MAD et deux alertes. Le script affiche `SOUTENANCE_OK`. |

Pour suivre l’essai, lancer la commande ci-dessous depuis la copie du dépôt sur le poste de présentation. Remplacer `IDENTIFIANT` par la valeur affichée à la ligne `ESSAI`. Les [prérequis de connexion SSH](#interface) s’appliquent aussi à cette vue.

```bash
python -m suite.live_server --jury IDENTIFIANT
```

Ouvrir le [journal de démonstration](http://127.0.0.1:8765/#demo). Les horodatages des paiements sont simulés pour maintenir les six achats dans la même minute. Ce scénario vérifie la reprise. Le test suivant mesure la latence.

### 2. Mesurer la latence (facultatif)

Sur une VM au repos, **avant le démarrage du flux principal**, lancer le [profil équilibré](suite/balanced.sh).

```bash
bash suite/balanced.sh
```

Le scénario utilise des topics séparés. La préparation du moteur précède les cinq minutes de charge. Les mesures de l’exécution restent dans `data/suite/`.

### 3. Vérifier le flux principal

```bash
bash suite/online.sh verification
```

Le [lanceur](suite/online.sh) vérifie Cassandra, démarre la projection des paiements et lance Spark. Le [scénario de contrôle](suite/live_check.py) ajoute **sept paiements uniquement si les deux topics sont vides**. Si des messages existent déjà, il les conserve et affiche `DONNEES_EXISTANTES`.

Sur des topics vides, vérifier la présence de `SPARK_PRINCIPAL_ACTIF`, de deux lignes `ALERTE_VALIDEE` et des lectures Cassandra pour les cartes `C0400` et `C0401`. Pour démarrer les services sans injection, utiliser `bash suite/online.sh`.

### 4. Générer un flux continu (facultatif)

Après la vérification des sept paiements, lancer le [producteur](producer/main.py) dans un autre terminal. Il écrit dans le topic principal et modifie donc les volumes de la démonstration. Utiliser **Ctrl+C** pour arrêter le producteur.

```bash
cd ~/PayTanja
.venv/bin/python -m producer.main
```

## Interface

### Consulter les résultats hors ligne

Après avoir cloné ou téléchargé le dépôt, ouvrir [resultats/PayTanja.html](resultats/PayTanja.html) dans un navigateur depuis le disque. Cette vue affiche les résultats enregistrés sans connexion à la VM. GitHub affiche le fichier source. Les journaux bruts nécessaires pour reconstruire cette page ne sont pas inclus.

### Surveiller le flux principal en direct

Sur le poste de consultation, installer Python 3 et OpenSSH. Remplacer `utilisateur@hote` par la destination de la VM. Lors de la première connexion, vérifier l’empreinte de la clé SSH, puis quitter la session distante avec `exit`.

```bash
ssh utilisateur@hote
```

Depuis la racine de la copie locale du dépôt, lancer le [serveur de surveillance](suite/live_server.py). Saisir la même destination SSH ou renseigner la variable `PAYTANJA_SSH`.

```bash
python -m suite.live_server
```

Ouvrir [la surveillance locale](http://127.0.0.1:8765/#direct) et garder le terminal ouvert. **Ctrl+C** ferme le serveur local. La vue en direct distingue les messages récents du journal historique.

![Vue connectée de PayTanja avec les trois brokers, Spark, Cassandra et les alertes après reprise](docs/reprise.png)

*Capture de la VM après reprise du traitement. Les états visibles correspondent au moment de la capture.*

<details>
<summary>Raccourcis Windows et précautions</summary>

- [PayTanjaDirect.cmd](PayTanjaDirect.cmd) ouvre la surveillance seule.
- [ServicesPayTanja.cmd](ServicesPayTanja.cmd) envoie les scripts locaux à la VM, démarre les services et lance la vérification. **Il remplace les fichiers Python, Bash et Java de premier niveau dans le dossier distant `suite/`.** Réserver cette option à une copie dédiée sans modifications à conserver.

</details>

<details>
<summary>Voir le journal filtrable des alertes</summary>

![Journal des alertes avec les règles, les délais et les filtres de recherche](docs/captures/journal-alertes.png)

Le journal permet de rapprocher une alerte du [relevé CSV](resultats/alertes-spark.csv) par son ordre de réception, sa règle et son délai.

</details>

## Bilan quotidien

Le [lanceur quotidien](suite/daily.sh) vérifie les ressources et les verrous. Si le flux principal est actif, le [script de pause et de reprise](suite/handover.sh) compare les positions du dernier lot validé aux positions Kafka avant de demander une pause. Le mode allégé exécute les étapes dans une seule session Spark pour limiter la mémoire utilisée.

Avec `cron` actif et les services démarrés, la commande suivante **modifie la crontab du compte courant**. Elle vérifie une première exécution et contrôle que la seconde reconnaît la journée déjà traitée avant d’installer la planification.

```bash
bash suite/install_daily.sh
```

Le message `CRON_OK` confirme l’installation. Sur la VM configurée en UTC, cron appelle `suite/daily.sh` à **00 h 00 UTC**, puis toutes les quinze minutes. Le DAG `paytanja_daily` traite la journée UTC précédente. Après un succès, les appels suivants affichent `DEJA_TRAITE` et quittent sans redémarrer Spark. Une entrée vide peut donner une tâche `skipped`.

Laisser la machine hôte et la VM allumées, avec cron, Docker, les trois brokers et le conteneur Spark actifs. Si la VM dort à minuit, le prochain quart d’heure disponible permet de traiter le dernier intervalle terminé. Avec `catchup=False`, plusieurs jours d’arrêt ne créent pas une exécution par jour manqué.

Pour contrôler la planification sans lancer de traitement, utiliser les commandes suivantes.

```bash
bash suite/install_daily.sh status
tail -n 20 data/airflow-daily/launch.log
```

`CRON_ACTIF` confirme le service et la présence d’une seule entrée conforme. Vérifier ensuite `ETAT_DAG` et `BILAN_CONFIRME`. Le contrôle lit uniquement les exécutions planifiées. Il renvoie le code 3 si la journée est en attente ou en cours et 2 si le DAG a échoué. Dans ce dernier cas, consulter les journaux sous `data/airflow-daily/logs/` avant toute relance. Pour retirer uniquement cette planification, lancer `bash suite/install_daily.sh remove`.

**Validation du 30 décembre 2026.** Après rétablissement du troisième broker Kafka et remise en attente de la tâche en échec, cron a relancé le bilan du 29 décembre. Airflow a enregistré une seule exécution planifiée réussie. Deux appels supplémentaires ont renvoyé `DEJA_TRAITE`. Le [compte rendu de validation](docs/Validation-Ubuntu.md) distingue ce rattrapage en journée du passage à minuit, qui reste à observer.

![Bilan manuel des paiements de Tanger et reprise des services après le calcul Airflow](docs/captures/bilan-airflow.png)

*Le bilan manuel du 19 décembre retrouve 7 paiements, 2 alertes et 5 500 MAD à Tanger. L’exécution planifiée concernait la journée du 18 décembre.*

## Résultats

Les essais ci-dessous utilisent des jeux distincts. Leurs volumes ne se cumulent pas.

### Latence sur cinq minutes

| Profil Spark | Alertes sous 5 s | Retards | 95ᵉ percentile en charge | Maximum |
| --- | ---: | ---: | ---: | ---: |
| Envoi individuel | 1 115 | 11 | 3,721 s | 5,949 s |
| Envoi groupé | 1 113 | 13 | 1,436 s | 7,421 s |
| Rétention prolongée | 911 | 215 | 15,616 s | 21,928 s |
| **Profil équilibré** | **1 126** | **0** | **2,057 s** | **4,092 s** |

Le profil équilibré utilise deux cœurs, des micro-lots de 1,2 s et des publications groupées. La VM a aussi redémarré entre les essais. On ne peut donc pas attribuer l’amélioration à un seul réglage.

Sur 7 501 paiements, les [mesures individuelles](resultats/alertes-spark.csv) donnent **626 alertes de montant et 500 de rafale**. Le délai va de l’envoi du paiement à la réception de l’alerte par le consommateur Kafka. Le maximum inclut la première alerte. Le démarrage de Spark, environ 42 s, précède le premier envoi.

<details>
<summary>Comparer les configurations et la lecture Kafka directe</summary>

![Comparaison des délais et des retards selon le mode de traitement](docs/captures/comparaison.png)

Le consommateur Python direct applique les règles avec des moyennes préparées par Spark. Il atteint un maximum de 0,336 s sur un essai séparé. Le résultat de référence du traitement Spark reste 4,092 s.

</details>

### Détection en direct à Tanger

| Carte | Paiements retrouvés dans Cassandra | Règle | Délai de détection |
| --- | ---: | --- | ---: |
| C0400 | 1 × 4 000 MAD | Montant anormal | 4,001 s |
| C0401 | 6 × 250 MAD | Rafale | 1,039 s |

![Délai de détection des deux alertes relevées dans Spark](docs/delais.png)

Ici, `latence_ms` mesure le temps entre le paiement et sa détection dans Spark sur la VM. Cette mesure exclut la réception Kafka et le rafraîchissement du navigateur. Les tests courts ne garantissent pas une latence inférieure à cinq secondes sur plusieurs heures.

### Panne Spark et reprise

Le [scénario de soutenance](#démonstration) utilise sept paiements. Le rapport présente aussi un essai distinct sur 36 paiements.

Sur la carte `C0100`, cinq paiements arrivent avant l’interruption du processus Spark de test. Kafka reçoit le sixième, `TX6`, pendant la panne. À la reprise, le compteur atteint six et déclenche l’alerte de rafale. Cet essai retrouve quatre alertes sans doublon observé.

Une coupure entre la publication Kafka et la validation locale peut cependant provoquer un nouvel envoi. Les consommateurs qui déclenchent une action doivent dédupliquer les alertes par identifiant.

### Historique et qualité des règles

Le 16 décembre 2026, le [premier calcul](resultats/daily.txt), le [rejeu](resultats/replay.txt) et [Airflow](resultats/airflow.txt) donnent les mêmes dix lignes de résultats après tri. Les six villes totalisent **301 paiements, 172 750 MAD et 46 alertes**.

![Montants et volumes par ville dans les indicateurs Gold](docs/captures/activite-villes.png)

| Règle | Cas détectés | Fausses alertes | Cas manqués | Précision | Rappel |
| --- | ---: | ---: | ---: | ---: | ---: |
| Montant anormal | 26 | 0 | 0 | 100 % | 100 % |
| Rafale | 20 | 0 | 0 | 100 % | 100 % |

Le générateur reprend les seuils des règles. Ces scores décrivent donc le jeu de test. Il faudrait un échantillon indépendant pour mesurer les erreurs sur des profils de dépenses plus variés.

## Tests

Les **59 tests locaux** ont réussi sur Ubuntu, dont 38 tests des composants et 21 tests des règles de fraude. Pour les reproduire, prévoir un JDK pour le test de publication Java et lancer les commandes depuis la racine du dépôt.

```bash
python3 -B -m unittest suite.test_monitor suite.test_guard suite.test_daily suite.test_local suite.test_batch suite.test_publisher suite.test_defense
python3 -B tests/test_fraud_rules.py
```

Les scénarios d’intégration du dossier [tests](tests/) nécessitent les services correspondants. Les [contrôles Kafka](docs/kafka-validation.md), les [essais Spark](docs/spark-validation.md) et le [journal technique](suite/Rapport.md) détaillent les validations.

### Dépannage

| Symptôme | Vérification |
| --- | --- |
| Code de sortie `75` | Lancer `bash suite/health.sh` et vérifier si un traitement détient déjà le verrou Spark. |
| Aucun nouveau paiement lors de la vérification | Consulter les messages `KAFKA_DISPONIBLE`. Le scénario protège les topics déjà alimentés. |
| Interface hors connexion | Vérifier la connexion SSH, le dossier distant `~/PayTanja` et la présence de `.venv/bin/python`. |
| Bilan quotidien en attente | Vérifier `systemctl is-active cron` puis consulter `data/airflow-daily/launch.log` après le premier passage de cron. |

## Structure du dépôt

| Emplacement | Contenu |
| --- | --- |
| [docker-compose.yml](docker-compose.yml) | Brokers Kafka, image Spark, volumes et réseau Docker |
| [producer/](producer/) | Génération des transactions, file SQLite et publication Kafka |
| [spark/](spark/) | Image Docker, configuration, schémas, règles et gestion de l’état |
| [suite/](suite/) | Installation, traitement principal, projection Cassandra, tests de charge et surveillance |
| [suite/dags/](suite/dags/) | DAG Airflow du bilan quotidien |
| [tests/](tests/) | Scénarios d’intégration, résilience et jeux de référence |
| [resultats/](resultats/) | Mesures, tableaux de contrôle et interface autonome |
| [docs/](docs/) | Rapport PDF, présentation PowerPoint, captures et validations techniques |

## Recompiler le rapport

Le [rapport PDF](docs/Rapport-PayTanja.pdf) est généré à partir de [Rapport-PayTanja.tex](docs/Rapport-PayTanja.tex). Après avoir cloné le dépôt, exécuter ces commandes avec Tectonic installé.

```bash
cd docs
tectonic Rapport-PayTanja.tex
```

Le premier lancement peut télécharger des dépendances. Avec XeLaTeX, installer les polices TeX Gyre et Latin Modern et compiler deux fois pour résoudre le sommaire. Conserver le dossier `captures/` et le fichier `delais.png` à côté du fichier LaTeX.

## Assistance IA

GPT a aidé au développement des scripts, aux tests, au diagnostic de la VM et à la rédaction des supports. Les chiffres proviennent des journaux et fichiers de mesure du projet.
