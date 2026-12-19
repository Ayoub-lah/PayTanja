# PayTanja — Détection de fraude sur un flux de paiements

## Reprise et validation Spark sur cinq minutes

Le 18 décembre, après redémarrage d’Ubuntu, Spark Structured Streaming a traité 7 501 paiements à environ 25 paiements par seconde. Les 500 alertes de rafale et les 626 alertes de montant sont toutes arrivées sous cinq secondes. Le maximum est passé de 5,949 à 4,092 s. Le 95ᵉ percentile en charge est de 2,057 s. Le démarrage de 42,04 s précède le premier envoi. Le profil utilise deux cœurs, des micro-lots de 1,2 s et des publications groupées. La VM a réussi le contrôle final avec 16,67 % de temps noyau. Ce test de cinq minutes sur des topics isolés ne garantit pas la stabilité sur plusieurs heures. Le flux principal reste inchangé.

Le journal de référence est `RepriseEquilibre.log`. Pour vérifier les résultats, exécuter `python -m suite.audit_direct --spark RepriseEquilibre.log resultats/alertes-spark.csv`.

**Rapport d’essais du 16 au 18 décembre 2026**

**Objectif atteint pour le traitement direct de démonstration.** Sur 7 501 paiements synthétiques, Python et Kafka ont livré les 1 126 alertes attendues en moins de cinq secondes chacune. La plus lente a pris 335,82 ms. Spark a calculé les moyennes Gold avant l’essai. La détection en continu par Spark Structured Streaming reste à optimiser.

## Mesure de cinq minutes avec Kafka direct

Le 18 décembre, le scénario a envoyé un paiement initial puis 7 500 paiements à 25 par seconde. Une horloge monotone mesure le temps entre l’appel au producteur et la réception effective de l’alerte dans Kafka. La préparation Gold, la seconde de démarrage du consommateur et la consultation Cassandra sont hors mesure. La première alerte, reçue en 160,33 ms, compte dans le verdict. Sur les 1 125 alertes suivantes, la médiane vaut 88,06 ms et le 95ᵉ percentile 162,51 ms.

| Règle | Attendues | Reçues | À partir de 5 s | Maximum |
|---|---:|---:|---:|---:|
| Rafale | 500 | 500 | 0 | 307,36 ms |
| Montant anormal | 626 | 626 | 0 | 335,82 ms |
| Ensemble | 1 126 | 1 126 | 0 | 335,82 ms |

Le contrôle vérifie les identifiants, les clés et les valeurs attendues. Aucun doublon n’a été observé. Les positions SQLite correspondent aux six fins de partition Kafka, respectivement 1 349, 1 210, 944, 1 113, 1 479 et 1 406 paiements. La somme vaut 7 501. L’empreinte SHA-256 de l’export des 500 moyennes correspond à celle du 17 décembre. Le journal `DirectLong.log` contient les mesures brutes et `resultats/alertes-direct.csv` les délais par ordre de réception.

Le temps CPU noyau moyen relevé est de 13,16 %, avec un maximum échantillonné de 24 %. La VM termine avec 9,1 Gio disponibles et aucun swap utilisé. La médiane du dernier groupe de 225 alertes atteint 100,96 ms contre 85,08 ms pour le premier groupe. La durée du test ne permet pas de garantir le même résultat sur plusieurs heures. Les services ne fonctionnaient pas tous simultanément.

Ce résultat porte sur une nouvelle série de paiements et sur des topics isolés. Les 11 retards du premier essai Spark restent dans l’historique. Le flux principal n’a pas été remplacé.

## Comparaison des essais Spark

**Résultat du 18 décembre.** Sur les essais de 12 et 60 secondes, Spark Structured Streaming avec deux tâches de lecture a livré les 272 alertes attendues en moins de 1,73 seconde chacune. Le traitement Python qui consomme directement Kafka avait livré ses 272 alertes en moins de 332 ms la veille. Les deux variantes utilisent les moyennes Gold et les mêmes règles. Les essais portent sur des paiements synthétiques et des flux de démonstration isolés.

**Bilan Spark sur cinq minutes.** Sur les trois essais antérieurs au redémarrage, le meilleur résultat est celui du premier essai avec 1 115 alertes sous cinq secondes sur 1 126, soit 99,02 %. La publication groupée a réduit le délai médian mais a produit 13 retards. L’essai avec conservation des journaux en a produit 215 sur une VM fortement chargée. Aucune perte ni répétition n’a été détectée lors des trois essais. Les réglages expérimentaux restent désactivés par défaut.

## Question étudiée

Une carte émet cinq paiements rapprochés avant une panne. Le système reconnaît-il la rafale si le sixième paiement arrive pendant l’interruption ? La reprise a produit le bon compteur. Le premier test sous charge a aussi retrouvé chaque alerte, mais 30 des 45 alertes ont atteint ou dépassé cinq secondes.

## Architecture et choix de conception

Le générateur Python associe une carte, un commerçant, une ville, un montant en MAD et une date UTC à chaque paiement synthétique. La carte sert de clé Kafka. Les trois brokers répartissent le flux sur six partitions. Spark Structured Streaming valide les messages et ordonne les opérations par temps événementiel, avec un watermark de deux minutes. Les étiquettes d’injection servent à évaluer les alertes.

La règle de rafale conserve par carte les identifiants et les dates utiles. Elle se déclenche au-delà de cinq opérations sur 60 secondes. La règle de montant compare le paiement à dix fois la moyenne de la carte. Pour la démonstration, chaque carte commence avec une référence synthétique de 350 MAD. La valeur de 3 500 MAD reste au seuil et 4 000 MAD le dépasse.

Le premier flux Spark écrit les alertes dans Kafka sans compter les lignes avant chaque publication. Ses deux branches de détection ont chacune un coût de lecture. Les variantes suivantes partagent la lecture et modifient le nombre de tâches Spark.

## Résilience observée dans la VM

| Étape | Paiements | Alertes |
|---|---:|---:|
| État de référence | 30 | 3 |
| Cinq paiements de C0100 avant panne | 35 | 3 |
| Sixième paiement reçu pendant l’arrêt, puis reprise | 36 | 4 |

Les cinq premiers paiements ont été confirmés aux offsets 1 à 5 de la partition 3. Après l’arrêt brutal de la JVM identifiée, Kafka a confirmé TX6 à l’offset 6. Spark a repris la requête avec le même checkpoint. Le commit 4 a intégré la transaction restante. L’alerte de C0100 porte le compteur 6. La vérification des six partitions n’a trouvé ni doublon ni alerte manquante.

Le micro-batch de reprise a duré 27,889 secondes. Le délai mesuré entre la détection et Kafka CreateTime pour TX6 était de 4,110 secondes. Les deux mesures couvrent des intervalles différents. Aucune ne démontre le respect du seuil de cinq secondes entre l’envoi et la réception effective.

## Stockage et orchestration

Cassandra sert la lecture par carte en ordre chronologique inverse. Le triplet carte, date et identifiant rend idempotent le rejeu d’un même message. Iceberg conserve le JSON brut et les métadonnées Kafka en Bronze, puis les transactions typées et leurs détections en Silver. Gold calcule les volumes et montants par ville et par journée UTC, les moyennes par carte et les matrices de confusion. Le DAG Airflow chaîne ingestion, nettoyage, contrôle et agrégation.

Deux soumissions Spark distinctes ont lu le même checkpoint Bronze et recalculé Silver et Gold. Elles ont donné 301 identifiants uniques, aucune ligne invalide et les mêmes agrégats sur les six villes.

| Ville | Paiements | Total MAD | Montants anormaux | Rafales |
|---|---:|---:|---:|---:|
| Agadir | 62 | 38 000 | 6 | 3 |
| Casablanca | 44 | 26 000 | 4 | 1 |
| Fès | 44 | 22 250 | 3 | 3 |
| Marrakech | 51 | 35 250 | 6 | 5 |
| Rabat | 50 | 23 750 | 3 | 4 |
| Tanger | 50 | 27 500 | 4 | 4 |
| **Total** | **301** | **172 750** | **26** | **20** |

## Latence observée

Le client mesure le temps entre l’appel au producteur et la réception de l’alerte sur la même horloge monotone. Après une première alerte à froid, le générateur envoie 300 transactions en environ 12 secondes à 25,08 paiements par seconde. Les scénarios partagent le calendrier d’envoi et les règles. Les identifiants, villes et commerçants varient selon l’essai.

| Version | À froid | Médiane | P95 | Maximum | Sous 5 s en charge |
|---|---:|---:|---:|---:|---:|
| Deux branches Spark | 6,075 s | 5,876 s | 7,794 s | 8,650 s | 15/45 |
| État combiné | 10,842 s | 7,149 s | 9,536 s | 10,021 s | 3/45 |
| Micro-lots locaux pendant Airflow | 17,789 s | 19,240 s | 25,369 s | 25,804 s | 0/45 |
| Micro-lots locaux isolés | 4,235 s | 3,646 s | 5,133 s | 5,180 s | 41/45 |
| Moyennes Gold en mémoire | 3,661 s | 3,246 s | 4,773 s | 5,248 s | 43/45 |
| Deux tâches de lecture | 5,269 s | 4,057 s | 5,469 s | 5,736 s | 37/45 |

Le regroupement des règles dans la fonction Pandas n’a pas amélioré la mesure. Son exécution par carte peut ajouter des coûts de conversion. Ces essais seuls ne permettent pas d’isoler la cause.

Le troisième essai a partagé la VM avec l’installation et le démarrage d’Airflow. Il utilise un seul pilote Spark et une base SQLite locale par scénario. Les valeurs obtenues ne permettent pas de séparer l’effet de cette architecture de celui de la charge concurrente.

Après redémarrage de la VM, le quatrième essai a exécuté les micro-lots sans Cassandra ni autre travail Spark simultané. Les deux règles ont chacune dépassé la cible deux fois. Pour le mode local, le curseur du lot et l’état des cartes sont validés dans la même transaction SQLite après acquittement Kafka. Les tests de reprise après réouverture, d’échec de publication simulé, de rejeu, de retard et de cohérence d’état ont réussi.

La cinquième variante a chargé au démarrage les moyennes de 500 cartes depuis Iceberg. Le pilote consulte un dictionnaire local en remplacement de la jointure de chaque lot. Le pire délai de rafale était de 5,248 s et celui de montant anormal de 5,225 s. Le 95ᵉ percentile passe sous cinq secondes, mais deux paiements dépassent encore la cible. Ce mode est limité à 500 références et suppose un rechargement des moyennes après actualisation de Gold.

Le sixième essai avec deux tâches de lecture et l’interface Spark désactivée a donné huit dépassements sous charge. Les conditions de la VM ont varié. Un essai par configuration ne permet pas d’attribuer la variation à un seul paramètre.

**Bilan Spark du 16 décembre.** Le mode `lookup` offre le meilleur taux observé sur cette VM lors des essais Spark de 12 secondes. Sur les 45 alertes en charge, 43 sont arrivées sous cinq secondes, soit 95,6 %. Les 46 alertes attendues, première alerte à froid comprise, ont été reçues. Le respect de cinq secondes pour chaque alerte reste à démontrer. Le mode `double` reste disponible pour montrer la jointure Spark explicite avec Gold.

## Stabilité et essais prolongés du 17 décembre

La VM dispose de quatre processeurs virtuels et de 10 Gio de mémoire. Le conteneur Spark est limité à deux cœurs et 2 Gio de mémoire. Le contrôle avant les essais a relevé 9,2 Gio de mémoire disponible, 59 Gio de disque libre et aucun swap utilisé. Les journaux disponibles ne suffisent pas pour attribuer les blocages de la veille à un manque de mémoire.

Le lanceur évite les soumissions Spark concurrentes et vérifie la mémoire, le disque et la pression sur les entrées-sorties. Airflow et Cassandra étaient arrêtés. Chacune des deux configurations Spark a terminé deux essais successifs sans redémarrage. Après les essais longs, 9,1 Gio restaient disponibles et le swap était toujours inutilisé. La stabilité sur plusieurs heures ou avec tous les services actifs reste à évaluer.

Chaque essai démarre sur deux topics vides à six partitions et trois répliques. Après la première alerte, l’essai court envoie 300 paiements sur 12 secondes. L’essai long en envoie 1 500 sur 60 secondes avec cinq cartes actives successives. Les délais incluent le transport et la réception par le consommateur de contrôle. Le démarrage des services se termine avant le premier envoi.

| Traitement | Durée en charge | Première alerte | Médiane en charge | P95 | Maximum en charge | Sous 5 s en charge |
|---|---:|---:|---:|---:|---:|---:|
| Spark compact | 12 s | 4,459 s | 3,725 s | 5,508 s | 5,981 s | 40/45 |
| Spark compact | 60 s | 4,488 s | 4,189 s | 7,352 s | 9,581 s | 156/225 |
| Spark avec décodage Python | 12 s | 5,187 s | 4,183 s | 6,207 s | 6,824 s | 34/45 |
| Spark avec décodage Python | 60 s | 5,888 s | 4,276 s | 7,672 s | 9,148 s | 145/225 |

Les quatre essais ont retrouvé tous les identifiants attendus et les volumes Kafka exacts. Une opération correcte peut néanmoins arriver trop tard. Lors du premier essai long, un micro-lot a demandé 3,836 s de lecture et 0,207 s pour les règles, la publication et la validation SQLite. L’attente du lot précédent peut donc suffire à dépasser le budget. Les changements de lecture et de décodage ne résolvent pas le délai sur cette VM. Le mode lookup du 16 décembre reste le meilleur résultat Spark sur 12 secondes et n’a pas été mesuré sur une minute dans cette série.

### Incident après les essais Spark

La VM a cessé de répondre lors de la préparation d’un essai complémentaire Kafka direct. Les derniers échantillons disponibles avant le lancement montraient jusqu’à 13 tâches prêtes à s’exécuter pour quatre processeurs virtuels et 52 % de temps CPU noyau. Ces observations ne démontrent pas une cause. Le réseau et VMware Tools sont devenus injoignables, puis les requêtes Kafka ont expiré. Cette tentative ne fournit aucun délai exploitable. Après cet incident, le contrôle préalable a été renforcé pour éviter un nouveau lancement sur une VM déjà saturée. Ces vérifications ne remplacent pas un test d’endurance.

### Reprise et traitement direct par Kafka

Les relevés récupérés après le redémarrage manuel montrent jusqu’à 218 tâches exécutables et 92 % de temps noyau pendant l’incident. La cause reste indéterminée. Les quatre alertes de référence ont été retrouvées sans doublon. Avant chacun des deux nouveaux essais, la moyenne du temps noyau était de 1 % et la file moyenne était vide.

Spark a extrait les moyennes de 500 cartes depuis Iceberg. Les deux fichiers Gold ont la même empreinte SHA-256. Le consommateur Python lit Kafka directement, applique les règles puis publie les alertes. Après acquittement, il valide ensemble les positions de lecture et l’état dans SQLite. Cette variante est réservée aux topics de démonstration. Le flux Spark Structured Streaming d’origine reste disponible.

| Charge | Paiements avec premier envoi | Première alerte | Médiane en charge | P95 en charge | Maximum global | Sous 5 s au total |
|---|---:|---:|---:|---:|---:|---:|
| 12 s | 301 | 160,2 ms | 97,2 ms | 194,4 ms | 260,2 ms | 46/46 |
| 60 s | 1 501 | 151,4 ms | 94,2 ms | 156,1 ms | 331,6 ms | 226/226 |

À 25 paiements par seconde, le contrôle des identifiants et des volumes Kafka confirme les 272 alertes sans manque ni doublon. La mesure va de l’envoi du paiement à la réception de l’alerte Kafka. Elle exclut le démarrage, la préparation Gold et la consultation Cassandra. Le journal KafkaGold.log contient les mesures et les contrôles des partitions. À la fin, 9,1 Gio étaient disponibles et le swap était inutilisé.

## Spark Structured Streaming du 18 décembre

Le premier contrôle de ressources a refusé le lancement avant tout envoi. Le journal initial ne permet pas de déterminer la ressource concernée. La seconde tentative a suivi les mêmes seuils avec un relevé détaillé et une attente limitée à huit contrôles. Les deux essais ont commencé avec 1,25 % puis 1,75 % de temps CPU noyau en moyenne.

Le mode `duo` utilise deux tâches Spark pour lire six partitions Kafka, sans attente de localité. Il initialise la requête sur des topics vides. Le décodage Python, les règles et la gestion de l’état SQLite s’exécutent sur le pilote dans `foreachBatch`. Cette architecture suppose un volume limité par lot. Le démarrage et l’initialisation Gold précèdent l’envoi du premier paiement. Les délais comprennent la publication et la réception Kafka.

| Charge | Paiements | Première alerte | Médiane en charge | P95 en charge | Maximum global | Sous 5 s |
|---|---:|---:|---:|---:|---:|---:|
| 12 s | 301 | 1,582 s | 0,614 s | 1,136 s | 1,582 s | 46/46 |
| 60 s | 1 501 | 1,035 s | 0,677 s | 1,213 s | 1,729 s | 226/226 |
| 300 s | 7 501 | 1,161 s | 1,541 s | 3,721 s | 5,949 s | 1115/1 126 |

Sur cinq minutes, le moteur a démarré en 38,04 s avant l’envoi. À 25,000 paiements par seconde, le consommateur a reçu 1115 des 1 126 alertes sous cinq secondes. Parmi les 500 alertes de rafale, 6 ont atteint ou dépassé le seuil. Parmi les 626 alertes de montant, 5 ont atteint ou dépassé le seuil. Le maximum global atteint 5,949 s. Le journal `Endurance.log` confirme les 7 501 paiements et les 1 126 alertes. La mesure ne couvre ni une journée complète ni le fonctionnement simultané de tous les services.

Le journal `SparkReprise.log` confirme les volumes Kafka sur les six partitions. Sur 60 secondes, le maximum de lecture des 117 lots est de 521 ms, contre 3 836 ms avec le mode compact du 17 décembre. Plusieurs paramètres et la charge de la VM ont changé. On ne peut donc pas isoler l’effet d’un réglage. Le mode reste réservé à la démonstration. Le flux principal conserve sa configuration.

### Dégradation en fin de charge

Le premier groupe de 225 alertes en charge a une médiane de 1,041 s. Le dernier atteint 2,953 s. Entre les 50 premiers lots non vides et les 50 derniers lots, la taille médiane passe de 18 à 43 paiements, la lecture médiane de 233,5 à 519 ms et la médiane du traitement de l’état et de la publication de 45,5 à 186,5 ms.

Le temps noyau des cinq derniers relevés varie de 47 à 53 %. Les 8,9 Gio disponibles et l’absence d’utilisation du swap ne suggèrent pas une saturation mémoire à cet instant. Ces mesures ne permettent pas d’isoler la cause du ralentissement. Pour tester l’hypothèse d’un surcoût de communication Python et Java, comparer deux exécutions du même scénario en ne modifiant que la publication des alertes. Conserver les acquittements Kafka et les contrôles de volumétrie.

### Publication groupée entre Python et Java

Le pilote transmet toutes les alertes du lot à la JVM en un appel et attend chaque acquittement Kafka avant de valider SQLite. L’intervalle demandé à Spark passe de 400 ms à une seconde. Le volume et la cadence du scénario restent inchangés. Les cartes et les règles suivent la même séquence avec de nouveaux identifiants de paiement. Le premier essai groupé commence une minute après le démarrage de la VM. Plusieurs conditions ont donc changé.

Sur 7 501 paiements, le consommateur reçoit les 1 126 alertes prévues. La médiane en charge passe de 1,541 à 0,893 s et le P95 de 3,721 à 1,436 s. Le maximum augmente à 7,421 s. Les 13 retards comprennent six alertes de rafale et sept de montant. La dernière série de 225 alertes tient sous 1,629 s. Le journal `SparkLots.log` situe les retards plus tôt dans la mesure.

Le lot 205 contient 156 paiements contre environ 25 par lot en régime stable. La lecture a pris 649 ms et le traitement avec publication 214 ms. Ces deux durées excluent l’attente avant le lot. On ne peut pas en déduire à quel endroit précis le retard est apparu. L’essai suivant conserve les journaux de reprise pendant la mesure et chronomètre aussi les intervalles entre les appels Python. L’effet du nettoyage des journaux reste une hypothèse.

### Conservation des journaux de reprise Spark

Le troisième essai de cinq minutes demande à Spark de conserver au moins 1 000 lots de journaux de reprise. Les 7 501 paiements et 1 126 alertes sont présents. Parmi ces alertes, 911 arrivent en moins de cinq secondes et 215 dépassent le délai. Le maximum atteint 21,928 s. L’option reste désactivée par défaut.

Dans `MesureFinale.log`, l’attente entre deux traitements Python atteint 5,236 s avant le lot 168. Sur l’essai, la lecture atteint 5,708 s et le traitement avec publication 2,892 s. Les maxima peuvent relever de lots différents. Le temps CPU noyau atteint 58 %. La VM dispose encore de 9,1 Gio de mémoire disponible sans swap utilisé. La charge CPU diffère entre les essais. Les mesures ne permettent pas d’attribuer les retards à la seule politique de conservation.

### Charge après la fin du traitement Spark

Le contrôle avant le lancement du planificateur isolé a relevé successivement 47 %, 53,75 %, 72 % puis 98,5 % de temps CPU noyau. Lors du quatrième relevé, la file atteignait en moyenne 195,75 tâches pour quatre processeurs virtuels. Les contrôles ont bloqué le démarrage du planificateur. La connexion SSH a cessé de répondre. Le problème de charge persiste après la fin de Spark. La cause exacte dans Ubuntu ou sur l’hôte reste indéterminée.

Les deux relevés suivants ont atteint 99,75 % de temps CPU noyau et jusqu’à 258,75 tâches en moyenne. Après cinq minutes, la demande de redémarrage propre a échoué car VMware Tools ne répondait plus. Aucun redémarrage forcé n’a été exécuté par le lanceur.

### Validations restantes

1. Vérifier la stabilité pendant plusieurs heures et mesurer l’effet des autres services sur la latence.
2. Vérifier la reprise du mode direct entre acquittement Kafka et validation SQLite. Une répétition reste possible dans cet intervalle.
3. Observer le premier traitement automatique après minuit UTC avec des paiements sur le flux principal, puis vérifier la reprise du flux après actualisation des moyennes.

## Reprise entre publication et validation locale du 18 décembre

Le test local `test_crash_after_ack_before_commit` prépare cinq paiements, puis lance un processus enfant pour le sixième. Un fichier synchronisé sur disque simule l’acquittement de la publication. Le processus s’arrête immédiatement avant la validation SQLite. À la réouverture, le dernier lot validé est le lot 0 et la position de lecture de la partition 3 reste à 5. Le rejeu du sixième paiement rétablit le compteur à six et la position à 6. Un nouveau rejeu du lot déjà validé ne publie rien.

Les deux publications, avant panne et à la reprise, portent le même `alerte_id`. Un consommateur peut donc recevoir deux messages pour la même alerte. Dans le code Spark, Bronze appelle `dropDuplicates` puis `MERGE` sur cet identifiant. Silver regroupe les indicateurs par paiement et par règle avec un maximum. Cette vérification du code complète le rejeu Iceberg du 16 décembre. La coupure au moment précis d’un acquittement Kafka réel reste à tester.

## Lecture Cassandra et planification

La projection a lu deux fois les 301 paiements depuis Kafka et retrouvé dans le même ordre les 20 plus récents de C0001 sur 25. La comparaison a porté sur les identifiants, et pas seulement sur le nombre de lignes.

La VM est devenue inaccessible pendant Silver lors du premier essai. Le mode allégé regroupe Bronze, Silver, contrôle qualité et Gold dans une seule session Spark. Avec Airflow 2.10.5, les tests manuel et planifié sur `ptdemo01` ont reproduit les dix lignes de référence. Le traitement planifié a terminé le 18 décembre à 17 h 59 UTC. Le journal du noyau signale une réinitialisation de la carte réseau virtuelle quelques secondes avant la fin. La cause des blocages reste inconnue.

Sur `ptmain`, les deux topics étaient vides. Airflow a donc ignoré le calcul du 17 décembre et le contrôle suivant a reconnu la journée déjà traitée. Le 18 décembre à 20 h 15 UTC, le script a vérifié la présence de la règle cron après installation. Toutes les quinze minutes, le lanceur vérifie si le dernier intervalle quotidien nécessite un calcul. Le planificateur se ferme après traitement. Le journal `resultats/installation-airflow.log` couvre l’installation et les deux contrôles, avant le premier déclenchement autonome.

## Évaluation Spark et contrôle hors ligne

Les matrices calculées dans Iceberg Gold sur le premier essai concordent avec le contrôle indépendant en Python. Les étiquettes sont fixées par construction. Ce scénario ne constitue pas une estimation des performances sur du trafic réel.

| Règle | VP | FP | FN | VN | Précision | Rappel |
|---|---:|---:|---:|---:|---:|---:|
| Rafale | 20 | 0 | 0 | 281 | 100 % | 100 % |
| Montant anormal | 26 | 0 | 0 | 275 | 100 % | 100 % |

La précision vaut VP / (VP + FP). Le rappel vaut VP / (VP + FN). Si le dénominateur est nul, le résultat reste indéfini. Le test séparé avec un vrai positif, un faux positif, un faux négatif et un vrai négatif donne 50 % pour chaque indicateur.

## Analyse critique

1. Les résultats parfaits reflètent des cas construits autour des seuils.
2. Une carte très active peut déclencher une fausse alerte de rafale.
3. Une dépense exceptionnelle légitime peut dépasser dix fois la moyenne.
4. Une référence identique pour 500 cartes masque les différences de comportement.
5. Des paiements frauduleux non détectés peuvent augmenter la moyenne future.
6. Écarter toute transaction signalée peut sous-estimer les dépenses normales.
7. Le générateur existant étiquette aussi le début des rafales. Il faut distinguer la participation au groupe et le paiement déclencheur.
8. Les retards supérieurs au watermark peuvent réduire le rappel de la règle temporelle.
9. Une panne entre écriture Kafka et validation du checkpoint peut provoquer une répétition. Le test effectué couvre une panne entre traitements.
10. La prochaine mesure doit comparer démarrage, régime établi et reprise sur le même jeu, puis étendre l’évaluation à des données moins prévisibles.

## Trame de soutenance de cinq minutes

- **0 à 1 min** Présenter le parcours d’un paiement et les deux règles.
- **1 à 2 min** Montrer le checkpoint, les cinq premiers paiements et l’arrêt ciblé de Spark.
- **2 à 3 min** Relier TX6 au compteur 6 et aux quatre alertes retrouvées.
- **3 à 4 min** Expliquer les usages distincts de Cassandra et des couches Iceberg, puis le blocage de Gold en cas d’erreur.
- **4 à 5 min** Présenter les matrices hors ligne, expliquer les limites de la mesure actuelle et préciser les validations distribuées encore nécessaires.
