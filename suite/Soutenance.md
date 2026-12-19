# PayTanja | Démonstration en cinq minutes

## 0:00 – 0:45 · Du paiement à l’alerte

« Nous cherchons à savoir si la sixième opération d’une carte déclenche toujours une alerte après une panne. Nous voulons aussi mesurer le temps réellement perçu par le consommateur. »

Montrer le chemin du paiement. Le producteur Python envoie une clé de carte à Kafka. Spark contrôle les champs et traite les règles. La sortie Kafka associe chaque alerte à un paiement. Les marqueurs de fraude injectée restent réservés à l’évaluation.

## 0:45 – 1:45 · Reprise de l’état

Ouvrir le bilan 9.7. Montrer les 35 transactions et trois alertes avant panne. La sixième transaction de C0100 est publiée pendant l’arrêt. Après reprise, la transaction 36 porte le total à quatre alertes. Le compteur de six prouve que l’historique antérieur à la panne a contribué au résultat.

**Question possible — Une alerte peut-elle apparaître deux fois ?**

Oui. Si une panne survient après la publication et avant le commit, le lot peut être rejoué. L’identifiant déterministe combine la transaction et la règle. Le MERGE Iceberg élimine les doublons portant ce même identifiant. Cela ne dispense pas les autres consommateurs de gérer les doublons.

## 1:45 – 2:35 · Lecture rapide et historique

Montrer les deux lignes TOP20_OK du journal d’intégration. Cassandra partitionne par carte et trie par date décroissante, puis par identifiant. Une fois les 301 événements rejoués, les mêmes 20 opérations ressortent dans le même ordre.

Montrer ensuite les deux exports daily et replay. La série de démonstration contient 301 paiements, distincts des 36 événements du test de reprise. Le total est de 172 750 MAD. Le DAG enchaîne Bronze, Silver, contrôle qualité et Gold.

## 2:35 – 3:45 · Lire le tableau de bord

Ouvrir le fichier dashboard.html. Montrer les six villes, puis les deux lignes d’évaluation. Les 26 montants anormaux et les 20 rafales correspondent aux étiquettes du scénario. Sur la carte active, seules les opérations à partir de la sixième sont étiquetées comme déclencheurs.

**Question possible — Une précision de 100 % est-elle réaliste ?**

Le scénario contrôle les cas positifs et négatifs. La référence de 350 MAD par carte est artificielle. Des dépenses légitimes élevées, des retards et des cartes à forte activité changeraient les résultats. Une validation externe exigerait un autre jeu de données.

## 3:45 – 5:00 · Latence et décision

Montrer la comparaison des essais Spark. À 25 paiements par seconde, les 46 alertes du premier essai et les 226 du deuxième respectent le seuil. Pour les cinq minutes, lire la dernière ligne et préciser le maximum. Le délai va de l’envoi du paiement à la réception de l’alerte dans Kafka. Les mesures incluent la première alerte et excluent le démarrage du moteur.

Expliquer que le 95ᵉ percentile peut masquer des alertes tardives. Comparer les cinq essais de cinq minutes. Avec deux cœurs et des lots de 1,2 s, Spark livre les 1 126 alertes sous cinq secondes avec un maximum de 4,092 s. Le premier essai comptait 11 retards. Le consommateur Python lit Kafka directement avec les moyennes Gold préparées par Spark. Ses 500 alertes de rafale et 626 alertes de montant respectent toutes le seuil. Le maximum atteint 335,82 ms. Le flux principal reste inchangé.

**Question possible — Comment industrialiser le prototype ?**

Séparer les ressources du streaming et des agrégations. Rejouer le débit attendu sur une période prolongée. Prévoir la rotation des moyennes Gold, surveiller le retard Kafka et tester une coupure pendant la publication. Répliquer Cassandra et déplacer les tables Iceberg vers un stockage partagé avant de répartir le traitement sur plusieurs machines.
