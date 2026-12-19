<div class="garde">
<div>
<img src="captures/logo_emsi.png" alt="EMSI">
<div class="projet">Projet Écosystème Big Data 2</div>
<h1>Plateforme Big Data pour Pedali.ma</h1>
<div class="sous">Suivi des trajets en temps réel et analyse du réseau de stations<br>avec Apache Spark, Kafka, Delta Lake, GraphFrames et GraphX</div>
</div>
<div class="bloc">
<b>Réalisé par :</b> Othmane CHLIBAKH et Sara NABIL<br>
<b>Classe :</b> 5IADS–7 G2<br>
<b>Filière :</b> Intelligence Artificielle &amp; Data Science<br>
<b>Dépôt Git :</b> github.com/Chlibakh-Othmane/pedali-bigdata
</div>
<div class="bas">Année universitaire 2026–2027</div>
</div>
<div class="saut"></div>

# Sommaire

<ol class="sommaire">
<li>Introduction : le projet en quelques mots</li>
<li>Architecture et environnement technique</li>
<li>Partie 1 — Mise en place du cluster et positionnement de Spark</li>
<li>Partie 2 — Traitement batch avec SparkCore (RDD)</li>
<li>Partie 3 — Spark SQL et DataFrames</li>
<li>Partie 4 — Structured Streaming depuis Kafka</li>
<li>Partie 5 — Pipeline de production Spark–Kafka</li>
<li>Partie 6 — Analyse de graphes avec GraphFrames et GraphX</li>
<li>Problèmes rencontrés et solutions</li>
<li>Conclusion et perspectives</li>
<li>Annexe — Lancement du projet</li>
</ol>

<div class="saut"></div>

# 1. Introduction : le projet en quelques mots

**Pedali.ma** (entreprise fictive) loue des vélos et des trottinettes en libre-service à **Casablanca, Rabat, Marrakech et Tanger**. Chaque trajet passe par plusieurs états : l'usager **réserve** un véhicule (RESERVED), le **déverrouille** (UNLOCKED), puis **termine** son trajet (ENDED). Il peut aussi **annuler** (CANCELLED) ou **signaler une panne** (FAULT_REPORTED). Chaque changement d'état produit un petit message JSON appelé **événement**.

Le but du projet est de construire une **plateforme Big Data** qui analyse ces événements, sans surcharger la base de données de l'application (PostgreSQL) :

- **Kafka** transporte les événements en continu, comme un tapis roulant ;
- **Spark** les traite de façon distribuée (en batch puis en temps réel) ;
- **MinIO** les stocke dans un « lac de données » organisé en trois couches ;
- **GraphFrames et GraphX** analysent le réseau formé par les stations et les trajets.

**Les trois couches du lac de données (architecture « médaillon »)**

| Couche | Contenu | Pourquoi |
|---|---|---|
| **Bronze** | les données brutes, telles qu'elles arrivent | on peut toujours tout recalculer à partir d'elles |
| **Silver** | les données nettoyées (sans doublons), typées, enrichies | base fiable pour toutes les analyses |
| **Gold** | les indicateurs agrégés (chiffre d'affaires, taux de pannes, graphe…) | prêts pour un tableau de bord |

Le projet est découpé en **6 parties**, rendues en deux jalons : le batch (Parties 1 à 3), puis le temps réel et les graphes (Parties 4 à 6). Tous les chiffres de ce rapport proviennent de nos exécutions réelles ; les journaux et mesures sont conservés dans le dossier `rapport/mesures/` du dépôt.

# 2. Architecture et environnement technique

```
producer.py (générateur d'événements)
   │  mode file : historique de 50 000 événements      mode kafka : ~20 événements par seconde
   ▼                                                    ▼
MinIO lake/bronze/history/                         Kafka, topic « trips » (3 partitions)
   │                                                    │
   ▼                                                    ▼
Spark batch (RDD, DataFrames)                      Spark Structured Streaming
   │                                                    ├─► lake/bronze/trips_raw/    (JSON brut)
   ├─► lake/silver/trips_history/ (Parquet)             ├─► lake/silver/trips_clean/  (Parquet)
   │                                                    └─► lake/gold/kpi_*/          (Delta Lake)
   └─► GraphFrames + GraphX ─► lake/gold/graph_analysis/
```

L'ensemble tourne sur un seul PC (8 Go de RAM) grâce à **Docker Compose**, qui lance 6 conteneurs :

| Conteneur | Rôle | Accès |
|---|---|---|
| `pedali-kafka` | Kafka 3.9.1 en mode KRaft (sans ZooKeeper), topic `trips` | port 9092 |
| `pedali-spark-master` | « chef d'orchestre » du cluster Spark (Cluster Manager) | interface web : port 8080 |
| `pedali-spark-worker-1` et `-2` | les deux machines de calcul (4 cœurs, 2 Go chacune) | ports 8081, 8082 |
| `pedali-minio` | stockage objet compatible S3 (bucket `lake`) | console : port 9001 |
| `pedali-jupyter` | notre poste de travail : notebooks et scripts PySpark (le « Driver ») | port 8888, Spark UI 4040 |

**Versions utilisées** : Spark 3.5.6 (Scala 2.12.18), Python 3.8, Kafka 3.9.1, Delta Lake 3.2.1, GraphFrames 0.8.3, connecteur S3A (hadoop-aws 3.3.4). Chaque application Spark utilise **2 Executors de 2 cœurs et 1 Go**, soit 4 cœurs au total : c'est un bon compromis pour un PC de 8 Go.

<div class="saut"></div>

# 3. Partie 1 — Mise en place du cluster et positionnement de Spark

**Objectif.** Déployer l'environnement, créer le bucket `lake` et le topic `trips`, puis vérifier que Spark fonctionne en affichant sa version, son master, le nom de l'application et le nombre de cœurs disponibles.

**Ce que nous avons fait.** Après le déploiement avec Docker Compose, nous avons créé le bucket `lake` avec l'outil `mc` de MinIO et vérifié le topic `trips` (3 partitions). Notre SparkSession affiche :

| Information | Valeur obtenue |
|---|---|
| Version de Spark | 3.5.6 |
| Master | `spark://spark-master:7077` |
| appName | `Pedali-Partie1-Cluster` |
| `sc.defaultParallelism` | **4** (2 Executors × 2 cœurs) |

![Figure 1 – Interface du Spark Master (port 8080) : 2 Workers à l'état ALIVE](captures/01_spark_master_workers.png)

<div class="lire"><b>Comment lire la capture :</b> en haut, « Alive Workers: 2 » confirme que les deux Workers sont connectés au Master. Le tableau « Workers » montre leurs 4 cœurs et 2 Go chacun. Le tableau « Running Applications » liste les programmes Spark en cours d'exécution.</div>

![Figure 2 – Console MinIO (port 9001) : le bucket « lake » qui accueille tout le lac de données](captures/02_minio_bucket_lake.png)

**Les rôles dans un cluster Spark, expliqués simplement.** Une bonne image est celle d'un chantier :

- le **Driver** (notre conteneur Jupyter) est le **chef de chantier** : il lit le programme, le découpe en étapes (*stages*) puis en petites tâches, les distribue et récupère les résultats ;
- le **SparkContext** est le **contrat** entre le chef et l'agence : il se connecte au cluster et demande les ressources (4 cœurs, 1 Go par Executor) ;
- le **Cluster Manager** (le Master) est l'**agence d'intérim** : il attribue des ouvriers à l'application, mais ne calcule rien lui-même ;
- les **Executors** sont les **ouvriers** : lancés sur les Workers, ils exécutent les tâches en parallèle et gardent les données en mémoire.

**Deux limites de MapReduce que Spark corrige, appliquées à notre projet :**

1. **MapReduce écrit sur le disque entre chaque étape.** Or nos analyses enchaînent filtrage, agrégations et jointures sur les mêmes trajets. Spark garde les données **en mémoire** : la première lecture prend 4,3 s, puis chaque calcul sur les trajets gardés en cache ne prend qu'environ 0,2 s.
2. **MapReduce ne fait que du batch.** Pedali a besoin de temps réel (Kafka), de requêtes SQL et d'analyse de graphes. Spark fait **tout cela avec un seul moteur**.

<div class="retenir"><b class="t">À retenir :</b> le Driver planifie, le Cluster Manager attribue les ressources, les Executors calculent. Spark est plus rapide que MapReduce parce qu'il travaille en mémoire, et plus polyvalent parce qu'il couvre le batch, le SQL, le streaming et les graphes.</div>

<div class="saut"></div>

# 4. Partie 2 — Traitement batch avec SparkCore (RDD)

**Objectif.** Manipuler l'API de bas niveau de Spark, les **RDD** (*Resilient Distributed Datasets*), sur un historique de **50 000 événements** (une semaine, du 9 au 15 novembre 2026).

**Ce que nous avons fait, étape par étape :**

1. `sc.textFile(...)` lit le fichier ligne par ligne, puis `json.loads` transforme chaque ligne en dictionnaire Python ;
2. `filter` ne garde que les trajets terminés (statut ENDED) : **15 918 trajets** ;
3. `map` + `reduceByKey` additionne le prix par ville pour obtenir le **chiffre d'affaires** ;
4. la **durée moyenne** par ville et par type de véhicule est calculée en un seul passage ;
5. `takeOrdered` donne le **top 5 des stations de départ**.

**Résultats (tous identiques aux valeurs de référence du sujet) :**

| Ville | Chiffre d'affaires (MAD) | Durée moyenne (s) : vélo / vélo électrique / trottinette |
|---|---:|---|
| Casablanca | 114 023,63 | 1674,0 / 1273,1 / 1372,3 |
| Marrakech | 59 185,71 | 1501,5 / 1049,1 / 1077,8 |
| Rabat | 57 259,36 | 1413,4 / 1044,5 / 1140,7 |
| Tanger | 46 185,24 | 1417,3 / 1007,0 / 1072,7 |

**Top 5 des stations de départ** : S-MAR-002 (168), S-MAR-004 (160), S-MAR-005 (152), S-CAS-001 (147), S-MAR-001 (137). Les trois premières sont à Marrakech : elles forment une **boucle touristique** que le générateur de données a volontairement injectée. Nous la retrouverons dans l'analyse de graphe (Partie 6).

**Pourquoi calculer la moyenne avec des couples (somme, nombre) ?** Spark additionne les valeurs morceau par morceau, d'abord dans chaque partition, puis entre partitions. Or la moyenne de moyennes est fausse : moyenne(moyenne(1, 2), 3) = 2,25, alors que moyenne(1, 2, 3) = 2. On additionne donc séparément les sommes et les nombres, et on divise **à la fin**.

**Transformations et actions.** `textFile`, `map`, `filter` et `reduceByKey` sont des **transformations** : elles ne calculent rien tout de suite, elles ajoutent seulement une étape au plan (*lazy evaluation*). `count`, `collect` et `takeOrdered` sont des **actions** : elles déclenchent réellement le calcul. Spark voit ainsi tout le plan avant d'exécuter, et peut regrouper les étapes.

![Figure 3 – DAG du job « CA par ville » dans la Spark UI : 2 stages reliés par une flèche (le shuffle)](captures/03_dag_partie2.png)

<div class="lire"><b>Comment lire la capture :</b> chaque cadre rouge est un <b>stage</b>. Dans le Stage 16, les étapes de lecture, de filtrage et de « map » sont enchaînées sans échange réseau. La flèche vers le Stage 17 représente le <b>shuffle</b> : les données sont regroupées par ville entre les machines. En bas, « Shuffle Write » et « Shuffle Read » valent seulement 872 octets.</div>

**Le shuffle de `reduceByKey`.** Pour additionner le chiffre d'affaires par ville, toutes les lignes d'une même ville doivent se retrouver au même endroit : c'est le **shuffle**, un échange de données entre machines, qui coupe le traitement en deux stages. Grâce à un pré-calcul local (le *combiner*), chaque partition n'envoie qu'**une somme par ville**, soit 872 octets au lieu de 15 918 lignes.

![Figure 4 – Détail du job : 2 stages de 4 tâches, 15,1 Mo lus, 872 octets échangés](captures/04a_job9_stages_partie2.png)

**Tolérance aux pannes grâce au lineage.** Un RDD ne stocke pas ses données : il connaît sa « recette » (le *lineage*, que l'on affiche avec `toDebugString()`). Si un Executor tombe en panne, Spark refait **uniquement les morceaux perdus** en rejouant cette recette depuis MinIO.

<div class="retenir"><b class="t">À retenir :</b> les transformations sont paresseuses, les actions déclenchent le calcul. <code>reduceByKey</code> provoque un shuffle, qui coupe le traitement en deux stages. Le lineage permet de recalculer seulement ce qui est perdu en cas de panne.</div>

<div class="saut"></div>

# 5. Partie 3 — Spark SQL et DataFrames

**Objectif.** Refaire l'analyse avec l'API structurée (DataFrames et SQL), puis l'enrichir : jointure avec le référentiel des stations, UDF, écriture en Parquet et lecture des plans d'exécution.

**1. Un schéma explicite.** Nous décrivons nous-mêmes le type de chaque colonne (`StructType`) au lieu de laisser Spark le deviner. C'est plus rapide (pas de lecture préalable du fichier pour deviner les types) et plus sûr : avec l'option `FAILFAST`, une ligne mal formée provoque une erreur au lieu d'être remplie de valeurs vides en silence.

**2. Même résultat en DataFrame et en SQL.** Le chiffre d'affaires par ville calculé en DataFrame (`groupBy().agg()`) et en SQL (`spark.sql("SELECT ...")`) donne exactement les mêmes valeurs que les RDD. Les deux versions produisent **le même plan d'exécution**, car elles passent par le même optimiseur, **Catalyst**.

**3. Jointure avec les stations.** En reliant chaque trajet terminé à sa station de départ, on obtient le chiffre d'affaires par type de zone. Exemple : les **centres d'affaires de Casablanca** totalisent **2 310 trajets et 42 973,23 MAD** (valeur de référence retrouvée).

![Figure 5 – Sortie de explain(True) : les 4 plans successifs de l'optimiseur Catalyst](captures/06_explain_jointure.png)

<div class="lire"><b>Comment lire la capture :</b> Catalyst transforme la requête en 4 étapes. Le <b>plan analysé</b> vérifie les colonnes et leurs types. Le <b>plan optimisé</b> ne garde que les colonnes utiles (3 sur 13) et filtre le plus tôt possible. Le <b>plan physique</b> choisit la façon d'exécuter, ici un <b>BroadcastHashJoin</b>, et pousse le filtre <code>status = ENDED</code> jusqu'à la lecture du fichier (<code>PushedFilters</code>).</div>

**Pourquoi un BroadcastHashJoin ?** La table des stations est petite (400 lignes, 78 Ko). Spark en envoie donc **une copie à chaque Executor**, et les 15 918 trajets n'ont pas besoin d'être déplacés. Quand on force l'autre stratégie, le SortMergeJoin, qui trie et déplace les deux tables, le calcul passe de 0,073 s à 0,122 s.

![Figure 6 – Onglet SQL de la Spark UI : la table des stations (en haut) est diffusée vers la jointure](captures/05a_sql_jointure_broadcast.png)

**4. UDF contre fonction native.** Pour classer les trajets en *court* (moins de 10 min), *moyen* (10 à 30 min) et *long* (plus de 30 min), nous avons écrit une **UDF Python**, puis la même logique avec `when/otherwise`. Résultat identique (7 312 moyens, 4 805 courts, 3 801 longs), mais la version native est plus rapide (0,136 s contre 0,199 s). Une UDF oblige Spark à envoyer chaque ligne de la JVM vers Python puis à la récupérer, et Catalyst ne peut pas l'optimiser : c'est une « boîte noire ».

**5. Couche Silver en Parquet.** Les données nettoyées (49 040 événements après suppression des doublons) sont écrites au format **Parquet**, partitionné par ville : un dossier `city=Casablanca/`, un dossier `city=Rabat/`, etc. Une requête sur une seule ville ne lit alors que son dossier (*partition pruning*).

![Figure 7 – Couche Silver dans MinIO : un dossier par ville](captures/07_minio_silver_parquet.png)

**6. RDD, DataFrame ou Dataset ?**

| API | Calcul du CA par ville | Typage | Optimisation |
|---|---:|---|---|
| RDD | 0,341 s | objets Python, erreurs découvertes à l'exécution | aucune |
| DataFrame / SQL | 0,068 s / 0,055 s | schéma vérifié avant l'exécution | Catalyst + Tungsten |
| Dataset (Scala/Java) | — | typé dès la compilation | Catalyst + Tungsten |

Le DataFrame est **environ 5 fois plus rapide** que le RDD : il ne lit que les 3 colonnes utiles et s'exécute en code Java optimisé, alors que le RDD décode les 13 champs JSON de chaque ligne en Python.

<div class="retenir"><b class="t">À retenir :</b> DataFrame et SQL passent par Catalyst, qui optimise la requête. Une petite table est « broadcastée » pour éviter de déplacer la grande. Il vaut mieux éviter les UDF Python quand une fonction native existe.</div>

# 6. Partie 4 — Structured Streaming depuis Kafka

**Objectif.** Passer du batch au **temps réel** : le générateur publie environ 20 événements par seconde dans Kafka, et Spark les traite au fil de l'eau.

**L'idée clé : la « table infinie ».** Spark voit le flux Kafka comme une table à laquelle de nouvelles lignes s'ajoutent sans cesse. Toutes les 10 secondes, il traite les nouvelles lignes : c'est un **micro-batch**. Chaque requête suit le même schéma : **source** (Kafka) → **transformation** (décodage JSON avec `from_json` et le schéma de la Partie 3) → **sink** (destination).

**Ce que nous avons lancé en parallèle :**

| Requête | Destination (sink) | Mode de sortie | Durée d'un micro-batch |
|---|---|---|---:|
| Flux brut | console | **append** : chaque nouvel événement est affiché une fois | ≈ 0,6 s |
| Archivage Bronze | fichiers JSON dans `lake/bronze/trips_raw/` | append, avec un checkpoint dédié | ≈ 1,0 s |
| Comptage ville × statut | console | **complete** : tout le tableau est réaffiché à chaque batch | ≈ 1,8 s |

![Figure 8 – Sink console en mode append : plusieurs micro-batches successifs (Batch 1, Batch 3…)](captures/09a_p4_console_append_batch1.png)

![Figure 9 – Comptage par ville et statut en mode complete, avec le suivi du débit de chaque requête](captures/09c_p4_comptage_complete_suivi.png)

<div class="lire"><b>Comment lire la capture :</b> à chaque nouveau « Batch », le tableau complet est réaffiché avec des compteurs qui augmentent (mode complete). Les lignes <code>[suivi]</code> indiquent, pour chaque requête, le nombre de lignes du batch, le débit d'entrée (événements/s) et la durée de traitement.</div>

![Figure 10 – Couche Bronze : tous les messages Kafka archivés en JSON, par partition](captures/09d_p4_bronze_trips_raw_partitions.png)

**Les trois modes de sortie :**
- **append** n'envoie que les nouvelles lignes, définitives ;
- **update** n'envoie que les lignes dont le résultat a changé ;
- **complete** renvoie tout le résultat à chaque batch, ce qui est réservé aux agrégations.

**Micro-batch ou traitement continu ?**
- Le **micro-batch** (`trigger(processingTime="10 seconds")`) a une latence de l'ordre de la seconde, mais permet toutes les opérations.
- Le **traitement continu** (`trigger(continuous=...)`, que nous avons testé) descend à quelques millisecondes, mais n'accepte que des opérations ligne par ligne, sans agrégation.

**Le watermark : que faire des événements en retard ?** Certains événements arrivent en retard, par exemple quand un téléphone était hors réseau. Le **watermark** fixe une limite : Spark accepte un retard de **10 minutes** au maximum. Au-delà, l'événement est ignoré. Cela permet à Spark de **libérer la mémoire** des anciennes fenêtres, au lieu de les garder indéfiniment.

Pour le démontrer, nous avons injecté deux événements de test, l'un en retard de 5 minutes, l'autre de 15 minutes :

![Figure 11 – Démonstration du watermark : l'événement en retard de 5 min est compté, celui de 15 min est rejeté](captures/10_p4_watermark_retard_15min.png)

<div class="lire"><b>Comment lire la capture :</b> juste avant l'injection, le watermark vaut <b>11:18:49</b> (heure la plus récente vue moins 10 minutes). <span style="color:#1b7f3b"><b>T-RETARD-05MIN</b></span> (heure 11:24:04, après le watermark) est <b>compté</b> dans la fenêtre 11:20–11:25. <span style="color:#c1121f"><b>T-RETARD-15MIN</b></span> (heure 11:14:04, avant le watermark) arrive bien dans Spark, puisqu'il apparaît dans le tableau témoin, mais il est <b>rejeté</b> de l'agrégation.</div>

<div class="retenir"><b class="t">À retenir :</b> le streaming traite une table infinie par micro-batches. Le mode de sortie (append, update, complete) dit ce qu'on envoie à chaque batch. Le watermark accepte les retards jusqu'à 10 minutes et rejette au-delà, ce qui limite la mémoire utilisée.</div>

<div class="saut"></div>

# 7. Partie 5 — Pipeline de production Spark–Kafka

**Objectif.** Produire des indicateurs **fiables et durables** : pas de doublon, pas de perte, même si le programme s'arrête.

**Les étapes du pipeline :**

1. **Nettoyage et dédoublonnage.** Environ 2 % des événements sont envoyés en double. `dropDuplicatesWithinWatermark(["trip_id","status"])` supprime les doublons et, grâce au watermark, oublie les anciennes clés : la mémoire ne grossit pas indéfiniment.
2. **Enrichissement.** Une jointure avec le référentiel des stations ajoute le quartier et le type de zone de la station de départ. On l'appelle « stream-static » : le flux est joint à une table fixe.
3. **Couche Silver.** Les données propres sont écrites en Parquet dans `lake/silver/trips_clean/`, partitionnées par ville et par date.
4. **Fenêtres de temps, par ville :**

| Fenêtre | Principe | Indicateurs calculés |
|---|---|---|
| **Tumbling** (10 min) | des tranches de 10 minutes qui ne se chevauchent pas | trajets terminés, chiffre d'affaires, durée moyenne |
| **Sliding** (10 min, glisse de 5 min) | des tranches de 10 minutes qui se chevauchent | taux de pannes (0,5 à 1,5 %), taux d'annulation (1,2 à 2,8 %) |
| **Session** (5 min d'inactivité) | regroupe les trajets enchaînés d'un même usager | durée de la session et nombre de trajets (12 536 sessions) |

5. **Couche Gold en Delta Lake.** Les indicateurs sont écrits dans des tables **Delta**. Delta ajoute au Parquet un **journal des transactions** : chaque écriture est une version numérotée, et l'on peut consulter l'historique.

![Figure 12 – Table Gold (KPI par ville et par tranche de 10 min) et son historique Delta (DESCRIBE HISTORY)](captures/11_p5_gold_delta_describe_history.png)

<div class="lire"><b>Comment lire la capture :</b> en haut, les indicateurs par ville et par tranche de 10 minutes, par exemple Casablanca de 12:00 à 12:10 avec 1 324 trajets et 21 042 MAD. En bas, <code>DESCRIBE HISTORY</code> liste les versions de la table : une opération <b>MERGE</b> par micro-batch, qui met à jour les lignes existantes et ajoute les nouvelles.</div>

**Arrêt et redémarrage : la preuve qu'on ne perd rien et qu'on ne compte rien deux fois.** Nous avons fait tourner le pipeline 7 minutes, puis nous l'avons **arrêté pendant 2 minutes**, pendant que le générateur continuait d'envoyer des événements, avant de le **redémarrer** :

| Vérification | Résultat |
|---|---|
| Position de lecture à l'arrêt (partitions 0 / 1 / 2) | 814 238 / 810 779 / 816 775 |
| Position de reprise au redémarrage | 814 238 / 810 779 / 816 775 : **exactement la même** |
| Événements produits pendant l'arrêt | 2 664, tous rattrapés dès le premier batch |
| Messages lus / messages attendus | **21 058 / 21 058** : aucune perte |
| Lignes Silver / clés distinctes | **30 299 / 30 299** : aucun doublon |

Ce résultat repose sur le **checkpoint** : un dossier dans lequel Spark note, avant chaque batch, la plage de messages qu'il va lire (`offsets/`), puis note que le batch est terminé (`commits/`). Au redémarrage, il reprend exactement là où il s'était arrêté.

![Figure 13 – Groupes de consommateurs Kafka : aucun groupe Spark, contre un consommateur classique avec son retard (LAG)](captures/12_p5_kafka_consumer_groups.png)

<div class="lire"><b>Comment lire la capture :</b> le groupe <code>pedali-silver</code> n'existe pas dans Kafka. Spark ne confie pas sa position de lecture à Kafka : il la garde dans son checkpoint. À l'inverse, un consommateur Kafka classique apparaît avec sa position (<code>CURRENT-OFFSET</code>), la fin du topic (<code>LOG-END-OFFSET</code>) et son retard (<code>LAG</code>).</div>

**Comment le pipeline garantit le « exactly-once » (chaque événement traité une et une seule fois) :**
1. une **source rejouable** : Kafka garde les messages et peut les relire ;
2. un **checkpoint** : Spark sait exactement quoi relire après une panne ;
3. une **destination idempotente ou transactionnelle** : réécrire le même batch ne crée pas de doublon (journal Parquet, `MERGE` Delta, transactions Delta).

Un sink **console** n'offre pas cette garantie : après une panne, un batch rejoué serait simplement réaffiché une seconde fois.

![Figure 14 – Organisation du lac dans MinIO : couches Bronze, Silver, Gold, checkpoints et journal Delta](captures/13_mc_ls_lake_bronze_silver_gold.png)

<div class="retenir"><b class="t">À retenir :</b> source rejouable, checkpoint et sink transactionnel donnent le « exactly-once ». Après un arrêt de 2 minutes, le pipeline a repris au bon message, sans perte (21 058 / 21 058) et sans doublon (30 299 / 30 299).</div>

<div class="saut"></div>

# 8. Partie 6 — Analyse de graphes avec GraphFrames et GraphX

**Objectif.** Représenter Pedali comme un **graphe** : les **stations** sont les sommets, et chaque **trajet** est une flèche (arête) de la station de départ vers la station d'arrivée. On cherche les stations importantes, les motifs de déplacement et les stations à rééquilibrer.

**Construction du graphe** (à partir de la couche Silver, une semaine de trajets) :
- **400 sommets** (stations) avec leur ville, leur type de zone et leur capacité ;
- 15 612 trajets terminés, dont on retire **28 arêtes orphelines** (station d'arrivée inconnue du référentiel) et **377 boucles** (départ = arrivée, des balades traitées à part) ;
- les 15 207 trajets restants sont regroupés en **10 354 arêtes** pondérées par le nombre de trajets, et en arêtes par **période** de la journée (matin, journée, soir, nuit) pour repérer les trajets domicile-travail.

**Modèle du graphe : schémas des sommets et des arêtes**

| Table | Colonnes (type) | Rôle |
|---|---|---|
| **Sommets** (400 stations) | `id` (string, ex. S-MAR-002), `name`, `district`, `zone_type` (string), `capacity` (int), `latitude`, `longitude` (double), `city` | une station = un sommet ; `id` est la clé utilisée par GraphFrames |
| **Arêtes TRIP agrégées** (12 678 lignes) | `src`, `dst` (string), `period` (matin / journee / soir / nuit), `nb_trajets` (long), `duree_moy_s`, `distance_moy_km` (double), `city` | une flèche départ → arrivée par couple de stations et par période, pondérée par le nombre de trajets |
| **Arêtes GraphX** (15 207 lignes) | `src_vid`, `dst_vid` (long), `src`, `dst`, `city`, `period` | une arête par trajet, avec l'identifiant numérique `VertexId` exigé par GraphX |

Les colonnes `src` et `dst` des arêtes pointent vers l'`id` des sommets : une arête dont l'une des deux extrémités n'existe pas dans les sommets est une **arête orpheline** (28 au total), retirée avant la construction du graphe.

**Recherche de motifs avec GraphFrames.** La fonction `find()` cherche des formes dans le graphe :
- les **allers-retours** `(a)→(b)` puis `(b)→(a)` : 2 252 paires de stations ;
- les **boucles de 3 stations** `(a)→(b)→(c)→(a)` : la première de loin est **S-MAR-002 → S-MAR-004 → S-MAR-005**, avec au moins 108 trajets sur chaque flèche, contre 5 pour la suivante. C'est la **boucle touristique** injectée à Marrakech.

![Figure 15 – Motifs GraphFrames, vérification des scénarios injectés et tournées de camion proposées](captures/14_p6_graphframes_motifs_reequilibrage.png)

**Solde net des stations (arrivées − départs).** Une station au solde négatif se vide, une station au solde positif sature. Par type de zone et par jour, en moyenne :

| Type de zone | Matin | Journée | Soir | Nuit |
|---|---:|---:|---:|---:|
| Résidentiel | −270 | −72 | **+237** | +17 |
| Centre d'affaires | **+258** | +47 | −263 | −29 |

On voit clairement les **trajets domicile-travail** : le matin, les vélos quittent les quartiers résidentiels pour les centres d'affaires, et le soir c'est l'inverse. La station qui se vide le plus est **S-CAS-074** : 0 arrivée pour 108 départs sur la semaine. C'est la station « qui se vide » injectée dans les données.

**GraphX en Scala.** Le même graphe est construit avec l'API GraphX (`Graph(verticesRDD, edgesRDD)`, avec un identifiant numérique par station) pour calculer :
- le **PageRank**, qui mesure l'importance d'une station : elle est importante si beaucoup de trajets y mènent depuis des stations elles-mêmes importantes ;
- les **composantes connexes** : on en trouve **4, une par ville**, puisqu'aucun trajet ne relie deux villes ;
- les **plus courts chemins** vers la gare principale de chaque ville : toute station l'atteint en **1 ou 2 trajets**.

![Figure 16 – GraphX : PageRank des stations, composantes connexes et comparaison avec GraphFrames](captures/15_p6_graphx_pagerank_comparaison.png)

<div class="lire"><b>Comment lire la capture :</b> les stations les plus centrales sont les sites touristiques de Marrakech et les grandes gares. Les deux dernières lignes montrent que GraphX et GraphFrames donnent <b>exactement le même classement</b> (écart de PageRank nul, « Classements identiques : true »).</div>

**GraphFrames ou GraphX ?**

| | GraphFrames (Python) | GraphX (Scala) |
|---|---|---|
| Façon de programmer | DataFrames, recherche de motifs avec `find()` | RDD typés, algorithmes de graphe |
| PageRank (20 itérations) | 5,67 s | 5,62 s |
| Degrés des stations | 0,69 s | 0,03 s |
| Résultats | identiques | identiques |

GraphFrames est plus simple à utiliser avec les DataFrames et idéal pour les motifs ; GraphX est plus rapide sur les opérations de base.

![Figure 17 – Réseau de Marrakech : la taille d'une station correspond à son PageRank, l'épaisseur d'un trait au nombre de trajets, et la boucle touristique est en rouge](captures/p6_reseau_marrakech.png)

**Recommandations de rééquilibrage.** Une station est signalée si, en moyenne par jour et sur une période, elle perd ou gagne **au moins 20 % de sa capacité**. La priorité est haute si la station est très centrale (PageRank élevé). Résultat :
- **15 alertes**, par exemple réapprovisionner S-CAS-074 le matin et en journée, ou délester des centres d'affaires de Tanger et Marrakech le matin ;
- **24 tournées de camion** proposées, en associant chaque station en manque à la station en excès la plus proche dans la même ville. Exemple : S-CAS-023 → S-CAS-074, environ 4 vélos par jour sur 5,9 km.

**Exports Parquet.** Tous les résultats sont écrits en Parquet dans `lake/gold/graph_analysis/`, dans un dossier par **type de résultat** (sommets, arêtes, motifs, corridors, solde net, PageRank, métriques GraphX, alertes, tournées), puis un sous-dossier par **ville**. Un tableau de bord peut ainsi lire directement, par exemple, les alertes de Marrakech sans parcourir le reste.

![Figure 18 – Exports Parquet du graphe dans MinIO (12 types de résultats, partitionnés par ville) et schémas réels des sommets et des arêtes](captures/16_p6_graph_exports_schemas.png)

<div class="lire"><b>Comment lire la capture :</b> la première commande liste les 12 types de résultats exportés ; la deuxième montre le partitionnement par ville (<code>city=Casablanca/</code>, <code>city=Marrakech/</code>…) ; la troisième, les fichiers Parquet compressés (Snappy) d'un résultat. En bas, <code>printSchema()</code> affiche le schéma réel des sommets et des arêtes lus depuis ces exports.</div>

<div class="retenir"><b class="t">À retenir :</b> l'analyse de graphe retrouve les trois scénarios cachés dans les données : la station qui se vide (S-CAS-074), la boucle touristique de Marrakech et les flux domicile-travail. GraphX et GraphFrames donnent des résultats identiques.</div>

<div class="saut"></div>

# 9. Problèmes rencontrés et solutions

| Problème | Cause | Solution |
|---|---|---|
| Erreur `PYTHON_VERSION_MISMATCH` | Jupyter en Python 3.11, Workers Spark en Python 3.8 | image Jupyter reconstruite en Python 3.8 |
| Spark ne pouvait pas lire MinIO | connecteur S3A absent | jars `hadoop-aws` et `aws-java-sdk-bundle` ajoutés à l'image |
| Fichiers locaux illisibles par les Workers | le dossier `data/` n'existe que dans le conteneur Jupyter | toutes les lectures passent par MinIO (`s3a://lake/...`) |
| Spark UI inaccessible depuis Windows | port 4040 non publié | ports 4040 à 4042 ajoutés à Docker Compose |
| Notebooks bloqués en « WAITING » | plusieurs notebooks ouverts occupaient les 8 cœurs | règle : un seul notebook allumé à la fois |
| Watermark resté à zéro | Catalyst avait placé un filtre avant le watermark | filtrage déplacé après l'agrégation |
| Premier micro-batch de 2,4 millions de messages | lecture depuis le début d'un topic très rempli | lecture depuis la mise en service et plafond de 5 000 messages par batch |
| Disque C: plein (0 octet libre) | disque virtuel Docker de 45 Go | disque Docker déplacé vers D: |

# 10. Conclusion et perspectives

Ce projet nous a permis de construire une plateforme Big Data complète et fonctionnelle, de la collecte des événements jusqu'à l'analyse de graphe :

- **Batch** : toutes les valeurs de référence du sujet sont retrouvées (chiffre d'affaires, durées, top 5, dédoublonnage, jointure), et le DataFrame s'est montré environ 5 fois plus rapide que le RDD.
- **Temps réel** : le streaming traite environ 20 événements par seconde avec des micro-batches de 1 à 2 secondes, et le watermark gère les retards.
- **Fiabilité** : le pipeline reprend après un arrêt sans perte ni doublon (exactly-once).
- **Graphes** : l'analyse retrouve les trois scénarios cachés et propose des tournées de rééquilibrage concrètes.

**Limites** : tout tourne sur un seul PC de 8 Go, donc sans haute disponibilité, et le PageRank ne tient pas compte de la capacité des stations.
**Perspectives** : un vrai tableau de bord branché sur la couche Gold, un cluster Kafka et Spark sur plusieurs machines, et une pondération du rééquilibrage par la capacité et l'heure.

# 11. Annexe — Lancement du projet

Le code, les notebooks, les mesures et toutes les captures sont disponibles dans le dépôt `github.com/Chlibakh-Othmane/pedali-bigdata`. Commandes principales :

```powershell
docker compose up -d                                    # démarre les 6 conteneurs
# Générateur en temps réel (20 événements/s)
docker exec -d -w /home/jovyan/work pedali-jupyter sh -c "python scripts/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json"
# Parties 1 à 3 : notebooks dans JupyterLab (http://localhost:8888, token pedali123)
# Partie 4
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie4_streaming.py --demo watermark --duree 100
# Partie 5
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape reprise
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape gold
# Partie 6
docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie6_graphframes.py
docker exec -w /home/jovyan/work pedali-jupyter sh scripts/partie6_graphx.sh
```
