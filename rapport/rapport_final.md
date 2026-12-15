# Pedali.ma — Plateforme Big Data de mobilité partagée

Écosystème Big Data 2 — EMSI Rabat, 5e année IA & Data Science — binôme : **CHLIBAKH Othmane** et **NABIL Sara**

Dépôt : `github.com/Chlibakh-Othmane/pedali-bigdata` — Spark 3.5.6 (Scala 2.12.18), Kafka 3.9.1 (KRaft), Delta Lake 3.2.1, GraphFrames 0.8.3

> Chaîne : `producer.py` → Kafka `trips` (3 partitions) → Spark (1 Master, 2 Workers × 4 cœurs / 2 Go, Driver = Jupyter) → MinIO `lake/` (Bronze → Silver → Gold).
> Tous les chiffres viennent d'exécutions réelles (`rapport/mesures/`, graine 42 pour l'historique). Applications : 2 Executors × (2 cœurs, 1 Go).

## 1. Cluster et positionnement (Partie 1)

Docker Compose déploie Kafka, le Master, deux Workers, MinIO et Jupyter. La SparkSession affiche Spark **3.5.6**, master `spark://spark-master:7077`, `defaultParallelism = 4`. Le Master montre **2 Workers ALIVE** (figure 1) et MinIO le bucket `lake`.

- **Driver** (conteneur Jupyter, UI 4040) : construit le DAG, le découpe en stages et tâches, collecte les résultats.
- **SparkContext** : point d'entrée ; s'enregistre auprès du Master et demande les ressources (`cores.max=4`, 2 cœurs et 1 Go par Executor).
- **Cluster Manager** (Master standalone) : attribue un Executor par Worker ; ne calcule rien.
- **Executors** : exécutent les tâches (4 en parallèle), gardent le cache, écrivent le shuffle ; lancent les processus Python 3.8.

**Limites de MapReduce corrigées.** (1) Écriture disque entre chaque étape : nos analyses enchaînent filtrage, agrégations et jointures ; Spark garde les trajets en mémoire (première lecture 4,3 s, puis ≈ 0,2 s par agrégation en cache). (2) Batch seulement : Pedali a besoin de quasi temps réel (Kafka), de SQL optimisé et de graphes, qu'un seul moteur Spark couvre.

**Choix techniques.** Driver aligné sur **Python 3.8** (celui des Workers `apache/spark:3.5.6`, sinon `PYTHON_VERSION_MISMATCH`) ; connecteurs (S3A, Kafka, Delta, GraphFrames) intégrés à l'image et distribués par `spark.jars` ; toutes les lectures passent par MinIO (S3A), car les Executors n'ont pas accès au disque du Driver.

![Figure 1 – Spark Master : 2 Workers ALIVE (4 cœurs, 2 Go chacun)](captures/01_spark_master_workers.png)

## 2. SparkCore et RDD (Partie 2)

`sc.textFile` + `json.loads` sur 50 000 événements (Bronze), `filter` ENDED (15 918), puis :

| Ville | CA (MAD) | Durée moy. BIKE / EBIKE / SCOOTER (s) |
|---|---:|---|
| Casablanca | 114 023,63 | 1674,0 / 1273,1 / 1372,3 |
| Marrakech | 59 185,71 | 1501,5 / 1049,1 / 1077,8 |
| Rabat | 57 259,36 | 1413,4 / 1044,5 / 1140,7 |
| Tanger | 46 185,24 | 1417,3 / 1007,0 / 1072,7 |

Durée moyenne en un seul passage : couples `(somme, nombre)` avec `reduceByKey` (et `aggregateByKey`), car la moyenne de moyennes partielles est fausse. **Top 5** (`takeOrdered`) : S-MAR-002 (168), S-MAR-004 (160), S-MAR-005 (152), S-CAS-001 (147), S-MAR-001 (137) ; les trois premières forment la boucle touristique injectée.

**Lineage, DAG, shuffle.** `textFile`, `map`, `filter`, `reduceByKey` sont des transformations *lazy* ; `count`, `collect`, `takeOrdered` sont des actions qui lancent un job. Le job « CA par ville » a **2 stages** (figure 2) : `reduceByKey` est une dépendance large, donc un shuffle. Grâce au combiner, seuls **872 octets** traversent le réseau (une somme par ville et par partition). **Tolérance aux pannes** : un RDD connaît sa recette ; si un Executor tombe, seules les partitions perdues sont recalculées depuis MinIO.

![Figure 2 – DAG du job « P2 - DAG CA par ville » : 2 stages séparés par le shuffle de reduceByKey](captures/03_dag_partie2.png)

## 3. Spark SQL et DataFrames (Partie 3)

Schémas `StructType` explicites (`mode=FAILFAST`) : pas de passe d'inférence, types garantis. Le CA par ville en DataFrame et en SQL donne les mêmes valeurs que le RDD, avec **le même plan physique**. Jointure trajets ENDED × stations : centre_affaires/Casablanca = **2 310 trajets, 42 973,23 MAD**.

**`explain(True)`** (figure 3) : le plan optimisé par Catalyst ne garde que 3 colonnes sur 13 (*projection pushdown*), ajoute `isnotnull` sur les clés et pousse `status = ENDED` jusqu'au lecteur (`PushedFilters`). La stratégie physique est un **BroadcastHashJoin** : les 400 stations (78 Ko < 10 Mo) sont copiées sur chaque Executor, et les trajets ne sont pas shufflés. Un SortMergeJoin forcé prend 0,122 s contre 0,073 s.

**UDF vs `when/otherwise`** : 7 312 moyens, 4 805 courts, 3 801 longs. L'UDF (`BatchEvalPython`, sérialisation JVM ↔ Python, boîte noire pour Catalyst) prend 0,199 s ; l'expression native, compilée par Tungsten, 0,136 s.
**Silver** : `dropDuplicates(["trip_id","status"])` → 49 040 événements, enrichis (zone de départ, `trip_band`), Parquet partitionné par `city` (*partition pruning*).

| API | CA par ville | Typage | Optimisation |
|---|---:|---|---|
| RDD | 0,341 s | objets Python, erreurs à l'exécution | aucune |
| DataFrame / SQL | 0,068 / 0,055 s | schéma vérifié à l'analyse | Catalyst + Tungsten |
| Dataset | (Scala/Java) | typage à la compilation | Catalyst + Tungsten + encoders |

![Figure 3 – Plan SQL de la jointure : BroadcastExchange des 400 stations vers le BroadcastHashJoin](captures/05a_sql_jointure_broadcast.png)

## 4. Structured Streaming depuis Kafka (Partie 4)

`producer.py --mode kafka --rate 20` publie environ 20 événements/s. `spark.readStream.format("kafka")` expose le topic comme une **table infinie** (key, value, partition, offset, timestamp) ; `from_json` applique le schéma de la Partie 3. Trois requêtes tournent en parallèle, avec un micro-batch toutes les 10 s :

| Requête | Sink / mode | Durée médiane d'un batch | Rôle |
|---|---|---:|---|
| `brut_console` | console, **append** | 0,6 s | chaque événement affiché une fois |
| `bronze_trips_raw` | JSON `lake/bronze/trips_raw/`, checkpoint dédié | 1,0 s | flux brut, rejouable (1 113 messages en 40 s, partitions 0, 1, 2) |
| `comptage_complete` | console, **complete** | 1,8 s | table ville × statut réémise en entier |

Débit observé : environ 18 événements/s en entrée, 100 à 300 lignes/s traitées. La latence (de la réception à la sortie) est donc inférieure à un intervalle de déclenchement, soit ≤ 10 s + 1 à 2 s.

**Modèle source → transformation → sink.** Chaque micro-batch ajoute de nouvelles lignes à la table infinie ; Spark exécute la requête de façon **incrémentale** et ne garde que l'état nécessaire (les compteurs). Modes de sortie : **append** (seulement les nouvelles lignes, définitives), **update** (les lignes de résultat modifiées), **complete** (tout le résultat à chaque batch ; réservé aux agrégations). **Micro-batch** (`trigger(processingTime="10 seconds")`) : latence de l'ordre de la seconde, toutes les opérations sont permises. **Continu** (`trigger(continuous="2 seconds")`, testé) : latence de l'ordre de la milliseconde, mais seulement des opérations ligne à ligne, sans agrégation.

**Watermark de 10 minutes : exemple tiré de nos logs.** Fenêtres de 5 min par ville, `withWatermark("event_time", "10 minutes")`. Le watermark vaut `max(event_time vu) − 10 min` = **11:18:49** quand on injecte deux événements de test à 11:29:04 :

| Événement | event_time | Retard | Résultat |
|---|---|---:|---|
| `T-RETARD-05MIN` | 11:24:04 | 5 min | > watermark : **agrégé** dans la fenêtre 11:20–11:25 |
| `T-RETARD-15MIN` | 11:14:04 | 15 min | < watermark : reçu (il apparaît dans la requête témoin) mais **rejeté** de l'agrégation, avec `numRowsDroppedByWatermark = 1` |

Un événement en retard de 15 minutes arrive donc après que son état a été finalisé et purgé : il est ignoré, ce qui borne la mémoire de l'état. Piège rencontré : un filtre placé avant l'agrégation est poussé par Catalyst **sous** le watermark, qui ne voit plus le flux réel et reste à 0. On filtre donc après l'agrégation.

## 5. Pipeline de production Spark–Kafka (Partie 5)

Le pipeline (`scripts/partie5_pipeline.py`) lit Kafka avec `maxOffsetsPerTrigger = 5000` (un retard se rattrape en plusieurs batches de taille raisonnable) et un micro-batch toutes les 15 s. Il alimente quatre requêtes, chacune avec son checkpoint dans `lake/checkpoints/` :

1. **Nettoyage et dédoublonnage** : filtre des JSON invalides, `withWatermark("event_time", "10 minutes")`, puis `dropDuplicatesWithinWatermark(["trip_id","status"])`. L'état de chaque clé est purgé dès que le watermark dépasse son `event_time` (+ 10 min), là où `dropDuplicates` seul garderait toutes les clés indéfiniment.
2. **Enrichissement** : jointure **stream-static** (left, broadcast) avec les 400 stations (`start_district`, `start_zone_type`), puis `trip_band` et `event_date`.
3. **Silver** : Parquet `lake/silver/trips_clean/`, partitionné `city/event_date`. Le sink fichier est exactly-once grâce à son journal `_spark_metadata`.
4. **Fenêtres** par ville :
   - *tumbling* 10 min : trajets terminés, CA, durée moyenne (Casablanca de 12:00 à 12:10 : 1 323 trajets, 21 033,17 MAD, 1 135,5 s) ;
   - *sliding* 10 min / 5 min : taux de pannes de 0,5 à 1,5 %, d'annulation de 1,2 à 2,8 % ;
   - *session* (`session_window`, 5 min d'inactivité, par `user_id`) : 12 536 sessions, avec leur durée et le nombre de trajets enchaînés.
5. **Gold Delta** : la fenêtre tumbling est écrite dans `lake/gold/kpi_city_10min/` par `foreachBatch` + **`MERGE`** sur (ville, début de fenêtre). En mode *update*, les KPI sont à jour à chaque batch. La sliding est écrite de la même façon ; les sessions passent par le sink Delta natif (*append*). Relecture batch : `spark.read.format("delta")`. `DESCRIBE HISTORY` liste **88 versions**, une opération `MERGE` par micro-batch, avec ses métriques.

**Reprise après arrêt (offsets et groupes de consommateurs).** Le pipeline tourne 7 minutes, puis est **arrêté** pendant 2 minutes, le producteur continuant d'écrire (≈ 2 400 messages), puis il est **redémarré** depuis les mêmes checkpoints :

| Preuve | Mesure |
|---|---|
| Fin du dernier batch avant l'arrêt (partitions 0 / 1 / 2) | 814 238 / 810 779 / 816 775 |
| Début du 1er batch après le redémarrage (`offsets/65`) | 814 238 / 810 779 / 816 775 : **identique** |
| Messages rattrapés par ce 1er batch | 2 664 (produits pendant l'arrêt) |
| Messages lus au total / attendus d'après les offsets | **21 058 / 21 058** : aucune perte |
| Silver : lignes / clés `(trip_id, status)` distinctes | **30 299 / 30 299** : aucun doublon |

`checkpoints/silver_trips_clean/offsets/N` contient, pour le batch N, les offsets de fin par partition et le watermark ; `commits/N` atteste que le batch a été validé. `kafka-consumer-groups.sh --list` ne montre **aucun groupe Spark**. Spark lit les partitions en `assign()` et ne committe rien dans Kafka : sa source de vérité est le checkpoint. Un consommateur classique (`pedali-consumer-classique`, 3 000 messages lus) apparaît au contraire avec `CURRENT-OFFSET`, `LOG-END-OFFSET` et `LAG`, car ses offsets sont stockés par Kafka.

**Exactly-once.** Il repose sur trois éléments :
- une **source rejouable** : Kafka relit n'importe quelle plage d'offsets ;
- un **checkpoint** : les offsets de chaque batch sont écrits *avant* son traitement (`offsets/`), puis validés *après* (`commits/`) ; après une panne, le batch non validé est rejoué à l'identique ;
- un **sink idempotent ou transactionnel** : le sink fichier Parquet ignore un batch déjà présent dans `_spark_metadata`, le `MERGE` Delta réécrit les mêmes valeurs pour les mêmes clés, et chaque écriture Delta est une transaction atomique.

Un **sink console n'offre pas cette garantie** : il n'est ni transactionnel ni idempotent. Un batch rejoué après une panne est simplement réaffiché, ce qui donne des doublons en sortie, et rien n'est conservé.

## 6. Analyse de graphes : GraphFrames et GraphX (Partie 6)

**Modèle.** Sommets = 400 stations (`id`, ville, type de zone, capacité). Arêtes TRIP orientées départ → arrivée, issues de la couche Silver (15 612 trajets terminés d'une semaine). Sont exclues **28 arêtes orphelines** (arrivée hors référentiel) ; les **377 boucles** (départ = arrivée, balades) sont traitées à part. Il reste 15 207 trajets, agrégés en **10 354 arêtes** (`nb_trajets`, durée et distance moyennes), et en 12 678 arêtes par **période** (matin 6 h–10 h, journée, soir 16 h–20 h, nuit). Contrôles : 0 arête orpheline, 0 arête entre deux villes ; Casablanca 140 sommets / 4 111 arêtes, Marrakech 90 / 2 205, Rabat 90 / 2 269, Tanger 80 / 1 769.

**Motifs GraphFrames (`find`).** Allers-retours `(a)-[e1]->(b); (b)-[e2]->(a)` : 2 252 paires (0,21 s). Boucles de 3 stations `(a)->(b)->(c)->(a)` : 34 611 (0,34 s). La première est **S-MAR-002 → 004 → 005**, avec au moins 108 trajets sur chacune de ses arêtes, contre 5 pour la suivante. Ce sont aussi les 3 seuls **corridors** au-dessus de 25 trajets.

**Degrés pondérés et solde net** (arrivées − départs, somme de `nb_trajets`) :

| | Matin | Journée | Soir | Nuit |
|---|---:|---:|---:|---:|
| Résidentiel (solde/jour) | −270,1 | −72,3 | +237,1 | +17,3 |
| Centre d'affaires (solde/jour) | +258,3 | +46,6 | −263,3 | −29,4 |

Les **flux pendulaires** sont nets : les quartiers résidentiels se vident le matin et se remplissent le soir. La source n°1 du réseau est **S-CAS-074** : 0 arrivée et 108 départs, soit −77 % de sa capacité par jour. C'est la station « qui se vide » injectée. Les puits principaux sont S-CAS-128, S-CAS-005 et S-MAR-087.

**GraphX (Scala)** : `Graph(verticesRDD, edgesRDD)` avec un `VertexId` Long unique (`row_number` sur `station_id`), une arête par trajet (multigraphe, donc pondéré par le nombre de trajets). `connectedComponents` trouve **4 composantes, une par ville**. `ShortestPaths` vers la gare principale de chaque ville (S-CAS-001, S-MAR-001, S-RAB-001, S-TNG-001) : toute station l'atteint en **1 ou 2 trajets**. PageRank (20 itérations, saut 0,15) : S-MAR-004 (3,53), S-MAR-002 (3,47), S-CAS-002 (3,30), S-MAR-001 (3,25), S-RAB-001 (3,12).

| Sur le même graphe | GraphFrames (PySpark) | GraphX (Scala) |
|---|---|---|
| API | DataFrames, motifs déclaratifs `find()` | RDD typés, `Graph[VD, ED]`, Pregel |
| PageRank 20 itérations | 5,67 s | 5,62 s (3,60 s seul sur le cluster) |
| Degrés | 0,69 s | 0,03 s |
| Résultats | identiques : écart de PageRank ≤ 10⁻⁴, mêmes degrés, même top 10 à Marrakech, somme = 400 (N) des deux côtés | |

GraphFrames s'appuie sur GraphX pour PageRank, d'où les résultats identiques. Son avantage est la jointure naturelle avec les DataFrames et les motifs ; GraphX est plus rapide sur les opérations élémentaires (pas de passage par Catalyst) et typé. **Ce que mesure la centralité** : PageRank mesure l'attractivité et le rôle de correspondance (gares, sites touristiques). Ses limites : il ignore la durée, la capacité et l'heure, et la boucle touristique gonfle artificiellement le score de ses trois stations.

**Rééquilibrage.** Seuils : |solde net moyen par jour et par période| ≥ **20 % de la capacité** ; priorité haute si PageRank ≥ 3e quartile ; corridor si ≥ 25 trajets par semaine. Résultat : **15 alertes** (station × période), par exemple réapprovisionner S-CAS-074 (matin et journée), S-CAS-027 et S-MAR-037 (soir) ; délester S-MAR-052, S-MAR-082, S-TNG-026 et S-TNG-046 (matin, priorité haute). Un appariement glouton dans la même ville et la même période, du plus excédentaire au plus proche, propose **24 tournées**, par exemple S-CAS-023 → S-CAS-074 (≈ 4,1 vélos/jour, 5,9 km), S-TNG-026 → S-TNG-034 (1,3 km), S-MAR-008 → S-MAR-037 (1,2 km).

Exports : `lake/gold/graph_analysis/type_resultat=<sommets | aretes_par_periode | motif_aller_retour | motif_boucle_3 | corridors | solde_net_periode | pagerank_graphframes | graphx_metriques | alertes_reequilibrage | tournees_camions>/city=…/`.

![Figure 4 – Réseau de Marrakech : taille = PageRank, épaisseur = nombre de trajets, en rouge les corridors (boucle touristique)](captures/p6_reseau_marrakech.png)

## 7. Bilan et limites

Toutes les valeurs de référence du jalon 1 sont retrouvées. Le streaming tient environ 20 événements/s avec moins de 2 s de traitement par micro-batch, et les trois scénarios injectés sont détectés par l'analyse de graphe. Limites : un seul Driver et un PC de 8 Go (pas de haute disponibilité) ; checkpoints sur S3A sans renommage atomique (acceptable pour MinIO mono-nœud) ; fenêtres de session analysées avec un watermark court (3 min) pour la démonstration ; PageRank non pondéré par la capacité.
**Versions** : Spark 3.5.6, Scala 2.12.18, Python 3.8, Java 11 (Workers) / 17 (Driver), Kafka 3.9.1, kafka-clients 3.4.1, hadoop-aws 3.3.4, Delta Lake 3.2.1, GraphFrames 0.8.3-spark3.5-s_2.12. GraphFrames est ajouté par `spark.jars` (jar) et `PYTHONPATH` (module Python extrait du jar) ; GraphX se lance avec `scripts/partie6_graphx.sh` (`spark-shell -i partie6_graphx.scala`).
