# Pedali.ma — Rapport du jalon 1 (Parties 1, 2 et 3)

Écosystème Big Data 2 — EMSI Rabat, 5e année IA & Data Science — binôme : **CHLIBAKH Othmane** et **NABIL Sara**

> Volume visé pour ce jalon : environ 4 pages sur les 10 du rapport final (6 parties).
> Tous les chiffres viennent des exécutions réelles (`rapport/mesures/*.json`, graine 42). Temps : médiane de 3 à 5 exécutions, chaque notebook seul sur le cluster (2 Executors × 2 cœurs).

---

## Partie 1 — Cluster et positionnement de Spark

**Déploiement.** Le fichier `docker-compose.yml` lance six conteneurs sur un réseau commun : Kafka 3.9.1 en mode KRaft (topic `trips`, 3 partitions), un Spark Master 3.5.6, deux Workers (4 cœurs et 2 Go chacun), MinIO (bucket `lake`) et Jupyter, qui sert de Driver PySpark. La SparkSession affiche : Spark **3.5.6**, master `spark://spark-master:7077`, appName `Pedali-Partie1-Cluster`, **`defaultParallelism = 4`** (figures 1 et 2).

![Figure 1 – Spark Master : 2 Workers ALIVE (4 cœurs, 2 Go chacun)](captures/01_spark_master_workers.png)

![Figure 2 – Console MinIO : bucket lake](captures/02_minio_bucket_lake.png)

**Rôles dans notre déploiement**
- **Driver** (conteneur `pedali-jupyter`, UI sur le port 4040) : il exécute le code du notebook, construit le DAG des opérations, le découpe en stages et en tâches, puis envoie ces tâches aux Executors et récupère les résultats (`collect`, `takeOrdered`).
- **SparkContext** : point d'entrée créé par le Driver (encapsulé par la SparkSession). Il s'enregistre auprès du Cluster Manager, demande les ressources (`cores.max=4`, 2 cœurs et 1 Go par Executor) et suit les jobs.
- **Cluster Manager** (`pedali-spark-master`, mode standalone, port 7077) : il connaît les ressources des Workers et répond à la demande de l'application en lançant **un Executor par Worker**. Il n'exécute aucun calcul.
- **Executors** (JVM lancées sur `spark-worker-1` et `spark-worker-2`, 2 cœurs chacun) : ils exécutent les tâches en parallèle (4 tâches simultanées en tout), gardent en mémoire les partitions mises en cache et écrivent les fichiers de shuffle. Pour le code PySpark, chaque Executor démarre des processus Python 3.8. C'est pourquoi le Driver doit utiliser la même version mineure de Python.

**Deux limites de MapReduce que Spark corrige, appliquées à Pedali**
1. **Écritures disque entre chaque étape.** Un job MapReduce écrit sur HDFS entre chaque phase. Nos analyses enchaînent plusieurs calculs sur les mêmes trajets terminés (CA, durées, top 5, jointure). Avec MapReduce, chacun relirait le fichier. Spark garde les données en mémoire (`cache()`) : une fois le cache rempli, chaque agrégation prend environ 0,2 s, contre 4,3 s pour la première lecture depuis S3.
2. **Batch uniquement, et un modèle map/reduce rigide.** Pedali doit suivre les trajets presque en temps réel (Kafka) et analyser un graphe de stations. MapReduce n'offre ni streaming, ni SQL optimisé, ni API graphe. Spark propose un seul moteur pour le batch (RDD et DataFrame), le SQL (Catalyst), le streaming (Structured Streaming, Parties 4 et 5) et les graphes (GraphX et GraphFrames, Partie 6). Une chaîne de traitement complexe devient un DAG optimisé au lieu d'une suite de jobs indépendants.

**Choix techniques à défendre**
- **Python 3.8 sur le Driver.** L'image `apache/spark:3.5.6` fournit Python 3.8.10 aux Workers. Avec un Driver en Python 3.11, la première lambda échouait (`PYTHON_VERSION_MISMATCH`). L'image Jupyter a donc été reconstruite sur `python:3.8-slim-bookworm`. Le notebook 01 vérifie que chaque Executor répond bien en Python 3.8.10.
- **Ressources.** 2 Executors × (2 cœurs, 1 Go). Avec `executor.cores=1`, Spark aurait pu lancer jusqu'à 8 JVM, trop pour 8 Go de RAM. La valeur `defaultParallelism=2` affichée au départ était lue avant l'enregistrement des Executors. Après leur enregistrement, elle vaut 4 (2 × 2 cœurs).
- **Connecteur S3A** (`hadoop-aws 3.3.4` + `aws-java-sdk-bundle 1.12.262`, les versions alignées sur le Hadoop 3.3.4 de Spark), avec `path.style.access=true` et SSL désactivé, car MinIO est servi en HTTP local. Les jars sont intégrés à l'image Jupyter et distribués aux Executors par `spark.jars`.
- **Les données sont lues depuis MinIO, pas depuis `./data`.** Ce dossier n'est monté que dans Jupyter. Sur un cluster, ce sont les Executors qui lisent les fichiers : un chemin local échouerait sur les Workers.

---

## Partie 2 — SparkCore (RDD)

Source : `s3a://lake/bronze/history/trips_history.jsonl`, 50 000 événements du 09/11 au 15/11/2026 (RESERVED 16 847, UNLOCKED 15 960, ENDED 15 918, CANCELLED 891, FAULT_REPORTED 384). La lecture se fait avec `sc.textFile(..., minPartitions=4)` puis `map(json.loads)` et `filter(status == "ENDED")`. Les données sont **brutes** : les doublons sont conservés à ce stade.

**Chiffre d'affaires par ville** (`map` + `reduceByKey`)

| Ville | CA (MAD) | Trajets terminés |
|---|---:|---:|
| Casablanca | 114 023,63 | 5 956 |
| Marrakech | 59 185,71 | 3 632 |
| Rabat | 57 259,36 | 3 453 |
| Tanger | 46 185,24 | 2 877 |
| **Total** | **276 653,94** | **15 918** |

**Durée moyenne (s) par ville et type de véhicule.** Elle est calculée en un seul passage : on agrège des couples `(somme, nombre)` avec `reduceByKey`, et une variante `aggregateByKey` donne le même résultat. On ne fait jamais la moyenne de moyennes partielles, qui serait fausse.

| Ville | BIKE | EBIKE | SCOOTER |
|---|---:|---:|---:|
| Casablanca | 1674,0 | 1273,1 | 1372,3 |
| Marrakech | 1501,5 | 1049,1 | 1077,8 |
| Rabat | 1413,4 | 1044,5 | 1140,7 |
| Tanger | 1417,3 | 1007,0 | 1072,7 |

Le vélo classique est le plus lent dans les quatre villes (environ 25 min, contre 17 min en EBIKE), ce qui reflète les vitesses simulées.

**Top 5 des stations de départ** (`takeOrdered(5, key=(-n, station))`) : S-MAR-002 (168), S-MAR-004 (160), S-MAR-005 (152), S-CAS-001 (147, gare Casa-Voyageurs), S-MAR-001 (137). Les trois premières forment la **boucle touristique A→B→C→A** injectée par le producteur à Marrakech. Ce motif sera retrouvé dans le graphe en Partie 6.

**Lineage et types d'opérations.** `toDebugString()` affiche :
```
(4) PythonRDD[44]                       <- mapValues(round)
 |  MapPartitionsRDD[43]
 |  ShuffledRDD[42] at partitionBy       <- côté lecture du shuffle
 +-(4) PairwiseRDD[41] at reduceByKey    <- frontière de shuffle = nouveau stage
    |  PythonRDD[40]                     <- map (city, price)
    |  PythonRDD[23]  CachedPartitions: 4; MemorySize: 1101.8 KiB
    |  MapPartitionsRDD[1] / HadoopRDD[0] at textFile (s3a://lake/bronze/...)
```
- **Transformations (lazy)** : `textFile`, `map`, `filter`, `mapValues`, `reduceByKey`, `aggregateByKey`, `cache` (simple marquage). Elles n'exécutent rien et ne font qu'enrichir le plan.
- **Actions** : `count`, `collect`, `takeOrdered`. Chacune déclenche un **job**.

**DAG, stages et shuffle** (figures 3 et 4). Le job « P2 - DAG CA par ville » contient **2 stages**, ce que confirme le StatusTracker.
- **Stage 1** (ShuffleMapStage, 4 tâches, une par partition) : `textFile → json.loads → filter → map` sont **pipelinés** dans une même tâche (dépendances étroites), puis viennent la pré-agrégation locale (combiner) et l'écriture des blocs de shuffle.
- **Stage 2** (ResultStage) : les tâches lisent les blocs de shuffle par ville, additionnent les sommes partielles, appliquent `mapValues` et renvoient le résultat au Driver.
- **Le shuffle de `reduceByKey`.** Toutes les valeurs d'une même ville doivent se retrouver dans la même partition. Elles sont donc redistribuées par hachage de la clé, avec écriture disque et transfert réseau entre les Executors. Grâce au combiner, chaque partition n'envoie qu'**une somme par ville** (au plus 4 × 4 enregistrements) au lieu des 15 918 couples. C'est la différence avec `groupByKey`.

![Figure 3 – DAG du job « P2 - DAG CA par ville » : Stage 16 (textFile → map → filter → reduceByKey côté map) puis Stage 17 (lecture du shuffle)](captures/03_dag_partie2.png)

![Figure 4 – Les 2 stages du job 9 : 4 tâches chacun, 15,1 Mo lus, 872 o de shuffle écrits puis relus](captures/04a_job9_stages_partie2.png)

**Tolérance aux pannes par le lineage.** Un RDD est immuable et décrit comment il a été obtenu. Si un Executor tombe (par exemple si l'on arrête `pedali-spark-worker-2`), le Driver ne relance que les tâches des **partitions perdues**, en rejouant leur lignée depuis la source durable (MinIO) ou depuis les sorties de shuffle encore disponibles. Les données intermédiaires n'ont pas besoin d'être répliquées, contrairement à HDFS.

**Qualité des données (constat).** On compte 49 040 couples `(trip_id, status)` uniques, soit **960 doublons** (environ 2 %), dont 15 612 trajets terminés uniques. Le nettoyage est réalisé en couche Silver (Partie 3).

---

## Partie 3 — Spark SQL et DataFrames

**Schémas explicites.** Les deux fichiers sont lus avec un `StructType`, sans inférence, en mode `FAILFAST`. Les types sont `duration_s`/`battery_pct` en int, `distance_km`/`price_mad` en double et `event_time` en timestamp UTC. Ce choix évite une passe de lecture supplémentaire et des types mal devinés. Il fait aussi du schéma un contrat qui fait échouer la lecture au lieu de produire des `null` en silence.

**CA par ville.** L'API DataFrame (`groupBy().agg(sum)`) et le SQL (`createOrReplaceTempView("trips")` puis `spark.sql`) donnent **exactement les mêmes valeurs que le RDD**. Les deux versions produisent le **même plan physique** : Catalyst compile le DataFrame et le SQL de la même façon.

**Jointure trajets terminés × stations** (sur la station de départ). Nombre de trajets et CA (MAD) par type de zone et par ville, extrait :

| zone_type | Casablanca | Marrakech | Rabat | Tanger |
|---|---:|---:|---:|---:|
| centre_affaires | **2310 / 42 973,23** | 882 / 13 240,35 | 1102 / 18 806,32 | 958 / 14 866,22 |
| residentiel | 1702 / 39 559,23 | 897 / 18 609,43 | 1066 / 19 928,51 | 872 / 16 379,14 |
| tourisme | 455 / 6 846,19 | **1221 / 18 743,74** | 334 / 4 575,43 | 321 / 5 079,26 |
| commercial | 859 / 12 019,79 | 180 / 2 133,58 | 352 / 4 601,37 | 181 / 2 337,68 |
| gare | 351 / 6 194,81 | 205 / 2 540,50 | 198 / 2 673,68 | 204 / 2 424,68 |

_(Tableau complet sur 27 lignes dans le notebook 03.)_ Les zones d'affaires et résidentielles concentrent le CA, à cause des flux pendulaires. À Marrakech, c'est le tourisme qui arrive en tête.

**Lecture de `explain(True)` sur la jointure** (figure 5 ; sortie complète dans `rapport/mesures/explain_jointure.txt`)

![Figure 5 – Sortie de explain(True) : plans Parsed, Analyzed, Optimized et Physical](captures/06_explain_jointure.png)
- **Parsed / Analyzed Logical Plan** : l'arbre traduit tel quel (`Filter(status=ENDED)` sous `Join Inner` sous `Aggregate`). L'analyse résout les colonnes et leurs types (`zone_type: string, nb_trajets: bigint...`).
- **Optimized Logical Plan (Catalyst)** :
  - **projection pushdown** : seules 3 colonnes des trajets (`start_station, city, price_mad`) et 2 des stations sont conservées ;
  - **prédicats déduits** : `isnotnull(start_station)` et `isnotnull(station_id)` sont ajoutés, car une jointure interne ignore de toute façon les clés nulles ;
  - le filtre est poussé sous la jointure.
- **Physical Plan** :
  - `FileScan json ... PushedFilters: [IsNotNull(status), EqualTo(status,ENDED)]`, `ReadSchema` réduit à 4 colonnes ;
  - **`BroadcastHashJoin [start_station], [station_id], Inner, BuildRight`** : la table stations (78 Ko, sous le seuil `autoBroadcastJoinThreshold` de 10 Mo) est diffusée à chaque Executor (`BroadcastExchange`), et les trajets ne sont **pas shufflés** pour la jointure ;
  - l'agrégation se fait en deux temps (`partial_count/partial_sum` → `Exchange hashpartitioning` → `HashAggregate` final), comme le combiner du RDD ;
  - les préfixes `*(n)` indiquent le **whole-stage code generation** de Tungsten ;
  - `AdaptiveSparkPlan isFinalPlan=false` avant exécution, puis `true` après, avec `AQEShuffleRead coalesced` : l'AQE a fusionné les 8 partitions de shuffle trop petites.
- **Contre-épreuve** : avec le broadcast désactivé, Spark choisit un **SortMergeJoin** (Exchange et Sort des **deux** côtés). On mesure 0,122 s contre 0,073 s en broadcast.

![Figure 6 – Onglet SQL de la Spark UI : BroadcastExchange des 400 stations vers le BroadcastHashJoin (15 918 trajets), étapes WholeStageCodegen](captures/05a_sql_jointure_broadcast.png)

**UDF `trip_band` contre `when/otherwise`** (trajets terminés bruts) : moyen **7312**, court **4805**, long **3801**, identiques avec les deux versions. Bornes : court < 600 s ; moyen de 600 à 1800 s inclus ; long > 1800 s.

| Version | Médiane sur 5 exécutions | Opérateur du plan physique |
|---|---:|---|
| UDF Python | 0,199 s | `BatchEvalPython` : les lignes sont sérialisées de la JVM vers Python, puis renvoyées |
| `when/otherwise` | 0,136 s | `CASE WHEN` dans le `Project`, compilé par codegen dans la JVM |

La version native est plus rapide (environ ×1,5 ici). L'écart reste faible parce qu'il n'y a que 15 918 lignes en cache : le coût fixe des jobs domine. Il augmente avec le volume, car l'UDF paie un coût **par ligne** (sérialisation et passage entre processus). Surtout, une UDF est une **boîte noire pour Catalyst** : pas de simplification, pas de pushdown, pas de génération de code.

**Couche Silver** (`s3a://lake/silver/trips_history/`, Parquet Snappy, `partitionBy("city")`) (figures 7 et 8)
- `dropDuplicates(["trip_id","status"])` : on passe de 50 000 à **49 040 événements**, dont **15 612 ENDED** (trip_band : moyen 7169, court 4714, long 3729) ;
- enrichissement par la station de départ (`start_district`, `start_zone_type`), avec une jointure *left* en broadcast ;
- un indicateur `end_station_connue` signale **28 trajets terminés** dont la station d'arrivée est absente du référentiel (29 dans les données brutes, dont un doublon). Ces trajets sont **signalés et non supprimés**, car ils seront traités comme des arêtes orphelines en Partie 6 ;
- colonnes `trip_band` et `event_date` ;
- répartition : Casablanca 18 391, Marrakech 11 167, Rabat 10 590, Tanger 8 892. Une requête filtrée sur `city = 'Rabat'` affiche `PartitionFilters: [city = Rabat]` : seul le dossier `city=Rabat/` est lu (**partition pruning**).

![Figure 7 – Couche Silver dans MinIO : un dossier par ville](captures/07_minio_silver_parquet.png)

![Figure 8 – mc ls --recursive local/lake/ : Bronze (JSON) et Silver (Parquet Snappy)](captures/08_mc_ls_lake.png)

**RDD, DataFrame et Dataset** (CA par ville, même source, sans cache, médiane de 3 exécutions)

| API | Temps | Typage | Optimisation |
|---|---:|---|---|
| RDD (Partie 2) | **0,341 s** | objets Python opaques (`dict`), erreurs détectées à l'exécution | aucune : le code s'exécute tel qu'il est écrit, dans des processus Python, avec un parsing JSON complet de chaque ligne |
| DataFrame | **0,068 s** | schéma connu de Spark (colonnes typées), vérifié à l'analyse | Catalyst (pushdown, pruning, choix de la jointure) et Tungsten (format binaire compact, codegen), tout dans la JVM |
| SQL | **0,055 s** | idem DataFrame | même plan que le DataFrame |
| Dataset | n/a en Python | typage statique à la **compilation** (Scala/Java, `Dataset[Trip]`) | Catalyst et Tungsten, avec des encoders. En PySpark, un DataFrame est un `Dataset[Row]` |

Le DataFrame est environ **5 fois plus rapide** que le RDD pour la même agrégation. Le RDD parse les 13 champs JSON de chaque ligne en Python et transfère des objets entre la JVM et Python. Le DataFrame ne lit que les 3 colonnes utiles et filtre dès la lecture, dans du code JVM généré. Le RDD reste utile pour un contrôle fin (partitionnement manuel, données non structurées). Le Dataset ajoute la sécurité de typage à la compilation, ce qui sera utile pour la partie GraphX en Scala.

---

## Captures (dossier `rapport/captures/`)

| Figure | Fichier | Preuve demandée par l'énoncé |
|---|---|---|
| 1 | `01_spark_master_workers.png` | Spark Master UI avec les 2 Workers actifs |
| 2 | `02_minio_bucket_lake.png` | console MinIO avec le bucket `lake` |
| 3 | `03_dag_partie2.png` | DAG Spark UI (Partie 2) |
| 4 | `04a_job9_stages_partie2.png`, `04b_stage16_shuffle_write.png` | stages et shuffle (Partie 2) |
| 5 | `06_explain_jointure.png` | sortie de `explain(True)` (Partie 3) |
| 6 | `05a_sql_jointure_broadcast.png`, `05b_sql_jointure_fin.png`, `05_sql_jointure_broadcast.pdf` | DAG / plan SQL Spark UI (Partie 3) |
| 7 | `07_minio_silver_parquet.png` | Parquet partitionné visible dans MinIO |
| 8 | `08_mc_ls_lake.png` | `mc ls --recursive local/lake/` (Bronze et Silver ; Gold au jalon 2) |
