# Pedali.ma — Plateforme Big Data (Écosystème Big Data 2, EMSI 5e année)

Binôme : **CHLIBAKH Othmane** et **NABIL Sara**

Plateforme Big Data pour un service de vélos et trottinettes en libre-service
(Casablanca, Rabat, Marrakech, Tanger) : Kafka → Spark → MinIO (Bronze / Silver / Gold).

**Jalon 1** : Parties 1 à 3 (cluster, RDD, Spark SQL / DataFrames).
**Jalon 2** : Parties 4 à 6 (Structured Streaming, pipeline Delta Lake, GraphFrames / GraphX).
Rapports : [`rapport/Rapport_Pedali_CHLIBAKH_NABIL.pdf`](rapport/Rapport_Pedali_CHLIBAKH_NABIL.pdf)
(version détaillée, 21 pages, captures commentées) et
[`rapport/rapport_final.pdf`](rapport/rapport_final.pdf) (version courte, 7 pages).

## Architecture

```
producer.py --mode kafka ──► Kafka trips (3 partitions) ──► Structured Streaming
     │                                                    ├─► lake/bronze/trips_raw/      JSON brut      (P4)
     │                                                    ├─► lake/silver/trips_clean/    Parquet city/date (P5)
     │                                                    └─► lake/gold/kpi_city_10min/   Delta (MERGE)  (P5)
     │                                                        lake/gold/kpi_city_sliding/, user_sessions/
     └─ mode file ─► lake/bronze/history/ ─► RDD / DataFrames ─► lake/silver/trips_history/ (P2-P3)
                                                                  └─► GraphFrames + GraphX ─► lake/gold/graph_analysis/ (P6)
Checkpoints : lake/checkpoints/<requête>/
```

## Parties 4 à 6 : lancement (PowerShell, racine du projet)

```powershell
# Producteur temps réel (20 événements/s), en arrière-plan dans le conteneur Jupyter
docker exec -d -w /home/jovyan/work pedali-jupyter sh -c "python scripts/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json > /tmp/producer.log 2>&1"

# Partie 4 : console (append) + Bronze JSON + comptages (complete) ; watermark ; mode continu
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie4_streaming.py --demo console --duree 70
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie4_streaming.py --demo watermark --duree 100
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie4_streaming.py --demo continu --duree 25

# Partie 5 : pipeline + arrêt 2 min + reprise (preuve exactly-once), puis relecture Gold et DESCRIBE HISTORY
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape reprise --duree 420 --pause 120
docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape gold
docker exec pedali-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list

# Partie 6 : GraphFrames (PySpark) puis GraphX (Scala, spark-shell)
docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie6_graphframes.py
docker exec -w /home/jovyan/work pedali-jupyter sh scripts/partie6_graphx.sh

# Arrêter le producteur
docker exec pedali-jupyter pkill -f producer.py
```

Les sinks console écrivent sur la sortie du Driver : lancer ces démonstrations dans un
terminal (`docker exec -it`), pas dans un notebook. Mesures et journaux : `rapport/mesures/`.

| Service | Image | Ports (hôte) | Rôle |
|---|---|---|---|
| `pedali-kafka` | `apache/kafka:3.9.1` (KRaft) | 9092, 29092 | bus de messages, topic `trips` |
| `pedali-spark-master` | `apache/spark:3.5.6` | 7077, **8080** (UI) | Cluster Manager standalone |
| `pedali-spark-worker-1/2` | `apache/spark:3.5.6` | 8081, 8082 | 4 cœurs / 2 Go chacun |
| `pedali-minio` | `pgsty/silo` (fork S3 de MinIO) | 9000 (API), **9001** (console) | data lake `lake/` |
| `pedali-jupyter` | `Dockerfile.jupyter` | **8888**, **4040-4042** (Spark UI) | Driver PySpark + JupyterLab |

## Versions et dépendances

| Élément | Version | Remarque |
|---|---|---|
| Spark | 3.5.6 (Scala 2.12) | Master, Workers et PySpark |
| Python (Driver **et** Executors) | **3.8** | imposé par l'image `apache/spark:3.5.6` (Ubuntu 20.04, Python 3.8.10) |
| Java | 11 (Workers), 17 (Driver) | tous deux supportés par Spark 3.5 |
| Hadoop client | 3.3.4 | embarqué par Spark 3.5.6 |
| `hadoop-aws` | 3.3.4 | connecteur S3A, même version que Hadoop |
| `aws-java-sdk-bundle` | 1.12.262 | version attendue par hadoop-aws 3.3.4 |
| Kafka | 3.9.1 (KRaft, sans ZooKeeper) | |
| `spark-sql-kafka-0-10_2.12` | 3.5.6 (+ kafka-clients 3.4.1, commons-pool2 2.11.1, token-provider 3.5.6) | source/sink Kafka (P4-P5) |
| Delta Lake (`delta-spark_2.12`, `delta-storage`) | 3.2.1 | couche Gold, MERGE, DESCRIBE HISTORY (P5) |
| GraphFrames | 0.8.3-spark3.5-s_2.12 | jar via `spark.jars`, module Python via `PYTHONPATH` (P6) |
| GraphX / Scala | Spark 3.5.6 / Scala 2.12.18 | `spark-shell` embarqué par PySpark (P6) |
| Python (image Jupyter) | pyspark 3.5.6, jupyterlab, nbconvert, boto3, kafka-python, numpy 1.24.4, matplotlib 3.7.5, networkx 3.1 | |

Les jars S3A sont téléchargés **au build** de l'image Jupyter dans `/opt/jars` et passés via
`spark.jars` : le Driver les distribue aux Executors (pas de résolution Ivy à chaque session).

## Ressources Spark (PC 8 Go de RAM)

`spark.cores.max=4`, `spark.executor.cores=2`, `spark.executor.memory=1g`
→ **2 Executors** (un par Worker), `defaultParallelism = 4`.
`spark.sql.shuffle.partitions=8` (au lieu de 200) pour 50 000 lignes.
Toute la configuration est centralisée dans [`scripts/pedali_spark.py`](scripts/pedali_spark.py).

## Lancement (PowerShell, depuis la racine du projet)

```powershell
# 1. Démarrer l'environnement (reconstruit l'image Jupyter si besoin)
docker compose up -d --build

# 2. Topic Kafka (une seule fois)
docker exec pedali-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic trips --partitions 3 --replication-factor 1

# 3. Bucket lake (mc est inclus dans l'image pedali-minio)
docker exec pedali-minio mc alias set local http://localhost:9000 pedaliadmin Pedali2026Secure
docker exec pedali-minio mc mb --ignore-existing local/lake

# 4. Génération de l'historique (graine 42) puis dépôt dans Bronze
cd scripts; python producer.py --mode file --n 50000 --stations ../data/stations.json --output ../data/trips_history.jsonl; cd ..
docker cp data/trips_history.jsonl pedali-minio:/tmp/trips_history.jsonl
docker cp data/stations.json pedali-minio:/tmp/stations.json
docker exec pedali-minio mc cp /tmp/trips_history.jsonl local/lake/bronze/history/trips_history.jsonl
docker exec pedali-minio mc cp /tmp/stations.json local/lake/bronze/stations/stations.json

# 5. Exécution des notebooks (ou ouvrir http://localhost:8888, token pedali123)
docker exec pedali-jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/01_partie1_cluster.ipynb
docker exec pedali-jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/02_partie2_rdd.ipynb
docker exec pedali-jupyter jupyter nbconvert --to notebook --execute --inplace notebooks/03_partie3_sql.ipynb

# 6. Contenu du data lake
docker exec pedali-minio mc ls --recursive local/lake/
```

**Règle d'or : un seul notebook allumé à la fois.** Chaque session prend 4 des 8 cœurs ;
une troisième resterait en `WAITING` (voir http://localhost:8080). Arrêter le noyau
(*Kernel → Shut Down Kernel*) avant d'ouvrir le notebook suivant.

Régénérer le rapport PDF (Markdown → HTML dans le conteneur, puis impression par Edge) :

```powershell
docker exec -w /home/jovyan/work pedali-jupyter python scripts/build_rapport.py
& "C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe" --headless=new --no-pdf-header-footer --print-to-pdf="$PWD\rapport\rapport_jalon1.pdf" "file:///$($PWD -replace '\\','/')/rapport/rapport_jalon1.html"
```

Les scripts peuvent aussi être lancés directement :
`docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie2_rdd.py`.

## Organisation du dépôt

```
docker-compose.yml        Kafka, Spark Master + 2 Workers, MinIO, Jupyter
Dockerfile.jupyter        Driver : Python 3.8, Java 17, PySpark 3.5.6, jars S3A
data/stations.json        référentiel (JSON Lines, 400 stations)
data/trips_history.jsonl  historique généré (50 000 événements, graine 42)
scripts/producer.py       générateur fourni (modes file et kafka)
scripts/pedali_spark.py   SparkSession commune (ressources, S3A)
scripts/partie1_cluster.py, partie2_rdd.py, partie3_dataframe.py
scripts/build_notebooks.py  scripts (format « # %% ») -> notebooks
notebooks/01_partie1_cluster.ipynb, 02_partie2_rdd.ipynb, 03_partie3_sql.ipynb
rapport/rapport_jalon1.md   rapport Parties 1 à 3 + liste des captures
rapport/mesures/            temps et résultats mesurés, sortie de explain(True)
```

Les notebooks sont générés à partir des scripts : modifier le script puis lancer
`python scripts/build_notebooks.py`.

## Interfaces

| URL | Contenu |
|---|---|
| http://localhost:8080 | Spark Master (Workers, applications) |
| http://localhost:4040 | Spark UI de l'application en cours (Jobs, Stages, DAG, SQL) |
| http://localhost:9001 | console MinIO (pedaliadmin / Pedali2026Secure) |
| http://localhost:8888 | JupyterLab (token `pedali123`) |
