# %% [markdown]
# # Partie 1 — Mise en place du cluster et positionnement
#
# **Objectif** : vérifier que l'environnement Docker Compose fonctionne de bout en bout
# (Spark standalone + 2 Workers, MinIO/S3A, Kafka) et afficher les informations demandées :
# version de Spark, master, appName, `sc.defaultParallelism`.
#
# | Composant | Conteneur | Rôle |
# |---|---|---|
# | Cluster Manager | `pedali-spark-master` (7077, UI 8080) | alloue les cœurs/mémoire des Workers |
# | Workers | `pedali-spark-worker-1/2` (4 cœurs, 2 Go) | hébergent les Executors |
# | Driver | `pedali-jupyter` (ce notebook, UI 4040) | SparkContext, DAG, planification des tâches |
# | Stockage | `pedali-minio` (S3, 9000/9001) | data lake `lake/` (Bronze, Silver, Gold) |
# | Bus | `pedali-kafka` (9092, KRaft) | topic `trips` (3 partitions) |

# %%
import os
import sys

# Ce code doit s'exécuter DANS le conteneur pedali-jupyter : c'est là que se trouvent
# le module commun (scripts/pedali_spark.py), les jars S3A et le réseau Docker
# (spark-master, minio, kafka). Un noyau Python Windows local (VS Code + .venv) ne peut pas.
SCRIPTS = "/home/jovyan/work/scripts"
if not os.path.isdir(SCRIPTS):
    raise RuntimeError(
        "Noyau hors du conteneur pedali-jupyter. Ouvrez ce notebook dans JupyterLab "
        "(http://localhost:8888, token pedali123) ou, dans VS Code : Select Kernel > "
        "Existing Jupyter Server > http://localhost:8888/?token=pedali123")
sys.path.insert(0, SCRIPTS)  # module commun pedali_spark.py

import json
import platform
import urllib.request

from pedali_spark import get_spark, wait_for_executors, ui_locale, LAKE, S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY

# %% [markdown]
# ## 1. SparkSession connectée au Master
# `getOrCreate()` démarre le **Driver** (JVM locale au conteneur Jupyter), qui crée le
# **SparkContext**. Celui-ci s'enregistre auprès du **Cluster Manager** (Master standalone),
# qui demande aux Workers de lancer les **Executors**.
#
# On attend l'enregistrement des Executors avant de lire `defaultParallelism` : lu trop tôt,
# il vaut 2 (valeur de repli), ce qui expliquait l'affichage initial.

# %%
spark = get_spark("Pedali-Partie1-Cluster")
sc = spark.sparkContext
nb_exec = wait_for_executors(spark, expected=2)

print("Version de Spark      :", spark.version)
print("Master                :", sc.master)
print("appName               :", sc.appName)
print("applicationId         :", sc.applicationId)
print("Executors enregistrés :", nb_exec)
print("defaultParallelism    :", sc.defaultParallelism)
print("Python du Driver      :", platform.python_version())
print("Spark UI (Driver)     :", sc.uiWebUrl, "-> depuis Windows :", ui_locale(spark))

# %% [markdown]
# ## 2. Détail des Executors (API REST de la Spark UI)
# On interroge l'API REST du Driver pour montrer où tournent les Executors
# (un par Worker, 2 cœurs et 1 Go chacun).

# %%
# sc.uiWebUrl = vraie adresse de la UI de CETTE application (le port 4040 peut être pris)
url = "{}/api/v1/applications/{}/executors".format(sc.uiWebUrl, sc.applicationId)
for ex in json.load(urllib.request.urlopen(url)):
    print("{:<8s} hôte={:<16s} cœurs={}  mémoire stockage={:.0f} Mo".format(
        ex["id"], ex["hostPort"].split(":")[0], ex["totalCores"], ex["maxMemory"] / 1024 ** 2))

# %% [markdown]
# ## 3. Cohérence Python Driver / Executors
# Une lambda Python s'exécute **dans les Executors** (processus Python lancés par les Workers).
# Si la version mineure diffère du Driver, PySpark lève `PYTHON_VERSION_MISMATCH`.
# Les Workers `apache/spark:3.5.6` sont en Python 3.8.10 : l'image Jupyter a donc été
# reconstruite sur `python:3.8-slim-bookworm`.

# %%
versions = (sc.parallelize(range(8), 4)
              .map(lambda _: (__import__("socket").gethostname(), __import__("platform").python_version()))
              .distinct()
              .collect())
for hote, version in sorted(versions):
    print("Executor sur {:<16s} -> Python {}".format(hote, version))

# %% [markdown]
# ## 4. Stockage objet : bucket `lake` (MinIO) et connecteur S3A
# - via **boto3** (client S3 Python) : liste des buckets et des objets Bronze ;
# - via **Spark S3A** : lecture distribuée du fichier Bronze par les Executors.

# %%
import boto3
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                  aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY)
print("Buckets :", [b["Name"] for b in s3.list_buckets()["Buckets"]])
for obj in s3.list_objects_v2(Bucket="lake").get("Contents", []):
    print("  {:<50s} {:>10,d} octets".format(obj["Key"], obj["Size"]))

nb_lignes = spark.read.text(LAKE + "/bronze/history/").count()
print("Lignes lues par Spark via S3A dans lake/bronze/history/ :", nb_lignes)

# %% [markdown]
# ## 5. Topic Kafka `trips`
# Vérification que le topic existe avec 3 partitions (il sera consommé en Partie 4).

# %%
from kafka import KafkaConsumer
consumer = KafkaConsumer(bootstrap_servers="kafka:9092")
print("Topics :", sorted(t for t in consumer.topics() if not t.startswith("__")))
print("Partitions de 'trips' :", sorted(consumer.partitions_for_topic("trips")))
consumer.close()

# %% [markdown]
# ## Captures à faire pour le rapport
# 1. `http://localhost:8080` : Spark Master, **2 Workers ALIVE** et l'application `Pedali-Partie1-Cluster` en cours.
# 2. `http://localhost:9001` (pedaliadmin / Pedali2026Secure) : console MinIO avec le bucket **lake**.
# 3. `http://localhost:4040/executors/` : les 2 Executors + le Driver.
#
# La session reste ouverte pour les captures ; `spark.stop()` libère les cœurs ensuite.

# %%
# spark.stop()   # à exécuter après les captures
