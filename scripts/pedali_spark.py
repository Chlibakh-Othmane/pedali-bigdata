"""
pedali_spark.py - Configuration commune de la SparkSession (Parties 1 à 3).

Pourquoi un module commun ?
  Les trois notebooks et les deux scripts utilisent exactement la même configuration
  (master, ressources, connecteur S3A vers MinIO). La centraliser évite les écarts
  entre parties et permet de justifier chaque paramètre une seule fois devant le jury.

Compatible Python 3.8 (version imposée par les Workers apache/spark:3.5.6).
"""

import json
import os
import time

from pyspark.sql import SparkSession

# --------------------------------------------------------------------------
# Constantes du projet
# --------------------------------------------------------------------------
MASTER_URL = os.environ.get("SPARK_MASTER", "spark://spark-master:7077")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ.get("AWS_ACCESS_KEY_ID", "pedaliadmin")
S3_SECRET_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY", "Pedali2026Secure")

LAKE = "s3a://lake"
BRONZE_HISTORY = LAKE + "/bronze/history/trips_history.jsonl"
BRONZE_STATIONS = LAKE + "/bronze/stations/stations.json"
SILVER_HISTORY = LAKE + "/silver/trips_history"

# Jars S3A téléchargés dans l'image Jupyter (voir Dockerfile.jupyter)
JARS = [
    "/opt/jars/hadoop-aws-3.3.4.jar",
    "/opt/jars/aws-java-sdk-bundle-1.12.262.jar",
]

# Dossier des mesures (temps d'exécution, résultats) réutilisées dans le rapport
WORK_DIR = os.environ.get("PEDALI_WORK", "/home/jovyan/work")
MESURES_DIR = os.path.join(WORK_DIR, "rapport", "mesures")


def get_spark(app_name):
    """Crée (ou récupère) la SparkSession connectée au cluster standalone."""
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(MASTER_URL)
        # --- Réseau : le Driver tourne dans le conteneur "jupyter" -----------------
        # Les Executors doivent pouvoir rappeler le Driver : on annonce le nom DNS
        # Docker "jupyter" et on écoute sur toutes les interfaces du conteneur.
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        # --- Ressources (PC de 8 Go de RAM) ----------------------------------------
        # 2 Executors de 2 cœurs / 1 Go (un par Worker) = 4 cœurs au total.
        # Avec cores.max=8 et executor.cores=1, Spark pourrait lancer jusqu'à
        # 4 Executors JVM : trop de mémoire pour la machine hôte.
        .config("spark.cores.max", "4")
        .config("spark.executor.cores", "2")
        .config("spark.executor.memory", "1g")
        .config("spark.driver.memory", "1g")
        # 200 partitions de shuffle par défaut = 200 micro-tâches pour 50 000 lignes.
        # 8 partitions (2 x 4 cœurs) suffisent ; AQE peut encore les fusionner.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        # Pas de barre de progression [Stage x] dans les sorties des notebooks
        .config("spark.ui.showConsoleProgress", "false")
        # --- Connecteur S3A vers MinIO ---------------------------------------------
        .config("spark.jars", ",".join(JARS))
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")        # minio:9000/lake/... (pas de DNS lake.minio)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")  # HTTP en local
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def wait_for_executors(spark, expected=2, timeout_s=60):
    """Attend que les Executors soient enregistrés auprès du Driver.

    Juste après getOrCreate(), les Executors ne sont pas encore inscrits :
    defaultParallelism vaut alors 2 (valeur de repli). Une fois les 2 Executors
    enregistrés, il vaut le nombre total de cœurs alloués (4).
    """
    sc = spark.sparkContext
    print("Spark UI de cette application :", ui_locale(spark))
    deadline = time.time() + timeout_s
    n = 0
    while time.time() < deadline:
        # getExecutorMemoryStatus contient aussi le Driver -> on retire 1
        n = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        if n >= expected:
            return n
        time.sleep(1)
    if n == 0:
        # Cas typique : un autre notebook garde sa SparkSession et occupe les 8 cœurs
        raise RuntimeError(
            "Aucun Executor attribué après {} s : le cluster est occupé par une autre "
            "application (voir http://localhost:8080, état WAITING). Arrêtez les autres "
            "noyaux (Kernel > Shut Down All Kernels) puis relancez ce notebook.".format(timeout_s))
    return n


def ui_locale(spark):
    """URL de la Spark UI de CETTE application vue depuis Windows (4040, ou 4041/4042
    si le port 4040 est déjà pris par une autre application)."""
    port = spark.sparkContext.uiWebUrl.rsplit(":", 1)[-1]
    return "http://localhost:" + port


class Chrono:
    """Mesure et mémorise les temps d'exécution (en secondes) des actions Spark."""

    def __init__(self, nom_fichier):
        self.nom_fichier = nom_fichier
        self.temps = {}

    def mesure(self, label, fn, repetitions=1):
        """Exécute fn() `repetitions` fois, garde le temps médian et renvoie le dernier résultat."""
        durees, res = [], None
        for _ in range(repetitions):
            t0 = time.perf_counter()
            res = fn()
            durees.append(time.perf_counter() - t0)
        durees.sort()
        self.temps[label] = round(durees[len(durees) // 2], 3)
        print("[temps] {:<45s} {:>7.3f} s".format(label, self.temps[label]))
        return res

    def sauver(self, extra=None):
        os.makedirs(MESURES_DIR, exist_ok=True)
        contenu = {"temps_s": self.temps}
        if extra:
            contenu.update(extra)
        chemin = os.path.join(MESURES_DIR, self.nom_fichier)
        with open(chemin, "w", encoding="utf-8") as f:
            json.dump(contenu, f, ensure_ascii=False, indent=2)
        print("Mesures enregistrées dans", chemin)
