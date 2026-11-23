# %% [markdown]
# # Partie 3 — Spark SQL et DataFrames
#
# On refait l'analyse de la Partie 2 avec l'API structurée, puis on l'enrichit :
# schémas explicites, SQL, jointure avec le référentiel stations, UDF vs expression native,
# écriture Silver en Parquet partitionné, lecture commentée de `explain(True)`.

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

import io
import json
import os
from contextlib import redirect_stdout

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, TimestampType)

from pedali_spark import (get_spark, wait_for_executors, Chrono, MESURES_DIR,
                          BRONZE_HISTORY, BRONZE_STATIONS, SILVER_HISTORY,
                          S3_ENDPOINT, S3_ACCESS_KEY, S3_SECRET_KEY)

spark = get_spark("Pedali-Partie3-SQL")
sc = spark.sparkContext
wait_for_executors(spark, expected=2)
print("Spark", spark.version, "| defaultParallelism =", sc.defaultParallelism)
chrono = Chrono("partie3_dataframe.json")


def capturer_explain(df, mode=True):
    """Renvoie la sortie texte de df.explain(mode) (pour l'afficher ET l'archiver)."""
    tampon = io.StringIO()
    with redirect_stdout(tampon):
        df.explain(mode)
    return tampon.getvalue()

# %% [markdown]
# ## 1. Lecture avec schémas explicites (`StructType`), sans inférence
# Pourquoi pas d'inférence ?
# - l'inférence impose une **passe complète supplémentaire** sur les données avant le calcul ;
# - elle peut se tromper (ex. `duration_s` en `long`, `event_time` en `string`, colonne absente
#   si toujours `null` dans l'échantillon) ;
# - un schéma explicite est un **contrat** : `mode=FAILFAST` fait échouer la lecture au lieu
#   de produire silencieusement des `null` si un enregistrement ne le respecte pas.

# %%
schema_trajets = StructType([
    StructField("trip_id", StringType(), False),
    StructField("user_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("vehicle_type", StringType(), True),    # BIKE / EBIKE / SCOOTER
    StructField("start_station", StringType(), True),
    StructField("end_station", StringType(), True),     # null sauf ENDED
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),          # RESERVED/UNLOCKED/ENDED/CANCELLED/FAULT_REPORTED
    StructField("duration_s", IntegerType(), True),     # null sauf ENDED
    StructField("distance_km", DoubleType(), True),     # null sauf ENDED
    StructField("battery_pct", IntegerType(), True),    # null pour BIKE
    StructField("price_mad", DoubleType(), True),       # null sauf ENDED
    StructField("event_time", TimestampType(), True),   # ISO-8601 UTC "2026-11-15T08:14:32Z"
])

schema_stations = StructType([
    StructField("station_id", StringType(), False),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("zone_type", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

trajets = spark.read.schema(schema_trajets).option("mode", "FAILFAST").json(BRONZE_HISTORY)
# stations.json est en JSON Lines (une station par ligne) : format natif du lecteur JSON de Spark
stations = spark.read.schema(schema_stations).option("mode", "FAILFAST").json(BRONZE_STATIONS)

trajets.printSchema()
sc.setJobDescription("P3 - comptages initiaux")
print("Événements :", trajets.count(), "| Stations :", stations.count())
trajets.groupBy("status").count().orderBy(F.desc("count")).show()

# %% [markdown]
# ## 2. Chiffre d'affaires par ville — API DataFrame puis SQL
# Même résultat que la Partie 2 (données brutes, doublons inclus).
# Mesure sur 3 exécutions (médiane), sans cache, comme pour le RDD.

# %%
termines = trajets.filter(F.col("status") == "ENDED")

ca_df = (termines.groupBy("city")
                 .agg(F.round(F.sum("price_mad"), 2).alias("ca_mad"),
                      F.count("*").alias("nb_trajets"))
                 .orderBy(F.desc("ca_mad")))

sc.setJobDescription("P3 - CA par ville (DataFrame)")
res_ca_df = chrono.mesure("P3 CA par ville (DataFrame)", ca_df.collect, repetitions=3)
ca_df.show()

# %%
trajets.createOrReplaceTempView("trips")
stations.createOrReplaceTempView("stations")

requete_ca = """
    SELECT city,
           ROUND(SUM(price_mad), 2) AS ca_mad,
           COUNT(*)                 AS nb_trajets
    FROM trips
    WHERE status = 'ENDED'
    GROUP BY city
    ORDER BY ca_mad DESC
"""
ca_sql = spark.sql(requete_ca)
sc.setJobDescription("P3 - CA par ville (SQL)")
res_ca_sql = chrono.mesure("P3 CA par ville (SQL)", ca_sql.collect, repetitions=3)
ca_sql.show()

assert [tuple(r) for r in res_ca_df] == [tuple(r) for r in res_ca_sql]
print("DataFrame et SQL donnent le même résultat : même plan Catalyst (voir ci-dessous).")
print(capturer_explain(ca_sql, "simple"))

# %% [markdown]
# ## 3. Jointure trajets terminés × référentiel stations (station de départ)
# Nombre de trajets et CA par **type de zone** et par **ville**.
# On ne garde que `station_id` et `zone_type` côté stations : `city` existe des deux côtés,
# on conserve celle du trajet (évite une colonne ambiguë).

# %%
ref = stations.select("station_id", "zone_type", "district")
jointure = (termines.join(ref, termines.start_station == ref.station_id, "inner")
                    .groupBy("zone_type", "city")
                    .agg(F.count("*").alias("nb_trajets"),
                         F.round(F.sum("price_mad"), 2).alias("ca_mad"))
                    .orderBy("city", F.desc("ca_mad")))

# explain(True) AVANT exécution : plans logique, analysé, optimisé, physique
explain_jointure = capturer_explain(jointure, True)
print(explain_jointure)

# %%
sc.setJobDescription("P3 - jointure zone_type x ville (broadcast)")
res_jointure = chrono.mesure("P3 jointure + agrégation (BroadcastHashJoin)", jointure.collect, repetitions=3)
jointure.show(40, truncate=False)

cas_ca = [r for r in res_jointure if r["city"] == "Casablanca" and r["zone_type"] == "centre_affaires"][0]
print("Contrôle centre_affaires / Casablanca :", cas_ca["nb_trajets"], "trajets,", cas_ca["ca_mad"], "MAD")

# %% [markdown]
# ### Plan physique final (après exécution, AQE)
# Avec l'Adaptive Query Execution, le plan affiché avant exécution porte `isFinalPlan=false`.
# Après l'action, Spark affiche le plan réellement exécuté (`isFinalPlan=true`).

# %%
explain_final = capturer_explain(jointure, "simple")
print(explain_final)

# %% [markdown]
# ### Comparaison : forcer un SortMergeJoin
# Le référentiel stations fait ~78 Ko, bien sous `spark.sql.autoBroadcastJoinThreshold` (10 Mo) :
# Catalyst choisit un **BroadcastHashJoin** (la petite table est copiée dans chaque Executor,
# la grande n'est pas shufflée). En désactivant le broadcast (`-1`), Spark doit trier et
# shuffler les **deux** côtés sur la clé de jointure : **SortMergeJoin**.

# %%
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.enabled", "false")   # sinon AQE re-convertit en broadcast
jointure_smj = (termines.join(ref, termines.start_station == ref.station_id, "inner")
                        .groupBy("zone_type", "city")
                        .agg(F.count("*").alias("nb_trajets"),
                             F.round(F.sum("price_mad"), 2).alias("ca_mad")))
explain_smj = capturer_explain(jointure_smj, "simple")
print(explain_smj)
sc.setJobDescription("P3 - jointure zone_type x ville (sort-merge)")
chrono.mesure("P3 jointure + agrégation (SortMergeJoin forcé)", jointure_smj.collect, repetitions=3)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))
spark.conf.set("spark.sql.adaptive.enabled", "true")

os.makedirs(MESURES_DIR, exist_ok=True)
with open(os.path.join(MESURES_DIR, "explain_jointure.txt"), "w", encoding="utf-8") as f:
    f.write("=== explain(True) de la jointure (avant exécution) ===\n" + explain_jointure)
    f.write("\n=== Plan physique final (après exécution, AQE) ===\n" + explain_final)
    f.write("\n=== Plan avec broadcast désactivé (SortMergeJoin) ===\n" + explain_smj)
print("Plans enregistrés dans rapport/mesures/explain_jointure.txt")

# %% [markdown]
# ## 4. UDF `trip_band` vs expression native `when/otherwise`
# Bornes : **court** < 10 min (600 s), **moyen** de 10 à 30 min inclus (600–1800 s),
# **long** > 30 min.

# %%
from pyspark.sql.types import StringType


@F.udf(returnType=StringType())
def trip_band(duration_s):
    """UDF Python : exécutée ligne par ligne dans un processus Python de l'Executor."""
    if duration_s is None:
        return None
    if duration_s < 600:
        return "court"
    if duration_s <= 1800:
        return "moyen"
    return "long"


def trip_band_natif(col):
    """Même logique en expression Catalyst (CASE WHEN), exécutée dans la JVM."""
    return (F.when(col.isNull(), F.lit(None).cast("string"))
             .when(col < 600, "court")
             .when(col <= 1800, "moyen")
             .otherwise("long"))


# On met en cache les trajets terminés pour ne mesurer QUE le coût du calcul de la bande
termines_cache = termines.select("trip_id", "city", "duration_s").cache()
sc.setJobDescription("P3 - cache ENDED pour bench UDF")
print("Trajets terminés en cache :", termines_cache.count())

avec_udf = termines_cache.withColumn("trip_band", trip_band("duration_s"))
sans_udf = termines_cache.withColumn("trip_band", trip_band_natif(F.col("duration_s")))

sc.setJobDescription("P3 - trip_band UDF Python")
res_udf = chrono.mesure("P3 trip_band UDF Python",
                        lambda: avec_udf.groupBy("trip_band").count().collect(), repetitions=5)
sc.setJobDescription("P3 - trip_band when/otherwise")
res_natif = chrono.mesure("P3 trip_band when/otherwise",
                          lambda: sans_udf.groupBy("trip_band").count().collect(), repetitions=5)

assert sorted(map(tuple, res_udf)) == sorted(map(tuple, res_natif))
for r in sorted(res_natif, key=lambda r: -r["count"]):
    print("{:<6s} {:>6d}".format(r["trip_band"], r["count"]))
gain = chrono.temps["P3 trip_band UDF Python"] / chrono.temps["P3 trip_band when/otherwise"]
print("\nRapport de temps UDF / natif : x{:.1f}".format(gain))

# %% [markdown]
# Les plans physiques montrent la différence :
# - UDF : opérateur **`BatchEvalPython`** → les lignes quittent la JVM, sont sérialisées
#   (pickle/Arrow) vers un processus Python, puis reviennent. Catalyst voit une **boîte noire** :
#   pas de simplification, pas de génération de code.
# - `when/otherwise` : un simple **`CASE WHEN`** dans le `Project`, compilé par
#   **Tungsten (whole-stage codegen, `*(n)`)** avec les autres opérateurs, sans sortie de la JVM.

# %%
print("=== Plan avec UDF ===")
print(capturer_explain(avec_udf.groupBy("trip_band").count(), "simple"))
print("=== Plan avec when/otherwise ===")
print(capturer_explain(sans_udf.groupBy("trip_band").count(), "simple"))
termines_cache.unpersist()

# %% [markdown]
# ## 5. Couche Silver : Parquet partitionné par `city`
# Nettoyage appliqué (le Bronze reste brut et rejouable) :
# 1. **dédoublonnage** `dropDuplicates(["trip_id", "status"])` — les doublons du producteur
#    sont des copies exactes d'un même événement ;
# 2. **enrichissement** avec la station de départ (`start_district`, `start_zone_type`) —
#    jointure *left* + broadcast explicite pour ne perdre aucun événement ;
# 3. indicateur **`end_station_connue`** : les trajets dont la station d'arrivée est absente du
#    référentiel (arêtes orphelines, utiles en Partie 6) sont **signalés, pas supprimés** ;
# 4. colonnes **`trip_band`** (version native) et **`event_date`**.
#
# Les événements en retard ne posent pas de problème en batch : l'analyse se fait sur
# `event_time` (heure métier) et non sur l'heure d'arrivée. Ils seront traités par watermark
# en Partie 4.

# %%
ids_stations = stations.select(F.col("station_id").alias("_end_id"))
depart = stations.select(F.col("station_id").alias("start_station"),
                         F.col("district").alias("start_district"),
                         F.col("zone_type").alias("start_zone_type"))

silver = (trajets.dropDuplicates(["trip_id", "status"])
                 .join(F.broadcast(depart), "start_station", "left")
                 .join(F.broadcast(ids_stations), F.col("end_station") == F.col("_end_id"), "left")
                 .withColumn("end_station_connue",
                             F.when(F.col("end_station").isNull(), F.lit(None).cast("boolean"))
                              .otherwise(F.col("_end_id").isNotNull()))
                 .drop("_end_id")
                 .withColumn("trip_band", trip_band_natif(F.col("duration_s")))
                 .withColumn("event_date", F.to_date("event_time")))

sc.setJobDescription("P3 - ecriture Silver Parquet")
chrono.mesure("P3 écriture Silver (Parquet partitionné par city)",
              lambda: silver.write.mode("overwrite").partitionBy("city").parquet(SILVER_HISTORY))

# %% [markdown]
# ### Relecture et contrôles de la couche Silver
# Le partitionnement par `city` permet le **partition pruning** : un filtre sur la ville ne lit
# que le dossier `city=...` concerné (`PartitionFilters` dans le plan).

# %%
silver_lu = spark.read.parquet(SILVER_HISTORY)
sc.setJobDescription("P3 - controles Silver")
nb_silver = silver_lu.count()
nb_silver_termines = silver_lu.filter("status = 'ENDED'").count()
nb_orphelins = silver_lu.filter("end_station_connue = false").count()
print("Événements Silver (dédoublonnés) :", nb_silver)
print("Trajets terminés Silver          :", nb_silver_termines)
print("Trajets terminés à station d'arrivée inconnue :", nb_orphelins)
silver_lu.groupBy("city").count().orderBy("city").show()
silver_lu.filter("status = 'ENDED'").groupBy("trip_band").count().orderBy(F.desc("count")).show()

print(capturer_explain(silver_lu.filter("city = 'Rabat'").groupBy("trip_band").count(), "simple"))

# %%
import boto3
s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                  aws_access_key_id=S3_ACCESS_KEY, aws_secret_access_key=S3_SECRET_KEY)
objets = s3.list_objects_v2(Bucket="lake", Prefix="silver/trips_history/").get("Contents", [])
for o in objets:
    print("  {:<95s} {:>9,d} o".format(o["Key"], o["Size"]))

# %% [markdown]
# ## 6. Comparaison RDD / DataFrame (temps mesurés)
# Les deux mesures du CA par ville partent du même fichier Bronze, sans cache, médiane de 3 exécutions.

# %%
chemin_p2 = os.path.join(MESURES_DIR, "partie2_rdd.json")
temps_p2 = {}
if os.path.exists(chemin_p2):
    with open(chemin_p2, encoding="utf-8") as f:
        temps_p2 = json.load(f)["temps_s"]

comparaison = [
    ("CA par ville - RDD (Partie 2)", temps_p2.get("P2 CA par ville (RDD, sans cache)")),
    ("CA par ville - DataFrame", chrono.temps["P3 CA par ville (DataFrame)"]),
    ("CA par ville - SQL", chrono.temps["P3 CA par ville (SQL)"]),
    ("trip_band - UDF Python", chrono.temps["P3 trip_band UDF Python"]),
    ("trip_band - when/otherwise", chrono.temps["P3 trip_band when/otherwise"]),
    ("Jointure - BroadcastHashJoin", chrono.temps["P3 jointure + agrégation (BroadcastHashJoin)"]),
    ("Jointure - SortMergeJoin forcé", chrono.temps["P3 jointure + agrégation (SortMergeJoin forcé)"]),
]
print("{:<34s} {:>10s}".format("Traitement", "Temps (s)"))
for label, t in comparaison:
    print("{:<34s} {:>10s}".format(label, "-" if t is None else "{:.3f}".format(t)))

# %%
chrono.sauver({
    "ca_par_ville_df": {r["city"]: r["ca_mad"] for r in res_ca_df},
    "jointure_zone_ville": [r.asDict() for r in res_jointure],
    "trip_band": {r["trip_band"]: r["count"] for r in res_natif},
    "silver": {"evenements": nb_silver, "termines": nb_silver_termines, "orphelins_arrivee": nb_orphelins},
})

# %%
# spark.stop()   # à exécuter après les captures (http://localhost:4040 : Jobs, Stages, SQL)
