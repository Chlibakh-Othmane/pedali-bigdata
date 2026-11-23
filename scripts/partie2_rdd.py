# %% [markdown]
# # Partie 2 — Traitement batch avec SparkCore (RDD)
#
# **Source** : `s3a://lake/bronze/history/trips_history.jsonl` (50 000 événements JSON,
# généré par `producer.py --mode file --n 50000`, graine 42).
#
# Les données sont lues **brutes** (Bronze) : doublons et événements en retard sont conservés,
# conformément à l'énoncé. Le dédoublonnage n'intervient qu'en couche Silver (Partie 3).
#
# Pourquoi lire depuis MinIO et pas depuis `/home/jovyan/work/data` ? Sur un cluster, ce sont
# les **Executors** (sur les Workers) qui lisent les partitions. Le dossier `data/` n'est monté
# que dans le conteneur Jupyter : un chemin `file://` échouerait sur les Workers. Le stockage
# objet partagé (S3A) est accessible à tous les nœuds.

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
from operator import add

from pedali_spark import get_spark, wait_for_executors, Chrono, BRONZE_HISTORY

spark = get_spark("Pedali-Partie2-RDD")
sc = spark.sparkContext
wait_for_executors(spark, expected=2)
print("Spark", spark.version, "| defaultParallelism =", sc.defaultParallelism)
chrono = Chrono("partie2_rdd.json")

# %% [markdown]
# ## 1. Chargement en RDD et parsing JSON
# - `sc.textFile` : **transformation** (lazy) → RDD de chaînes, une ligne par élément.
#   `minPartitions=4` : le fichier (15 Mo) tiendrait dans 1 split S3A ; on force 4 partitions
#   pour occuper les 4 cœurs alloués.
# - `map(json.loads)` : **transformation** → RDD de dictionnaires Python.
# - `count()` : **action** → déclenche réellement la lecture.

# %%
lignes = sc.textFile(BRONZE_HISTORY, minPartitions=4)
evenements = lignes.map(json.loads)

sc.setJobDescription("P2 - comptage des evenements")
total = chrono.mesure("P2 count (lecture S3A + json.loads)", evenements.count)
print("Nombre de partitions :", evenements.getNumPartitions())
print("Nombre d'événements  :", total)

# %%
sc.setJobDescription("P2 - repartition par statut")
statuts = chrono.mesure("P2 répartition par statut",
                        lambda: evenements.map(lambda e: (e["status"], 1)).reduceByKey(add).collect())
for statut, n in sorted(statuts, key=lambda kv: -kv[1]):
    print("{:<15s} {:>6d}".format(statut, n))

# %% [markdown]
# ## 2. Filtre sur les trajets terminés (ENDED)
# `filter` est une transformation **étroite** (narrow) : chaque partition est filtrée
# indépendamment, sans échange réseau.

# %%
termines = evenements.filter(lambda e: e["status"] == "ENDED")

# %% [markdown]
# ## 3. Chiffre d'affaires par ville (`map` + `reduceByKey`)
# `reduceByKey(add)` est une transformation **large** (wide) : elle impose un **shuffle**.
# Spark fait d'abord une **agrégation locale** (combiner) dans chaque partition, puis n'envoie
# sur le réseau qu'une somme partielle par ville et par partition (4 villes × 4 partitions au plus),
# au lieu des 15 918 couples. C'est l'avantage de `reduceByKey` sur `groupByKey`.
#
# La mesure est faite **sans cache** pour comparer équitablement avec la Partie 3 (DataFrame).

# %%
sc.setJobDescription("P2 - CA par ville")
ca_ville = chrono.mesure(
    "P2 CA par ville (RDD, sans cache)",
    lambda: termines.map(lambda e: (e["city"], e["price_mad"]))
                    .reduceByKey(add)
                    .mapValues(lambda v: round(v, 2))
                    .collect(),
    repetitions=3)

print("{:<12s} {:>12s}".format("Ville", "CA (MAD)"))
for ville, ca in sorted(ca_ville, key=lambda kv: -kv[1]):
    print("{:<12s} {:>12,.2f}".format(ville, ca))
print("Total : {:,.2f} MAD".format(sum(v for _, v in ca_ville)))

# %% [markdown]
# ### Mise en cache des trajets terminés
# Les questions suivantes réutilisent toutes `termines`. Sans cache, chaque action relirait
# le fichier sur MinIO et re-parserait les 50 000 lignes. `cache()` est lui-même lazy :
# le RDD est matérialisé en mémoire des Executors lors de la prochaine action (`count`).

# %%
termines.cache()
sc.setJobDescription("P2 - materialisation du cache ENDED")
nb_termines = chrono.mesure("P2 count ENDED (remplissage du cache)", termines.count)
print("Trajets terminés (bruts, doublons inclus) :", nb_termines)

# %% [markdown]
# ## 4. Durée moyenne par (ville, type de véhicule) en un seul passage
# On porte un couple **(somme, nombre)** par clé : l'addition de couples est associative et
# commutative, donc combinable localement avant le shuffle. Faire la moyenne directement dans
# `reduceByKey` serait **faux** (la moyenne de moyennes partielles n'est pas la moyenne globale).
#
# Variante `aggregateByKey` : valeur zéro `(0, 0)`, `seqOp` intra-partition, `combOp` inter-partitions.

# %%
cle_duree = termines.map(lambda e: ((e["city"], e["vehicle_type"]), (e["duration_s"], 1)))

sc.setJobDescription("P2 - duree moyenne (reduceByKey)")
duree_moy = chrono.mesure(
    "P2 durée moyenne (reduceByKey somme/nombre)",
    lambda: cle_duree.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
                     .mapValues(lambda s: round(s[0] / s[1], 1))
                     .collect())

sc.setJobDescription("P2 - duree moyenne (aggregateByKey)")
duree_moy_agg = chrono.mesure(
    "P2 durée moyenne (aggregateByKey)",
    lambda: termines.map(lambda e: ((e["city"], e["vehicle_type"]), e["duration_s"]))
                    .aggregateByKey((0, 0),
                                    lambda acc, d: (acc[0] + d, acc[1] + 1),       # seqOp
                                    lambda a, b: (a[0] + b[0], a[1] + b[1]))       # combOp
                    .mapValues(lambda s: round(s[0] / s[1], 1))
                    .collect())
assert sorted(duree_moy) == sorted(duree_moy_agg), "les deux méthodes doivent coïncider"

print("{:<12s} {:<8s} {:>10s} {:>8s}".format("Ville", "Type", "Durée (s)", "(min)"))
for (ville, vt), d in sorted(duree_moy):
    print("{:<12s} {:<8s} {:>10.1f} {:>8.1f}".format(ville, vt, d, d / 60))

# %% [markdown]
# ## 5. Top 5 des stations de départ (trajets terminés)
# `takeOrdered(5, key=...)` est une **action** : chaque partition calcule son top 5 local,
# le Driver fusionne → aucun tri global de toutes les stations n'est nécessaire.
# Clé de tri `(-nombre, station)` : ordre décroissant, départage alphabétique stable.

# %%
sc.setJobDescription("P2 - top 5 stations de depart")
top5 = chrono.mesure(
    "P2 top 5 stations (takeOrdered)",
    lambda: termines.map(lambda e: (e["start_station"], 1))
                    .reduceByKey(add)
                    .takeOrdered(5, key=lambda kv: (-kv[1], kv[0])))
for rang, (station, n) in enumerate(top5, 1):
    print("{}. {:<10s} {:>4d} trajets".format(rang, station, n))
print("\nS-MAR-002, S-MAR-004, S-MAR-005 = boucle touristique A->B->C->A injectée à Marrakech.")

# %% [markdown]
# ## 6. Lineage (`toDebugString`) : transformations vs actions
# Chaque niveau d'indentation `+-` correspond à une **frontière de shuffle**, donc à un
# nouveau **stage**. `CachedPartitions` montre que `termines` est en mémoire.

# %%
rdd_ca = (termines.map(lambda e: (e["city"], e["price_mad"]))
                  .reduceByKey(add)
                  .mapValues(lambda v: round(v, 2)))
print(rdd_ca.toDebugString().decode("utf-8"))

# %% [markdown]
# | Opération utilisée | Type | Dépendance | Effet |
# |---|---|---|---|
# | `textFile` | transformation (lazy) | — | crée le RDD source (HadoopRDD) |
# | `map`, `filter`, `mapValues` | transformation (lazy) | étroite | pipelinées dans le même stage |
# | `reduceByKey`, `aggregateByKey` | transformation (lazy) | **large** | shuffle → nouveau stage |
# | `cache` | transformation/marquage (lazy) | — | persistance lors de la prochaine action |
# | `count`, `collect`, `takeOrdered` | **action** | — | déclenche un job (DAG → stages → tâches) |
#
# Rien n'est calculé tant qu'aucune action n'est appelée : Spark accumule le **plan** (lineage)
# et l'optimise en pipelinant les transformations étroites d'un même stage.

# %% [markdown]
# ## 7. DAG, stages et tolérance aux pannes
# On relance le calcul du CA (sans cache) avec une description explicite, pour la capture du
# DAG dans la Spark UI : `http://localhost:4040/jobs/` → job **« P2 - DAG CA par ville »**.
#
# Attendu : **2 stages**
# - Stage 1 (ShuffleMapStage, 4 tâches) : `textFile → map(json.loads) → filter → map` + combine local,
#   écriture des fichiers de shuffle ;
# - Stage 2 (ResultStage) : lecture du shuffle, fusion des sommes par ville, `mapValues`, `collect`.
#
# **Tolérance aux pannes** : un RDD est immuable et connaît sa recette (lineage). Si un Executor
# meurt, Spark ne recalcule que les partitions perdues en rejouant les transformations depuis
# la source (MinIO), sans réplication des données intermédiaires. Les sorties de shuffle déjà
# écrites évitent de remonter plus loin que le stage concerné.

# %%
termines_sans_cache = evenements.filter(lambda e: e["status"] == "ENDED")
sc.setJobDescription("P2 - DAG CA par ville")
_ = (termines_sans_cache.map(lambda e: (e["city"], e["price_mad"]))
                        .reduceByKey(add)
                        .collect())

# Nombre de stages du dernier job, via le StatusTracker
st = sc.statusTracker()
dernier_job = max(st.getJobIdsForGroup())
infos = st.getJobInfo(dernier_job)
print("Job", dernier_job, "-> stages :", list(infos.stageIds), "(", len(infos.stageIds), "stages )")

# %% [markdown]
# ## 8. Qualité des données (constat Bronze, traité en Silver)

# %%
sc.setJobDescription("P2 - qualite des donnees")
uniques = evenements.map(lambda e: (e["trip_id"], e["status"])).distinct().count()
termines_uniques = termines.map(lambda e: e["trip_id"]).distinct().count()
print("Événements bruts                     :", total)
print("Événements uniques (trip_id, status) :", uniques, "->", total - uniques, "doublons")
print("Trajets terminés uniques             :", termines_uniques)

# %% [markdown]
# ## 9. Enregistrement des mesures pour le rapport

# %%
chrono.sauver({
    "nb_evenements": total,
    "statuts": dict(statuts),
    "ca_par_ville": dict(ca_ville),
    "duree_moyenne_s": {"{}/{}".format(v, t): d for (v, t), d in sorted(duree_moy)},
    "top5_depart": top5,
    "nb_uniques": uniques,
    "nb_termines_uniques": termines_uniques,
    "stages_dernier_job": len(infos.stageIds),
})

# %%
# spark.stop()   # à exécuter après la capture du DAG (http://localhost:4040)
