"""
partie5_pipeline.py - Partie 5 : pipeline de production Spark-Kafka.

Kafka (trips) --> nettoyage + dédoublonnage (watermark) --> enrichissement stations
               --> Silver  : lake/silver/trips_clean/      Parquet, partitionné city + event_date
               --> Gold    : lake/gold/kpi_city_10min/     Delta, fenêtre tumbling 10 min (MERGE)
                             lake/gold/kpi_city_sliding/   Delta, fenêtre sliding 10 min / 5 min (MERGE)
                             lake/gold/user_sessions/      Delta, session_window 5 min par user_id
Checkpoints : lake/checkpoints/<requête>/

Étapes :
  --etape reprise   lance le pipeline, l'ARRÊTE, laisse le producteur tourner 2 minutes,
                    le REDÉMARRE depuis les checkpoints, puis prouve : continuité des
                    offsets Kafka, aucune perte, aucun doublon. (démonstration principale)
  --etape pipeline  lance simplement le pipeline pendant --duree secondes.
  --etape gold      lecture batch : Silver, tables Delta Gold, DESCRIBE HISTORY.

Lancement (le producteur doit tourner, voir partie4_streaming.py) :
  docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape reprise
  docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape gold

Compatible Python 3.8.
"""

import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F  # noqa: E402

from pedali_spark import (get_spark, wait_for_executors, schema_trajets, schema_stations,  # noqa: E402
                          trip_band_natif, KAFKA_BOOTSTRAP, KAFKA_TOPIC, BRONZE_STATIONS,
                          SILVER_TRIPS_CLEAN, GOLD_KPI_CITY_10MIN, CHECKPOINTS, LAKE, MESURES_DIR)
from partie4_streaming import surveiller, sauver  # noqa: E402

TRIGGER = "15 seconds"
GOLD_SLIDING = LAKE + "/gold/kpi_city_sliding"
GOLD_SESSIONS = LAKE + "/gold/user_sessions"
GROUPE_KAFKA = "pedali-silver"          # visible dans kafka-consumer-groups.sh


# --------------------------------------------------------------------------
# Construction du flux nettoyé et enrichi
# --------------------------------------------------------------------------
def flux_kafka(spark, groupe=None):
    lecteur = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
               .option("subscribe", KAFKA_TOPIC)
               # 1er lancement : à partir de la mise en service (le topic contient des
               # millions de messages accumulés ; l'historique est déjà en Bronze).
               # Les lancements suivants reprennent à l'offset du checkpoint.
               .option("startingOffsets", "latest")
               # Plafond par micro-batch : un retard à rattraper (après une panne) est
               # absorbé en plusieurs batches de taille raisonnable.
               .option("maxOffsetsPerTrigger", 5000)
               .option("failOnDataLoss", "false"))
    if groupe:
        # Nom de groupe fixe pour le retrouver avec kafka-consumer-groups.sh.
        # Spark NE committe PAS ses offsets dans Kafka : il les garde dans le checkpoint.
        lecteur = lecteur.option("kafka.group.id", groupe)
    return (lecteur.load()
            .select(F.from_json(F.col("value").cast("string"), schema_trajets()).alias("e"),
                    F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"))
            .select("e.*", "kafka_partition", "kafka_offset"))


def nettoyer_enrichir(evenements, stations):
    """1) nettoyage + dédoublonnage borné par le watermark, 2) jointure stream-static,
    3) trip_band et event_date."""
    propres = (evenements
               .filter(F.col("trip_id").isNotNull() & F.col("event_time").isNotNull())  # JSON invalide écarté
               .withWatermark("event_time", "10 minutes")
               # Doublons du producteur = même trip_id + même status (copie exacte).
               # dropDuplicatesWithinWatermark (Spark 3.5) garde l'état de chaque clé
               # jusqu'à ce que le watermark dépasse son event_time + 10 min, puis le purge :
               # l'état ne grossit pas indéfiniment, contrairement à dropDuplicates seul.
               .dropDuplicatesWithinWatermark(["trip_id", "status"]))
    depart = F.broadcast(stations.select(F.col("station_id").alias("start_station"),
                                         F.col("district").alias("start_district"),
                                         F.col("zone_type").alias("start_zone_type")))
    return (propres
            .join(depart, "start_station", "left")            # jointure stream-static
            .withColumn("trip_band", trip_band_natif(F.col("duration_s")))
            .withColumn("event_date", F.to_date("event_time")))


# --------------------------------------------------------------------------
# Sinks Gold : MERGE Delta idempotent dans foreachBatch
# --------------------------------------------------------------------------
def merge_delta(chemin, cles):
    """Upsert d'un micro-batch dans une table Delta. Rejouer le même batch (après une
    panne) réécrit les mêmes valeurs pour les mêmes clés : le sink est idempotent."""
    def ecrire(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        sp = batch_df.sparkSession
        try:
            sp.sql("DESCRIBE DETAIL delta.`{}`".format(chemin)).collect()
            existe = True
        except Exception:
            existe = False
        if not existe:
            batch_df.write.format("delta").mode("overwrite").save(chemin)
            return
        batch_df.createOrReplaceTempView("maj")
        condition = " AND ".join("t.{0} = s.{0}".format(c) for c in cles)
        sp.sql("MERGE INTO delta.`{}` t USING maj s ON {} "
               "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *".format(chemin, condition))
    return ecrire


def lancer_pipeline(spark, stations):
    enrichi = nettoyer_enrichir(flux_kafka(spark, GROUPE_KAFKA), stations)

    # --- Silver : Parquet partitionné par ville et date (sink fichier exactly-once) ---------
    q_silver = (enrichi.writeStream.queryName("silver_trips_clean")
                .format("parquet").outputMode("append")
                .option("path", SILVER_TRIPS_CLEAN)
                .option("checkpointLocation", CHECKPOINTS + "/silver_trips_clean")
                .partitionBy("city", "event_date")
                .trigger(processingTime=TRIGGER).start())

    # --- Gold 1 : tumbling 10 min, trajets terminés, CA, durée moyenne ----------------------
    tumbling = (nettoyer_enrichir(flux_kafka(spark), stations)
                .filter(F.col("status") == "ENDED")
                .groupBy(F.window("event_time", "10 minutes"), "city")
                .agg(F.count("*").alias("nb_trajets_termines"),
                     F.round(F.sum("price_mad"), 2).alias("ca_mad"),
                     F.round(F.avg("duration_s"), 1).alias("duree_moy_s"))
                .select(F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"), "city",
                        "nb_trajets_termines", "ca_mad", "duree_moy_s"))
    q_tumbling = (tumbling.writeStream.queryName("gold_kpi_city_10min")
                  .outputMode("update")
                  .foreachBatch(merge_delta(GOLD_KPI_CITY_10MIN, ["city", "window_start"]))
                  .option("checkpointLocation", CHECKPOINTS + "/gold_kpi_city_10min")
                  .trigger(processingTime=TRIGGER).start())

    # --- Gold 2 : sliding 10 min glissant de 5 min, taux de pannes et d'annulation ---------
    sliding = (nettoyer_enrichir(flux_kafka(spark), stations)
               .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
               .agg(F.count("*").alias("nb_evenements"),
                    F.sum(F.when(F.col("status") == "FAULT_REPORTED", 1).otherwise(0)).alias("nb_pannes"),
                    F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("nb_annulations"))
               .select(F.col("window.start").alias("window_start"),
                       F.col("window.end").alias("window_end"), "city", "nb_evenements",
                       "nb_pannes", "nb_annulations",
                       F.round(F.col("nb_pannes") / F.col("nb_evenements"), 4).alias("taux_pannes"),
                       F.round(F.col("nb_annulations") / F.col("nb_evenements"), 4).alias("taux_annulation")))
    q_sliding = (sliding.writeStream.queryName("gold_kpi_city_sliding")
                 .outputMode("update")
                 .foreachBatch(merge_delta(GOLD_SLIDING, ["city", "window_start"]))
                 .option("checkpointLocation", CHECKPOINTS + "/gold_kpi_city_sliding")
                 .trigger(processingTime=TRIGGER).start())

    # --- Gold 3 : sessions par usager (inactivité 5 min), sink Delta natif en append -------
    # Une session n'est émise qu'une fois close : watermark > fin de session.
    # Watermark de 3 min sur cette branche analytique pour voir des sessions pendant la
    # démonstration (compromis : un événement en retard de plus de 3 min y est ignoré).
    sessions = (flux_kafka(spark)
                .filter(F.col("trip_id").isNotNull() & F.col("event_time").isNotNull())
                .withWatermark("event_time", "3 minutes")
                .groupBy(F.session_window("event_time", "5 minutes"), "user_id", "city")
                .agg(F.size(F.collect_set("trip_id")).alias("nb_trajets"),
                     F.min("event_time").alias("premier_evenement"),
                     F.max("event_time").alias("dernier_evenement"))
                .select(F.col("session_window.start").alias("session_debut"),
                        F.col("session_window.end").alias("session_fin"), "user_id", "city",
                        "nb_trajets",
                        (F.col("dernier_evenement").cast("long")
                         - F.col("premier_evenement").cast("long")).alias("duree_session_s")))
    q_sessions = (sessions.writeStream.queryName("gold_user_sessions")
                  .format("delta").outputMode("append")
                  .option("checkpointLocation", CHECKPOINTS + "/gold_user_sessions")
                  .trigger(processingTime=TRIGGER).start(GOLD_SESSIONS))

    return [q_silver, q_tumbling, q_sliding, q_sessions]


# --------------------------------------------------------------------------
# Outils de preuve (offsets, comptages)
# --------------------------------------------------------------------------
def fins_kafka():
    """Offsets de fin actuels du topic, par partition (ce que le producteur a déjà écrit)."""
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    tps = [TopicPartition(KAFKA_TOPIC, p) for p in sorted(c.partitions_for_topic(KAFKA_TOPIC))]
    fins = {str(tp.partition): off for tp, off in c.end_offsets(tps).items()}
    c.close()
    return fins


def offsets_silver(q):
    """Historique (offsets début/fin, lignes lues) des micro-batches de la requête Silver."""
    def lire(o):
        # selon la version, l'offset est une chaîne JSON ou un dictionnaire déjà décodé
        if not o:
            return None
        return (json.loads(o) if isinstance(o, str) else o).get(KAFKA_TOPIC)

    out = []
    for p in q.recentProgress:
        src = p["sources"][0]
        out.append({"batch": p["batchId"], "lignes": p["numInputRows"],
                    "debut": lire(src.get("startOffset")), "fin": lire(src.get("endOffset"))})
    return out


def compter_silver(spark):
    try:
        s = spark.read.parquet(SILVER_TRIPS_CLEAN)
    except Exception:
        return {"lignes": 0, "cles_distinctes": 0}
    return {"lignes": s.count(),
            "cles_distinctes": s.select("trip_id", "status").distinct().count()}


def etape_reprise(spark, stations, duree1, pause, duree2):
    print("\n=== RUN 1 : démarrage du pipeline ===", flush=True)
    requetes = lancer_pipeline(spark, stations)
    hist1 = surveiller(requetes, duree1, pas_s=15)
    run1 = offsets_silver(requetes[0])
    for q in requetes:
        q.stop()
    silver_1 = compter_silver(spark)
    fins_arret = fins_kafka()
    print("\n=== ARRÊT === Silver : {} | offsets Kafka à l'arrêt : {}".format(silver_1, fins_arret), flush=True)
    print("Le producteur continue pendant {} s...".format(pause), flush=True)
    time.sleep(pause)
    fins_redemarrage = fins_kafka()
    print("Offsets Kafka au redémarrage : {}".format(fins_redemarrage), flush=True)

    print("\n=== RUN 2 : redémarrage depuis les checkpoints ===", flush=True)
    requetes = lancer_pipeline(spark, stations)
    hist2 = surveiller(requetes, duree2, pas_s=15)
    run2 = offsets_silver(requetes[0])
    for q in requetes:
        q.stop()
    silver_2 = compter_silver(spark)

    # --- Preuves ----------------------------------------------------------------------
    run1_ok = [b for b in run1 if b["fin"]]
    run2_ok = [b for b in run2 if b["fin"]]
    dernier_fin_run1 = run1_ok[-1]["fin"] if run1_ok else None
    premier_debut_run2 = run2_ok[0]["debut"] if run2_ok else None
    continuite = dernier_fin_run1 == premier_debut_run2
    lus_pendant_pause = None
    if run2_ok and dernier_fin_run1:
        # messages produits pendant l'arrêt, rattrapés par le 1er batch du run 2
        lus_pendant_pause = run2_ok[0]["lignes"]
    total_lus = sum(b["lignes"] for b in run1_ok + run2_ok)
    debut_global = run1_ok[0]["debut"] if run1_ok and run1_ok[0]["debut"] else {p: 0 for p in fins_arret}
    fin_globale = run2_ok[-1]["fin"] if run2_ok else dernier_fin_run1
    attendu = sum(int(fin_globale[p]) - int(debut_global.get(p, 0)) for p in fin_globale)

    preuve = {
        "continuite_offsets": continuite,
        "fin_run1": dernier_fin_run1, "debut_run2": premier_debut_run2,
        "offsets_kafka_a_l_arret": fins_arret, "offsets_kafka_au_redemarrage": fins_redemarrage,
        "messages_rattrapes_1er_batch_run2": lus_pendant_pause,
        "messages_lus_total": total_lus, "messages_attendus_par_offsets": attendu,
        "aucune_perte_source": total_lus == attendu,
        "silver_apres_run1": silver_1, "silver_apres_run2": silver_2,
        "aucun_doublon_silver": silver_2["lignes"] == silver_2["cles_distinctes"],
    }
    print("\n=== PREUVES ===", flush=True)
    for k, v in preuve.items():
        print("  {:<34s} {}".format(k, v), flush=True)
    sauver("partie5_reprise.json", {"preuve": preuve, "offsets_run1": run1, "offsets_run2": run2,
                                   "progress_run1": hist1, "progress_run2": hist2})


def etape_gold(spark):
    """Relecture batch des couches Silver et Gold."""
    resultats = {}
    silver = spark.read.parquet(SILVER_TRIPS_CLEAN)
    print("Silver trips_clean : {} lignes".format(silver.count()))
    silver.groupBy("city").pivot("status").count().orderBy("city").show(truncate=False)
    resultats["silver_par_ville"] = [r.asDict() for r in silver.groupBy("city").count().collect()]

    for nom, chemin in [("kpi_city_10min", GOLD_KPI_CITY_10MIN), ("kpi_city_sliding", GOLD_SLIDING),
                        ("user_sessions", GOLD_SESSIONS)]:
        try:
            t = spark.read.format("delta").load(chemin)
        except Exception as exc:
            print("{} : illisible ({})".format(nom, str(exc)[:120]))
            continue
        print("\n=== Gold {} : {} lignes ===".format(nom, t.count()))
        ordre = "session_fin" if nom == "user_sessions" else "window_start"
        t.orderBy(F.desc(ordre)).show(12, truncate=False)
        resultats[nom] = [r.asDict() for r in t.orderBy(F.desc(ordre)).limit(12).collect()]

    print("\n=== DESCRIBE HISTORY delta.`{}` ===".format(GOLD_KPI_CITY_10MIN))
    hist = spark.sql("DESCRIBE HISTORY delta.`{}`".format(GOLD_KPI_CITY_10MIN))
    hist.select("version", "timestamp", "operation", "operationParameters", "operationMetrics") \
        .orderBy(F.desc("version")).show(12, truncate=60)
    resultats["history"] = [{"version": r["version"], "timestamp": r["timestamp"],
                             "operation": r["operation"]}
                            for r in hist.orderBy(F.desc("version")).collect()]
    sauver("partie5_gold.json", resultats)


def main():
    ap = argparse.ArgumentParser(description="Partie 5 - pipeline de production Spark-Kafka")
    ap.add_argument("--etape", choices=["reprise", "pipeline", "gold"], default="reprise")
    ap.add_argument("--duree", type=int, default=420, help="durée de chaque run (s)")
    ap.add_argument("--pause", type=int, default=120, help="durée de l'arrêt (s)")
    args = ap.parse_args()

    spark = get_spark("Pedali-Partie5-" + args.etape)
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    # Pour un sink Delta sur S3A/MinIO, un seul Driver écrit : LogStore par défaut suffisant.
    wait_for_executors(spark, expected=2)
    stations = spark.read.schema(schema_stations()).json(BRONZE_STATIONS).cache()
    print("Spark {} | stations : {}".format(spark.version, stations.count()), flush=True)

    if args.etape == "reprise":
        etape_reprise(spark, stations, args.duree, args.pause, args.duree)
    elif args.etape == "pipeline":
        q = lancer_pipeline(spark, stations)
        surveiller(q, args.duree, pas_s=15)
        for x in q:
            x.stop()
    else:
        etape_gold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
