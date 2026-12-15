"""
partie4_streaming.py - Partie 4 : Structured Streaming depuis Kafka.

Trois démonstrations (une par question de l'énoncé) :

  --demo console    lecture du topic trips, flux brut en console (append),
                    écriture parallèle du JSON brut dans lake/bronze/trips_raw/
                    (checkpoint dédié), comptage par ville et statut en console
                    (complete). Mesure du débit et de la latence par micro-batch.
  --demo watermark  watermark de 10 minutes sur event_time : on injecte deux
                    événements de test, en retard de 5 et de 15 minutes, et on
                    montre que le premier est agrégé et que le second est rejeté.
  --demo continu    même lecture en traitement continu (trigger continuous)
                    pour comparer avec le micro-batch.

Lancement (PowerShell, à la racine du projet) - le producteur doit tourner :
  docker exec -d -w /home/jovyan/work pedali-jupyter python scripts/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json
  docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie4_streaming.py --demo console --duree 70

Le sink console écrit sur la sortie standard du Driver : c'est pour cela que la
démonstration se lance en script dans un terminal (et non dans un notebook, où
la sortie console de la JVM n'apparaît pas dans la cellule).

Compatible Python 3.8.
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F  # noqa: E402

from pedali_spark import (get_spark, wait_for_executors, ui_locale, schema_trajets,  # noqa: E402
                          KAFKA_BOOTSTRAP, KAFKA_TOPIC, BRONZE_TRIPS_RAW, CHECKPOINTS,
                          MESURES_DIR)

TRIGGER = "10 seconds"   # un micro-batch toutes les 10 s : lisible en console, ~200 événements par batch


# --------------------------------------------------------------------------
# Source : Kafka -> DataFrame infini
# --------------------------------------------------------------------------
def lire_kafka(spark, depart="latest"):
    """Source Kafka. Chaque message devient une ligne d'une « table infinie » :
    key, value (binaire), topic, partition, offset, timestamp (horodatage Kafka)."""
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", KAFKA_TOPIC)
            .option("startingOffsets", depart)      # ignoré si un checkpoint existe déjà
            .option("failOnDataLoss", "false")      # pas d'arrêt si des offsets ont expiré
            .load())


def parser(brut):
    """value (bytes) -> chaîne JSON -> colonnes typées avec le schéma de la Partie 3."""
    return (brut
            .select(F.col("key").cast("string").alias("cle"),
                    F.from_json(F.col("value").cast("string"), schema_trajets()).alias("e"),
                    "partition", "offset",
                    F.col("timestamp").alias("kafka_ts"))
            .select("cle", "e.*", "partition", "offset", "kafka_ts"))


# --------------------------------------------------------------------------
# Suivi des micro-batches (débit, latence)
# --------------------------------------------------------------------------
def resume_progress(q):
    p = q.lastProgress
    if not p:
        return None
    etat = (p.get("stateOperators") or [{}])
    return {
        "requete": q.name,
        "batch": p["batchId"],
        "lignes": p["numInputRows"],
        "entree_par_s": round(p.get("inputRowsPerSecond") or 0.0, 1),
        "traitees_par_s": round(p.get("processedRowsPerSecond") or 0.0, 1),
        "duree_batch_ms": p["durationMs"].get("triggerExecution"),
        "watermark": (p.get("eventTime") or {}).get("watermark"),
        "lignes_en_etat": etat[0].get("numRowsTotal") if etat else None,
        "rejetees_watermark": etat[0].get("numRowsDroppedByWatermark") if etat else None,
    }


def surveiller(requetes, duree_s, pas_s=10):
    """Affiche un résumé de chaque micro-batch terminé et renvoie l'historique."""
    historique, vus = [], set()
    fin = time.time() + duree_s
    while time.time() < fin:
        time.sleep(pas_s)
        for q in requetes:
            r = resume_progress(q)
            if r and (r["requete"], r["batch"]) not in vus:
                vus.add((r["requete"], r["batch"]))
                historique.append(r)
                print("[suivi] {requete:<18s} batch {batch:>3}  lignes={lignes:>5}  "
                      "entrée={entree_par_s:>7}/s  traitées={traitees_par_s:>8}/s  "
                      "durée={duree_batch_ms} ms".format(**r), flush=True)
    return historique


def sauver(nom, contenu):
    os.makedirs(MESURES_DIR, exist_ok=True)
    chemin = os.path.join(MESURES_DIR, nom)
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(contenu, f, ensure_ascii=False, indent=2, default=str)
    print("Mesures enregistrées dans", chemin, flush=True)


# --------------------------------------------------------------------------
# Démo 1 : console (append) + Bronze (JSON) + comptages (complete)
# --------------------------------------------------------------------------
def demo_console(spark, duree):
    # Question 3 : flux brut, mode append (chaque nouvelle ligne est émise une fois)
    evenements = parser(lire_kafka(spark, "latest"))
    q_brut = (evenements
              .select("trip_id", "city", "status", "vehicle_type", "event_time",
                      "partition", "offset")
              .writeStream.queryName("brut_console")
              .format("console").outputMode("append")
              .option("truncate", "false").option("numRows", 8)
              .trigger(processingTime=TRIGGER)
              .start())

    # Question 4 : JSON brut « tel que lu dans Kafka » vers Bronze, checkpoint dédié.
    # startingOffsets=earliest : au tout premier lancement on prend tout le topic ;
    # ensuite c'est le checkpoint qui décide de l'offset de reprise.
    q_bronze = (lire_kafka(spark, "earliest")
                .select(F.col("key").cast("string").alias("key"),
                        F.col("value").cast("string").alias("value"),
                        "topic", "partition", "offset", "timestamp")
                .writeStream.queryName("bronze_trips_raw")
                .format("json").outputMode("append")
                .option("path", BRONZE_TRIPS_RAW)
                .option("checkpointLocation", CHECKPOINTS + "/bronze_trips_raw")
                .trigger(processingTime=TRIGGER)
                .start())

    # Question 5 : nombre de trajets par ville et par statut, mode complete
    # (toute la table de résultat est réémise à chaque micro-batch).
    q_comptage = (evenements.groupBy("city", "status").count()
                  .orderBy("city", "status")
                  .writeStream.queryName("comptage_complete")
                  .format("console").outputMode("complete")
                  .option("truncate", "false").option("numRows", 40)
                  .trigger(processingTime=TRIGGER)
                  .start())

    requetes = [q_brut, q_bronze, q_comptage]
    historique = surveiller(requetes, duree)
    for q in requetes:
        q.stop()

    # Contrôle : ce qui a été écrit dans Bronze
    bronze = spark.read.json(BRONZE_TRIPS_RAW)
    nb_bronze = bronze.count()
    print("\nLignes JSON dans lake/bronze/trips_raw/ :", nb_bronze, flush=True)
    bronze.groupBy("partition").agg(F.count("*").alias("messages"),
                                    F.min("offset").alias("offset_min"),
                                    F.max("offset").alias("offset_max")).orderBy("partition").show()
    sauver("partie4_console.json", {"trigger": TRIGGER, "progress": historique,
                                    "lignes_bronze": nb_bronze})


# --------------------------------------------------------------------------
# Démo 2 : watermark de 10 minutes et événement en retard de 15 minutes
# --------------------------------------------------------------------------
def envoyer_evenements_test(retards_min):
    """Publie dans Kafka des événements de test dont event_time est dans le passé.
    Ville fictive « Ville-Test » pour isoler leur fenêtre dans le résultat."""
    from kafka import KafkaProducer
    prod = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP)
    maintenant = datetime.now(timezone.utc)
    envoyes = []
    for r in retards_min:
        ev = {"trip_id": "T-RETARD-{:02d}MIN".format(r), "user_id": "U-TEST",
              "vehicle_id": "V-TEST", "vehicle_type": "BIKE",
              "start_station": "S-RAB-001", "end_station": "S-RAB-002",
              "city": "Ville-Test", "status": "ENDED", "duration_s": 600,
              "distance_km": 2.0, "battery_pct": None, "price_mad": 6.0,
              "event_time": (maintenant - timedelta(minutes=r)).strftime("%Y-%m-%dT%H:%M:%SZ")}
        prod.send(KAFKA_TOPIC, key=ev["trip_id"].encode(), value=json.dumps(ev).encode())
        envoyes.append(ev)
        print("[injection] {trip_id}  event_time={event_time}  (envoyé à {now}, retard {r} min)".format(
            now=maintenant.strftime("%H:%M:%S"), r=r, **ev), flush=True)
    prod.flush()
    prod.close()
    return envoyes


def demo_watermark(spark, duree):
    evenements = parser(lire_kafka(spark, "latest"))

    # Le watermark est calculé sur TOUT le flux (avant le filtre) :
    # watermark = max(event_time vu) - 10 minutes, mis à jour à la fin de chaque batch.
    avec_wm = evenements.withWatermark("event_time", "10 minutes")

    # Agrégation par fenêtre de 5 minutes sur TOUTES les villes.
    # Piège rencontré : un filtre city == 'Ville-Test' placé ici est poussé par Catalyst
    # SOUS l'opérateur de watermark ; le watermark ne voit alors que les événements de
    # test et reste à 0 (1970), si bien que rien n'est rejeté. On filtre donc seulement
    # à l'affichage, dans foreachBatch.
    fenetres = (avec_wm
                .groupBy(F.window("event_time", "5 minutes"), "city")
                .agg(F.count("*").alias("nb"), F.collect_list("trip_id").alias("trajets")))

    lignes_emises = []

    def afficher(batch_df, batch_id):
        rows = batch_df.filter(F.col("city") == "Ville-Test").collect()
        for r in rows:
            lignes_emises.append({"batch": batch_id, "fenetre_debut": str(r["window"]["start"]),
                                  "fenetre_fin": str(r["window"]["end"]), "nb": r["nb"],
                                  "trajets": r["trajets"]})
        print("[fenêtres Ville-Test] batch {} : {}".format(
            batch_id, [(str(r["window"]["start"])[11:16], r["nb"], r["trajets"]) for r in rows] or "aucune ligne"),
            flush=True)

    q_wm = (fenetres.writeStream.queryName("fenetres_watermark")
            .outputMode("update").foreachBatch(afficher)
            .trigger(processingTime=TRIGGER).start())

    # Témoin SANS agrégation : prouve que les deux événements arrivent bien dans Spark
    q_temoin = (evenements.filter(F.col("city") == "Ville-Test")
                .select("trip_id", "event_time", "kafka_ts",
                        ((F.col("kafka_ts").cast("long") - F.col("event_time").cast("long")) / 60)
                        .cast("int").alias("retard_min"))
                .writeStream.queryName("temoin_sans_watermark")
                .format("console").outputMode("append").option("truncate", "false")
                .trigger(processingTime=TRIGGER).start())

    # 1) on laisse le watermark s'établir sur le flux réel du producteur
    historique = surveiller([q_wm], 35)
    wm_avant = (q_wm.lastProgress or {}).get("eventTime", {}).get("watermark")
    print("\n[watermark] avant injection : {}\n".format(wm_avant), flush=True)

    # 2) injection : un événement en retard de 5 min (accepté), un de 15 min (rejeté)
    envoyes = envoyer_evenements_test([5, 15])
    historique += surveiller([q_wm], max(duree - 35, 30))

    rejetees = sum((h.get("rejetees_watermark") or 0) for h in historique)
    print("\n[bilan] lignes rejetées par le watermark (tout le flux) : {}".format(rejetees), flush=True)
    for q in (q_wm, q_temoin):
        q.stop()
    sauver("partie4_watermark.json", {"watermark_avant_injection": wm_avant,
                                      "evenements_injectes": envoyes,
                                      "fenetres_emises": lignes_emises,
                                      "progress": historique})


# --------------------------------------------------------------------------
# Démo 3 : traitement continu (comparaison avec le micro-batch)
# --------------------------------------------------------------------------
def demo_continu(spark, duree):
    # Le mode continu n'accepte que des opérations « ligne à ligne » (select, filter,
    # from_json...) : pas d'agrégation. Il vise une latence de l'ordre de la milliseconde.
    q = (parser(lire_kafka(spark, "latest"))
         .select("trip_id", "city", "status", "event_time", "kafka_ts")
         .writeStream.queryName("continu_console")
         .format("console").option("truncate", "false").option("numRows", 5)
         .trigger(continuous="2 seconds")      # intervalle de checkpoint, pas de batch
         .start())
    time.sleep(duree)
    q.stop()
    print("Mode continu arrêté après {} s".format(duree), flush=True)


def main():
    ap = argparse.ArgumentParser(description="Partie 4 - Structured Streaming depuis Kafka")
    ap.add_argument("--demo", choices=["console", "watermark", "continu"], default="console")
    ap.add_argument("--duree", type=int, default=70, help="durée de la démonstration (s)")
    args = ap.parse_args()

    spark = get_spark("Pedali-Partie4-Streaming-" + args.demo)
    spark.conf.set("spark.sql.shuffle.partitions", "4")   # petit état, 4 cœurs
    wait_for_executors(spark, expected=2)
    print("Spark {} | Kafka {} / topic {} | démo {}".format(
        spark.version, KAFKA_BOOTSTRAP, KAFKA_TOPIC, args.demo), flush=True)

    if args.demo == "console":
        demo_console(spark, args.duree)
    elif args.demo == "watermark":
        demo_watermark(spark, args.duree)
    else:
        demo_continu(spark, args.duree)
    spark.stop()


if __name__ == "__main__":
    main()
