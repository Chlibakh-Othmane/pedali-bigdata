"""
partie6_graphframes.py - Partie 6 (PySpark) : graphe orienté stations -> trajets avec GraphFrames.

Source : couche Silver lake/silver/trips_history/ (Partie 3 : une semaine de trajets
dédoublonnés et enrichis). Une semaine complète est nécessaire pour retrouver les flux
pendulaires (matin / soir) et les scénarios injectés par producer.py.

Étapes (numérotées comme l'énoncé) :
  1. sommets (stations) et arêtes TRIP agrégées par (src, dst) et par période ;
     arêtes orphelines exclues, boucles (départ = arrivée) traitées à part
  2. GraphFrame(vertices, edges) + contrôles par ville
  3. motifs find() : allers-retours, boucles de 3 stations, corridors ; degrés pondérés
     et solde net (arrivées - départs) par station et par période
  4. export Parquet pour GraphX (identifiant numérique VertexId)  -> partie6_graphx.scala
  5. PageRank GraphFrames (comparé ensuite à GraphX)
  6. recommandations de rééquilibrage + vérification des scénarios injectés
  7. export lake/gold/graph_analysis/ (partitionné par type de résultat et ville)
     + visualisation du réseau de Marrakech

Lancement :
  docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie6_graphframes.py
"""

import json
import math
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import functions as F, Window  # noqa: E402

from pedali_spark import (get_spark, wait_for_executors, schema_stations, BRONZE_STATIONS,  # noqa: E402
                          SILVER_HISTORY, GOLD_GRAPH, CHECKPOINTS, MESURES_DIR)

# Seuils explicites du rééquilibrage (question 6)
SEUIL_SOLDE_RELATIF = 0.20     # |solde net moyen par jour et par période| >= 20 % de la capacité
SEUIL_CORRIDOR = 25            # corridor « très fréquenté » : >= 25 trajets sur la semaine
NB_JOURS = 7                   # période couverte par l'historique (09 -> 15/11/2026)

mesures = {"temps_s": {}}


def chrono(label, fn):
    t0 = time.perf_counter()
    res = fn()
    mesures["temps_s"][label] = round(time.perf_counter() - t0, 3)
    print("[temps] {:<40s} {:>7.3f} s".format(label, mesures["temps_s"][label]), flush=True)
    return res


def titre(t):
    print("\n" + "=" * 78 + "\n" + t + "\n" + "=" * 78, flush=True)


def ecrire_gold(df, type_resultat):
    """lake/gold/graph_analysis/type_resultat=<x>/city=<y>/*.parquet
    (même arborescence qu'un partitionBy("type_resultat", "city"))."""
    (df.write.mode("overwrite").partitionBy("city")
       .parquet("{}/type_resultat={}".format(GOLD_GRAPH, type_resultat)))


def main():
    spark = get_spark("Pedali-Partie6-GraphFrames")
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    wait_for_executors(spark, expected=2)
    spark.sparkContext.setCheckpointDir(CHECKPOINTS + "/graphframes")
    from graphframes import GraphFrame

    # ------------------------------------------------------------------------------
    titre("1. Préparation des sommets et des arêtes")
    stations = spark.read.schema(schema_stations()).json(BRONZE_STATIONS)
    sommets = stations.select(F.col("station_id").alias("id"), "name", "city", "district",
                              "zone_type", "capacity", "latitude", "longitude").cache()

    termines = (spark.read.parquet(SILVER_HISTORY)
                .filter(F.col("status") == "ENDED")
                .withColumn("heure", F.hour("event_time"))
                # période de la journée (heure de fin du trajet, UTC = heure locale simulée)
                .withColumn("period", F.when((F.col("heure") >= 6) & (F.col("heure") < 10), "matin")
                                       .when((F.col("heure") >= 10) & (F.col("heure") < 16), "journee")
                                       .when((F.col("heure") >= 16) & (F.col("heure") < 20), "soir")
                                       .otherwise("nuit"))
                .select(F.col("start_station").alias("src"), F.col("end_station").alias("dst"),
                        "city", "period", "duration_s", "distance_km", "trip_id")).cache()

    ids = sommets.select("id")
    valides = (termines.join(ids.withColumnRenamed("id", "src"), "src", "left_semi")
                       .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi"))
    nb_termines = termines.count()
    nb_orphelins = nb_termines - valides.count()
    boucles_trajets = valides.filter("src = dst")
    trajets = valides.filter("src <> dst").cache()          # multigraphe : 1 arête par trajet
    print("Trajets terminés (Silver)     : {}".format(nb_termines))
    print("Arêtes orphelines exclues     : {}  (station d'arrivée absente du référentiel)".format(nb_orphelins))
    print("Boucles (départ = arrivée)    : {}  -> traitées à part (balades)".format(boucles_trajets.count()))
    print("Trajets conservés (src <> dst): {}".format(trajets.count()))

    def agreger(df, cles):
        return (df.groupBy(*cles)
                .agg(F.count("*").alias("nb_trajets"),
                     F.round(F.avg("duration_s"), 1).alias("duree_moy_s"),
                     F.round(F.avg("distance_km"), 2).alias("distance_moy_km")))

    aretes = agreger(trajets, ["src", "dst", "city"]).cache()                 # arêtes pondérées
    aretes_periode = agreger(trajets, ["src", "dst", "city", "period"]).cache()
    boucles = agreger(boucles_trajets, ["src", "city"]).orderBy(F.desc("nb_trajets"))
    print("Arêtes agrégées (src, dst)    : {}   | par période : {}".format(aretes.count(), aretes_periode.count()))
    aretes.orderBy(F.desc("nb_trajets")).show(5, truncate=False)

    # ------------------------------------------------------------------------------
    titre("2. GraphFrame et contrôles par ville")
    g = GraphFrame(sommets, aretes)              # graphe orienté pondéré (attribut nb_trajets)
    controle = (sommets.groupBy("city").agg(F.count("*").alias("sommets"))
                .join(aretes.groupBy("city").agg(F.count("*").alias("aretes"),
                                                 F.sum("nb_trajets").alias("trajets")), "city")
                .orderBy("city"))
    controle.show()
    orphelines = (g.edges.join(g.vertices.select(F.col("id").alias("src")), "src", "left_anti")
                  .union(g.edges.join(g.vertices.select(F.col("id").alias("dst")), "dst", "left_anti")
                         .select(g.edges.columns)))
    print("Arêtes orphelines dans le GraphFrame : {}".format(orphelines.count()))
    inter_villes = (g.triplets.filter(F.col("src.city") != F.col("dst.city")).count())
    print("Arêtes entre deux villes différentes : {}".format(inter_villes))
    mesures["controle_par_ville"] = [r.asDict() for r in controle.collect()]
    mesures["orphelines_exclues"] = nb_orphelins

    # ------------------------------------------------------------------------------
    titre("3a. Motifs : allers-retours (a)-[e1]->(b); (b)-[e2]->(a)")
    aller_retour = chrono("motif aller-retour", lambda: (
        g.find("(a)-[e1]->(b); (b)-[e2]->(a)")
         .filter("a.id < b.id")                          # chaque paire une seule fois
         .select(F.col("a.city").alias("city"), F.col("a.id").alias("station_a"),
                 F.col("b.id").alias("station_b"), F.col("e1.nb_trajets").alias("a_vers_b"),
                 F.col("e2.nb_trajets").alias("b_vers_a"),
                 (F.col("e1.nb_trajets") + F.col("e2.nb_trajets")).alias("total"))
         .orderBy(F.desc("total")).cache()))
    print("Paires en aller-retour : {}".format(aller_retour.count()))
    aller_retour.show(8, truncate=False)

    titre("3b. Motifs : boucles de 3 stations (a)->(b)->(c)->(a)")
    boucles3 = chrono("motif boucle 3 stations", lambda: (
        g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
         .filter("a.id < b.id AND a.id < c.id")          # une rotation par cycle
         .select(F.col("a.city").alias("city"), F.col("a.id").alias("station_a"),
                 F.col("b.id").alias("station_b"), F.col("c.id").alias("station_c"),
                 F.least("e1.nb_trajets", "e2.nb_trajets", "e3.nb_trajets").alias("flux_min"),
                 (F.col("e1.nb_trajets") + F.col("e2.nb_trajets") + F.col("e3.nb_trajets")).alias("total"))
         .orderBy(F.desc("flux_min"), F.desc("total")).cache()))
    print("Boucles de 3 stations : {}".format(boucles3.count()))
    boucles3.show(8, truncate=False)

    titre("3c. Corridors très fréquentés (nb_trajets >= {})".format(SEUIL_CORRIDOR))
    corridors = (g.edges.filter(F.col("nb_trajets") >= SEUIL_CORRIDOR)
                 .orderBy(F.desc("nb_trajets")).cache())
    print("Corridors : {}".format(corridors.count()))
    corridors.show(10, truncate=False)

    titre("3d. Degrés pondérés et solde net par station et par période")
    # inDegrees/outDegrees comptent les arêtes ; pondérés = somme de nb_trajets
    deg_brut = chrono("degrés GraphFrames (in/out)", lambda: g.inDegrees.join(g.outDegrees, "id", "outer").count())
    entrants = aretes_periode.groupBy(F.col("dst").alias("id"), "period").agg(F.sum("nb_trajets").alias("arrivees"))
    sortants = aretes_periode.groupBy(F.col("src").alias("id"), "period").agg(F.sum("nb_trajets").alias("departs"))
    solde = (entrants.join(sortants, ["id", "period"], "outer").na.fill(0, ["arrivees", "departs"])
             .withColumn("solde_net", F.col("arrivees") - F.col("departs"))
             .join(sommets.select("id", "city", "zone_type", "capacity"), "id")
             .withColumn("solde_jour", F.round(F.col("solde_net") / NB_JOURS, 2))
             .withColumn("solde_relatif", F.round(F.col("solde_jour") / F.col("capacity"), 3))
             .cache())
    solde_total = (solde.groupBy("id", "city", "zone_type", "capacity")
                   .agg(F.sum("arrivees").alias("arrivees"), F.sum("departs").alias("departs"),
                        F.sum("solde_net").alias("solde_net"))
                   .withColumn("solde_relatif_jour", F.round(F.col("solde_net") / NB_JOURS / F.col("capacity"), 3))
                   .cache())
    print("Stations « sources » (se vident) :")
    solde_total.orderBy("solde_net").show(5, truncate=False)
    print("Stations « puits » (saturent) :")
    solde_total.orderBy(F.desc("solde_net")).show(5, truncate=False)
    print("Solde net moyen par type de zone et par période (flux pendulaires) :")
    pendulaire = (solde.filter(F.col("zone_type").isin("residentiel", "centre_affaires", "universite"))
                  .groupBy("zone_type").pivot("period", ["matin", "journee", "soir", "nuit"])
                  .agg(F.round(F.sum("solde_net") / NB_JOURS, 1)).orderBy("zone_type"))
    pendulaire.show()

    # ------------------------------------------------------------------------------
    titre("4. Export pour GraphX (VertexId numérique)")
    w = Window.orderBy("id")
    sommets_vid = sommets.withColumn("vid", F.row_number().over(w).cast("long"))
    vid = sommets_vid.select("id", "vid")
    trajets_vid = (trajets.join(vid.withColumnRenamed("id", "src").withColumnRenamed("vid", "src_vid"), "src")
                   .join(vid.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dst_vid"), "dst")
                   .select("src_vid", "dst_vid", "src", "dst", "city", "period"))
    sommets_vid.write.mode("overwrite").parquet(GOLD_GRAPH + "/graphx_input/vertices")
    trajets_vid.write.mode("overwrite").parquet(GOLD_GRAPH + "/graphx_input/edges")
    print("Sommets : {} | arêtes (1 par trajet) : {} -> {}/graphx_input/".format(
        sommets_vid.count(), trajets_vid.count(), GOLD_GRAPH))

    # ------------------------------------------------------------------------------
    titre("5. PageRank GraphFrames (multigraphe : 1 arête par trajet = pondération)")
    g_trajets = GraphFrame(sommets, trajets.select("src", "dst", "city"))
    pr = chrono("PageRank GraphFrames (20 itérations)",
                lambda: g_trajets.pageRank(resetProbability=0.15, maxIter=20).vertices.cache())
    pr.count()
    deg_gf = (g_trajets.inDegrees.join(g_trajets.outDegrees, "id", "outer").na.fill(0))
    pagerank = (pr.select("id", "city", "zone_type", "capacity", F.round("pagerank", 4).alias("pagerank"))
                .join(deg_gf, "id", "left").na.fill(0, ["inDegree", "outDegree"]).cache())
    pagerank.orderBy(F.desc("pagerank")).show(10, truncate=False)
    rang = Window.partitionBy("city").orderBy(F.desc("pagerank"))
    pagerank = pagerank.withColumn("rang_ville", F.row_number().over(rang)).cache()
    pagerank.write.mode("overwrite").parquet(GOLD_GRAPH + "/graphx_input/pagerank_graphframes")

    # ------------------------------------------------------------------------------
    titre("6. Recommandations de rééquilibrage (seuil |solde/jour| >= {:.0%} de la capacité)".format(SEUIL_SOLDE_RELATIF))
    q75 = pagerank.approxQuantile("pagerank", [0.75], 0.01)[0]
    alertes = (solde.filter(F.abs("solde_relatif") >= SEUIL_SOLDE_RELATIF)
               .join(pagerank.select("id", "pagerank"), "id")
               .withColumn("action", F.when(F.col("solde_net") < 0, "REAPPROVISIONNER").otherwise("DELESTER"))
               .withColumn("priorite", F.when(F.col("pagerank") >= q75, "haute (station centrale)").otherwise("normale"))
               .orderBy("city", "period", "solde_relatif"))
    alertes_l = alertes.collect()
    print("Stations en alerte (station x période) : {}".format(len(alertes_l)))
    alertes.select("city", "period", "id", "zone_type", "capacity", "solde_jour", "solde_relatif",
                   "action", "priorite").show(40, truncate=False)

    # Couples source -> cible pour les camions, par ville et par période.
    # Chaque station en alerte est servie :
    #   - REAPPROVISIONNER : on prend les vélos dans les stations excédentaires (solde > 0)
    #     de la même ville et de la même période, les plus excédentaires puis les plus proches ;
    #   - DELESTER : on emmène le surplus vers les stations déficitaires (solde < 0).
    # Quantités en vélos par jour (moyenne de la semaine), arrondies à 0,1.
    coords = {r["id"]: (r["latitude"], r["longitude"]) for r in sommets.collect()}

    def km(a, b):
        (la1, lo1), (la2, lo2) = coords[a], coords[b]
        h = (math.sin(math.radians(la2 - la1) / 2) ** 2 + math.cos(math.radians(la1))
             * math.cos(math.radians(la2)) * math.sin(math.radians(lo2 - lo1) / 2) ** 2)
        return 6371 * 2 * math.asin(math.sqrt(h))

    soldes = {}
    for r in solde.select("id", "city", "period", "solde_jour").collect():
        soldes.setdefault((r["city"], r["period"]), {})[r["id"]] = r["solde_jour"]
    camions = []
    for a in sorted(alertes_l, key=lambda r: -abs(r["solde_jour"])):
        pool = soldes[(a["city"], a["period"])]
        besoin = abs(a["solde_jour"])
        signe = 1 if a["solde_jour"] < 0 else -1        # déficit : on cherche des excédents
        cands = sorted([s for s, v in pool.items() if s != a["id"] and signe * v > 0.5],
                       key=lambda s: (-signe * pool[s], km(a["id"], s)))
        for s in cands:
            if besoin <= 0.05:
                break
            q = round(min(besoin, signe * pool[s]), 1)
            depuis, vers = (s, a["id"]) if signe == 1 else (a["id"], s)
            camions.append({"city": a["city"], "period": a["period"], "depuis": depuis, "vers": vers,
                            "velos_par_jour": q, "distance_km": round(km(depuis, vers), 1),
                            "motif": "{} {}".format(a["action"].lower(), a["id"])})
            pool[s] -= signe * q
            besoin -= q
    print("\nTournées de camion proposées : {}".format(len(camions)))
    for c in camions[:15]:
        print("  {city:<10s} {period:<8s} {depuis} -> {vers}  ~{velos_par_jour} vélos/jour  ({distance_km} km)".format(**c))

    titre("6b. Vérification des scénarios injectés par producer.py")
    rang_drain = [r["id"] for r in solde_total.orderBy("solde_net").limit(5).collect()]
    drain = solde_total.filter(F.col("id") == "S-CAS-074").first()
    print("Station qui se vide (S-CAS-074) : solde net {} sur la semaine ({} / jour, {:.0%} de sa capacité) "
          "-> rang {} des sources".format(drain["solde_net"], round(drain["solde_net"] / NB_JOURS, 1),
                                          drain["solde_relatif_jour"],
                                          rang_drain.index("S-CAS-074") + 1 if "S-CAS-074" in rang_drain else ">5"))
    tour = boucles3.filter((F.col("station_a") == "S-MAR-002") & (F.col("station_b").isin("S-MAR-004", "S-MAR-005"))).first()
    rang_tour = [(r["station_a"], r["station_b"], r["station_c"]) for r in boucles3.limit(3).collect()]
    print("Boucle touristique S-MAR-002 -> 004 -> 005 : {} | top 3 des boucles : {}".format(
        "trouvée, flux minimal {} trajets".format(tour["flux_min"]) if tour else "NON trouvée", rang_tour))
    pend = {r["zone_type"]: r.asDict() for r in pendulaire.collect()}
    print("Flux pendulaires (solde/jour) : résidentiel matin {} / soir {} ; centre d'affaires matin {} / soir {}".format(
        pend["residentiel"]["matin"], pend["residentiel"]["soir"],
        pend["centre_affaires"]["matin"], pend["centre_affaires"]["soir"]))

    # ------------------------------------------------------------------------------
    titre("7. Export Gold lake/gold/graph_analysis/ (type_resultat / city)")
    ecrire_gold(sommets, "sommets")
    ecrire_gold(aretes_periode, "aretes_par_periode")
    ecrire_gold(boucles, "boucles_balades")
    ecrire_gold(aller_retour, "motif_aller_retour")
    ecrire_gold(boucles3, "motif_boucle_3")
    ecrire_gold(corridors, "corridors")
    ecrire_gold(solde, "solde_net_periode")
    ecrire_gold(pagerank, "pagerank_graphframes")
    ecrire_gold(alertes, "alertes_reequilibrage")
    if camions:
        ecrire_gold(spark.createDataFrame(camions), "tournees_camions")
    print("Export terminé.")

    # Visualisation : réseau de Marrakech (taille = PageRank, épaisseur = nb de trajets)
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import networkx as nx
        ville = "Marrakech"
        noeuds = {r["id"]: r.asDict() for r in pagerank.filter(F.col("city") == ville)
                  .join(sommets.select("id", "latitude", "longitude", "name"), "id").collect()}
        liens = [r.asDict() for r in aretes.filter(F.col("city") == ville).collect()]
        G = nx.DiGraph()
        for n, a in noeuds.items():
            G.add_node(n, pos=(a["longitude"], a["latitude"]))
        for l in liens:
            G.add_edge(l["src"], l["dst"], w=l["nb_trajets"])
        pos = nx.get_node_attributes(G, "pos")
        prmax = max(a["pagerank"] for a in noeuds.values())
        wmax = max(l["nb_trajets"] for l in liens)
        fig, ax = plt.subplots(figsize=(11, 9))
        nx.draw_networkx_edges(G, pos, ax=ax, width=[0.2 + 3 * G[u][v]["w"] / wmax for u, v in G.edges()],
                               alpha=0.25, edge_color="#4a6fa5", arrows=False)
        # Corridors très fréquentés, opaques et par-dessus (la boucle touristique ressort)
        forts = [(u, v) for u, v in G.edges() if G[u][v]["w"] >= SEUIL_CORRIDOR]
        nx.draw_networkx_edges(G, pos, ax=ax, edgelist=forts, width=[1 + 6 * G[u][v]["w"] / wmax for u, v in forts],
                               edge_color="#c1121f", alpha=0.9, arrows=True, arrowsize=18,
                               connectionstyle="arc3,rad=0.12")
        couleurs = {"tourisme": "#e07a5f", "gare": "#3d405b", "centre_affaires": "#81b29a",
                    "residentiel": "#f2cc8f", "universite": "#9b5de5", "commercial": "#00bbf9", "plage": "#00f5d4"}
        nx.draw_networkx_nodes(G, pos, ax=ax, node_size=[40 + 1400 * noeuds[n]["pagerank"] / prmax for n in G.nodes()],
                               node_color=[couleurs.get(noeuds[n]["zone_type"], "#999") for n in G.nodes()],
                               edgecolors="#222", linewidths=0.5)
        top = sorted(noeuds.values(), key=lambda a: -a["pagerank"])[:6]
        nx.draw_networkx_labels(G, pos, labels={a["id"]: a["id"] for a in top}, font_size=8, ax=ax)
        for z, c in couleurs.items():
            ax.scatter([], [], c=c, label=z, s=60, edgecolors="#222")
        ax.legend(title="Type de zone", loc="lower left", fontsize=8)
        ax.set_title("Réseau Pedali - {} : taille = PageRank, épaisseur = nombre de trajets".format(ville))
        ax.set_xlabel("longitude")
        ax.set_ylabel("latitude")
        out = "/home/jovyan/work/rapport/captures/p6_reseau_{}.png".format(ville.lower())
        fig.savefig(out, dpi=130, bbox_inches="tight")
        print("Visualisation enregistrée :", out)
    except Exception as exc:
        print("Visualisation impossible :", exc)

    # Mesures pour le rapport
    mesures.update({
        "nb_trajets_termines": nb_termines, "nb_trajets_graphe": trajets.count(),
        "nb_boucles_balades": boucles_trajets.count(), "nb_aretes": aretes.count(),
        "nb_aller_retour": aller_retour.count(), "nb_boucles_3": boucles3.count(),
        "nb_corridors": corridors.count(),
        "top_boucles_3": [r.asDict() for r in boucles3.limit(5).collect()],
        "top_aller_retour": [r.asDict() for r in aller_retour.limit(5).collect()],
        "top_corridors": [r.asDict() for r in corridors.limit(8).collect()],
        "top_sources": [r.asDict() for r in solde_total.orderBy("solde_net").limit(5).collect()],
        "top_puits": [r.asDict() for r in solde_total.orderBy(F.desc("solde_net")).limit(5).collect()],
        "pendulaire": [r.asDict() for r in pendulaire.collect()],
        "top_pagerank": [r.asDict() for r in pagerank.orderBy(F.desc("pagerank")).limit(10).collect()],
        "nb_alertes": len(alertes_l), "tournees": camions,
        "drain_S_CAS_074": drain.asDict(), "boucle_touristique": tour.asDict() if tour else None,
        "q75_pagerank": q75,
    })
    os.makedirs(MESURES_DIR, exist_ok=True)
    with open(os.path.join(MESURES_DIR, "partie6_graphframes.json"), "w", encoding="utf-8") as f:
        json.dump(mesures, f, ensure_ascii=False, indent=2, default=str)
    print("Mesures enregistrées.")
    spark.stop()


if __name__ == "__main__":
    main()
