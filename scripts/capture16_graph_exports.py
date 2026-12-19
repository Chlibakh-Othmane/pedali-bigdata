"""Capture 16 : exports Parquet de lake/gold/graph_analysis/ et schémas sommets / arêtes.

Réutilise les fonctions de rendu de captures_terminal.py (sorties réelles de rapport/mesures/).
    python scripts/capture16_graph_exports.py
"""
import os

ICI = os.path.dirname(os.path.abspath(__file__))
src = open(os.path.join(ICI, "captures_terminal.py"), encoding="utf-8").read()
exec(src.split("DOCKER_P4 =")[0])   # définitions : lire(), rendre(), chemins

GRAPH = "docker exec pedali-minio mc ls"
rendre("16_p6_graph_exports_schemas", "Partie 6 : exports Parquet du graphe et schémas sommets / arêtes", [
    (GRAPH + " local/lake/gold/graph_analysis/", lire("capture16a_graph_types.txt")),
    (GRAPH + " local/lake/gold/graph_analysis/type_resultat=pagerank_graphframes/", lire("capture16b_graph_villes.txt")),
    (GRAPH + " --recursive local/lake/gold/graph_analysis/type_resultat=motif_boucle_3/city=Marrakech/",
     lire("capture16c_graph_fichiers.txt")),
    ("spark.read.parquet(...).printSchema()   # sommets, arêtes par période, arêtes GraphX",
     [l for l in lire("capture16d_graph_schemas.txt") if l.strip()]),
], largeur=1450)
