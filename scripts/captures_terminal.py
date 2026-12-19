"""Rend des sorties de commandes RÉELLES (fichiers de rapport/mesures) en images au style terminal."""
import html
import os
import re
import subprocess
import sys

P = r"C:\Users\User\Documents\Projet_Pedali"
M = os.path.join(P, "rapport", "mesures")
C = os.path.join(P, "rapport", "captures")
TMP = r"D:\tmp\captures_html"
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
PROMPT = r"PS C:\Users\User\Documents\Projet_Pedali>"
BRUIT = re.compile(r"^\d\d/\d\d/\d\d \d\d:\d\d:\d\d (WARN|INFO)|WARN |Setting default log level|setLogLevel|"
                   r"NativeCodeLoader|^\s*at |^scala>|Type :help|Type in expressions")


def lire(nom):
    with open(os.path.join(M, nom), encoding="utf-8", errors="replace") as f:
        return [l.rstrip("\n") for l in f if not BRUIT.search(l)]


def entre(lignes, debut, fin=None, inclure_fin=False, maxi=None):
    out, actif = [], False
    for l in lignes:
        if not actif and debut in l:
            actif = True
        if actif:
            if fin and fin in l and out:
                if inclure_fin:
                    out.append(l)
                break
            out.append(l)
    return out[:maxi] if maxi else out


def rendre(nom, titre, blocs, largeur=1500):
    corps = []
    n = 0
    for cmd, sortie in blocs:
        corps.append('<span class="p">{}</span> <span class="c">{}</span>'.format(html.escape(PROMPT), html.escape(cmd)))
        n += 1 + len(sortie)
        for l in sortie:
            e = html.escape(l)
            e = re.sub(r"(T-RETARD-05MIN|BroadcastHashJoin|MERGE|identiques : true|Classements identiques : true)", r'<b class="ok">\1</b>', e)
            e = re.sub(r"(T-RETARD-15MIN)", r'<b class="ko">\1</b>', e)
            corps.append(e)
        corps.append("")
        n += 1
    page = """<!doctype html><html><head><meta charset="utf-8"><style>
body{{margin:0;background:#0c0c0c}}
.w{{margin:0;border:1px solid #333;background:#0c0c0c}}
.t{{background:#1f1f1f;color:#ccc;font:13px 'Segoe UI',sans-serif;padding:7px 12px;border-bottom:1px solid #333}}
pre{{margin:0;padding:10px 14px;color:#cccccc;font:13px/18px Consolas,'Cascadia Mono',monospace;white-space:pre}}
.p{{color:#3b8eea}} .c{{color:#f1fa8c}} .ok{{color:#23d18b}} .ko{{color:#f14c4c}}
</style></head><body><div class="w"><div class="t">Windows PowerShell — {}</div><pre>{}</pre></div></body></html>""".format(
        html.escape(titre), "\n".join(corps))
    os.makedirs(TMP, exist_ok=True)
    h = os.path.join(TMP, nom + ".html")
    with open(h, "w", encoding="utf-8") as f:
        f.write(page)
    hauteur = 60 + 18 * n + 20
    out = os.path.join(C, nom + ".png")
    subprocess.run([EDGE, "--headless=new", "--disable-gpu", "--hide-scrollbars",
                    "--user-data-dir=" + os.path.join(TMP, "profil_" + nom),
                    "--window-size={},{}".format(largeur, hauteur), "--screenshot=" + out,
                    "file:///" + h.replace("\\", "/")], check=False, capture_output=True)
    print(nom, "->", os.path.exists(out), "({} lignes)".format(n))


DOCKER_P4 = "docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie4_streaming.py --demo watermark --duree 100"
wm = lire("partie4_watermark.log")
if "--avec-10" in sys.argv:
    rendre("10_p4_watermark_retard_15min", "Partie 4 : watermark de 10 min et événement en retard de 15 min", [
        (DOCKER_P4, entre(wm, "[suivi] fenetres_watermark batch   4", "[suivi] fenetres_watermark batch   6", maxi=40))])

g = lire("capture11_gold.log")
rendre("11_p5_gold_delta_describe_history", "Partie 5 : table Gold Delta et DESCRIBE HISTORY", [
    ("docker exec -it -w /home/jovyan/work pedali-jupyter python scripts/partie5_pipeline.py --etape gold",
     entre(g, "=== Gold kpi_city_10min", "=== Gold kpi_city_sliding", maxi=18) + [""] +
     entre(g, "=== DESCRIBE HISTORY", "Mesures enregistrées", maxi=18))], largeur=1650)

def fichier(n):
    return lire(n)

rendre("12_p5_kafka_consumer_groups", "Partie 5 : groupes de consommateurs Kafka", [
    ("docker exec pedali-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list", fichier("capture12a_groups_list.txt")),
    ("docker exec pedali-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pedali-silver", fichier("capture12c_groups_spark.txt")),
    ("docker exec pedali-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pedali-consumer-classique", fichier("capture12b_groups_describe.txt")),
], largeur=1450)

couches = fichier("capture13b_couches.txt")
rendre("13_mc_ls_lake_bronze_silver_gold", "mc ls : couches Bronze, Silver, Gold et checkpoints", [
    ("docker exec pedali-minio mc ls local/lake/", fichier("capture13a_lake.txt")),
    ("docker exec pedali-minio mc ls local/lake/bronze/", couches[0:3]),
    ("docker exec pedali-minio mc ls local/lake/silver/", couches[3:5]),
    ("docker exec pedali-minio mc ls local/lake/gold/", couches[5:9]),
    ("docker exec pedali-minio mc ls local/lake/checkpoints/", couches[9:]),
    ("docker exec pedali-minio mc ls --recursive local/lake/gold/kpi_city_10min/ | head -12", fichier("capture13c_gold_delta.txt")),
], largeur=1450)

gf = lire("partie6_graphframes.log")
rendre("14_p6_graphframes_motifs_reequilibrage", "Partie 6 : GraphFrames - motifs, scénarios injectés, rééquilibrage", [
    ("docker exec -w /home/jovyan/work pedali-jupyter python scripts/partie6_graphframes.py",
     entre(gf, "3b. Motifs", "3c. Corridors", maxi=16) +
     entre(gf, "Tournées de camion proposées", "======", maxi=9) +
     entre(gf, "6b. Vérification", "7. Export", maxi=7))], largeur=1650)

gx = lire("partie6_graphx.log")


def tableau_pr(lignes):
    entete = next(l for l in lignes if l.startswith("|id ") and "pagerank_graphx" in l)
    bord = next(l for l in lignes if l.startswith("+---------+----------+") and len(l) == len(entete))
    debut = lignes.index(entete)
    rangees = [l for l in lignes[debut:] if l.startswith("|S-")][:10]
    return [bord, entete, bord] + rangees + [bord]


rendre("15_p6_graphx_pagerank_comparaison", "Partie 6 : GraphX (Scala) - PageRank, composantes, comparaison avec GraphFrames", [
    ("docker exec -w /home/jovyan/work pedali-jupyter sh scripts/partie6_graphx.sh",
     list(dict.fromkeys(l for l in gx if l.startswith("[temps]") or l.startswith("Sommets") or l.startswith("Composantes") or l.startswith("  composante") or l.startswith("Stations de référence"))) +
     tableau_pr(gx) +
     [l for l in gx if l.startswith("Écart") or l.startswith("Somme des") or l.startswith("Top 10") or l.startswith("Classements")])],
       largeur=1500)
