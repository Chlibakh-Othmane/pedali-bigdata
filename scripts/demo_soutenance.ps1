# =============================================================================
# demo_soutenance.ps1 - Démonstration guidée du projet Pedali.ma (≈ 8 minutes)
#
# Lancer depuis la racine du projet, dans PowerShell :
#   powershell -ExecutionPolicy Bypass -File scripts\demo_soutenance.ps1
#
# Chaque étape s'arrête sur « Entrée pour continuer » : tu expliques à l'oral,
# puis tu passes à la suite. Ctrl+C pour interrompre à tout moment.
# =============================================================================
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$W = "/home/jovyan/work"

function Etape($num, $titre, $dire) {
    Write-Host ""
    Write-Host ("=" * 78) -ForegroundColor DarkGreen
    Write-Host " ÉTAPE $num - $titre" -ForegroundColor Green
    Write-Host ("=" * 78) -ForegroundColor DarkGreen
    Write-Host " À dire : $dire" -ForegroundColor Gray
    Read-Host " [Entrée pour lancer]" | Out-Null
}

# --- 0. Vérifications (avant l'arrivée du jury) ------------------------------
Write-Host "Vérification de l'environnement..." -ForegroundColor Cyan
docker compose up -d 2>&1 | Out-Null
docker ps --format "table {{.Names}}\t{{.Status}}" | Select-String "NAMES|pedali"
$prod = docker exec pedali-jupyter sh -c "pgrep -f producer.py" 2>$null
if (-not $prod) {
    docker exec -d -w $W pedali-jupyter sh -c "python scripts/producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --stations data/stations.json > /tmp/producer.log 2>&1"
    Write-Host "Producteur Kafka démarré (20 événements/s)." -ForegroundColor Cyan
} else { Write-Host "Producteur Kafka déjà en cours." -ForegroundColor Cyan }
Start-Process "http://localhost:8080"
Start-Process "http://localhost:9001"

# --- 1. Architecture ----------------------------------------------------------
Etape 1 "Architecture et cluster" "6 conteneurs Docker : Kafka, Spark Master + 2 Workers, MinIO, Jupyter. Dans le navigateur : Spark Master avec 2 Workers ALIVE (port 8080) et le bucket lake dans MinIO (port 9001)."
docker ps --format "table {{.Names}}\t{{.Image}}\t{{.Status}}" | Select-String "NAMES|pedali"
docker exec pedali-minio mc ls local/lake/

# --- 2. Streaming + watermark --------------------------------------------------
Etape 2 "Partie 4 : streaming Kafka et watermark (≈ 2 min)" "Spark lit Kafka par micro-batches de 10 s. On injecte un événement en retard de 5 min (accepté) et un de 15 min (rejeté par le watermark de 10 min)."
docker exec -it -w $W pedali-jupyter python scripts/partie4_streaming.py --demo watermark --duree 90 2>&1 |
    Select-String -NotMatch "WARN|NativeCodeLoader|setLogLevel|Setting default"

# --- 3. Gold Delta ------------------------------------------------------------
Etape 3 "Partie 5 : couche Gold en Delta Lake (≈ 1 min)" "Les KPI par ville et par fenêtre de 10 min sont écrits en Delta par MERGE ; DESCRIBE HISTORY montre une version par micro-batch."
docker exec -it -w $W pedali-jupyter python scripts/partie5_pipeline.py --etape gold 2>&1 |
    Select-String -NotMatch "WARN|NativeCodeLoader|setLogLevel|Setting default"

# --- 4. Offsets et exactly-once -----------------------------------------------
Etape 4 "Partie 5 : offsets, checkpoint et exactly-once" "Spark ne committe pas ses offsets dans Kafka (aucun groupe Spark) : il les garde dans son checkpoint. Notre test d'arrêt de 2 min : 21 058 messages lus sur 21 058 attendus, 0 doublon."
docker exec pedali-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
docker exec pedali-minio mc cat local/lake/checkpoints/silver_trips_clean/offsets/65
Write-Host ""
Get-Content rapport\mesures\partie5_reprise.log | Select-String "PREUVES" -Context 0,12

# --- 5. Graphes ---------------------------------------------------------------
Etape 5 "Partie 6 : GraphX en Scala (≈ 1 min)" "Graphe stations -> trajets : PageRank, 4 composantes (une par ville), plus courts chemins ; résultats identiques à GraphFrames."
docker exec -w $W pedali-jupyter sh scripts/partie6_graphx.sh 2>&1 |
    Select-String "^\[temps\]|Composantes|composante |Écart|Somme des|Top 10|identiques|^\|S-"
Start-Process "rapport\captures\p6_reseau_marrakech.png"
Write-Host "Visualisation ouverte : boucle touristique S-MAR-002 -> 004 -> 005 en rouge." -ForegroundColor Cyan

# --- Fin ----------------------------------------------------------------------
Etape 6 "Fin de la démonstration" "Arrêt du producteur pour libérer les ressources."
docker exec pedali-jupyter pkill -f producer.py
Write-Host "Démonstration terminée." -ForegroundColor Green
