#!/usr/bin/env bash
# Protocole de panne du pipeline streaming (missions 5 et 7) : arrêt brutal puis reprise.
#
#   t=0    topics recréés, checkpoints et tables flux_* effacés ; job Spark lancé
#   t=10   producteur : --debit 100 --duree 150 --scenario ${SCENARIO:-doublons}
#   t=70   kill -9 du driver Spark ET de sa JVM (aucun arrêt propre, pas de commit de fin)
#   t=100  relance du job avec les MÊMES checkpoints (reprise aux offsets du dernier batch validé)
#   t=220  arrêt ; bilan : messages Kafka vs Bronze vs Silver (pertes, doublons, double écriture)
#
# Ce test montre une REPRISE de traitement (driver unique), pas une haute disponibilité :
# pendant 30 s rien n'est traité ; les messages s'accumulent dans Kafka et sont rattrapés.
# Prérequis : docker compose --profile kafka up -d
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
SCENARIO=${SCENARIO:-doublons}
ESSAI=panne_streaming_${SCENARIO}_$(date +%Y%m%d_%H%M%S)
OUT=resultats/pannes/$ESSAI
mkdir -p "$OUT"
T0=$(date +%s)
log() { echo "$(date +%T) [t=$(( $(date +%s) - T0 ))s] $*" | tee -a "$OUT/chronologie.log"; }

tuer_job() {   # tue le driver python et la JVM Spark qu'il a lancée
  local pid=$1
  local enfants; enfants=$(pgrep -P "$pid" || true)
  kill -9 "$pid" $enfants 2>/dev/null || true
}

$PY -m src.streaming.creer_topics --supprimer | tee -a "$OUT/chronologie.log"
log "lancement du job (réinitialisé)"
$PY -m src.streaming.job_streaming --essai "$ESSAI" --reinitialiser > "$OUT/job_1.log" 2>&1 &
JOB=$!
sleep 10
log "lancement du producteur (scénario $SCENARIO)"
$PY generer_donnees_projet.py --flux --cible kafka --serveur "${KAFKA_BOOTSTRAP:-localhost:9092}" \
    --debit 100 --duree 150 --scenario "$SCENARIO" --echelle 0.1 > "$OUT/producteur.log" 2>&1 &
PROD=$!
sleep 60
log "PANNE : kill -9 du job (pid $JOB)"
tuer_job $JOB
sleep 30
log "REPRISE : relance du job sur les mêmes checkpoints"
$PY -m src.streaming.job_streaming --essai "$ESSAI" > "$OUT/job_2.log" 2>&1 &
JOB=$!
wait $PROD
log "producteur terminé : $(tail -1 "$OUT/producteur.log")"
sleep 60
log "arrêt propre du job"
kill -INT $JOB 2>/dev/null || true
wait $JOB 2>/dev/null || true
$PY -m src.streaming.verifier --essai "$ESSAI" > "$OUT/bilan.json" 2> "$OUT/verifier.log" || true
$PY scripts/reprise_streaming.py "$ESSAI" | tee -a "$OUT/chronologie.log"
