#!/usr/bin/env bash
# Protocole de panne CockroachDB (missions 1, 2 et 7) : tolérance à la perte d'un nœud sur 3,
# indisponibilité (choix CP) quand le quorum est perdu, reprise au redémarrage.
#
#   t=0   sonde d'écriture/lecture toutes les 0,5 s via roach1 (port 26257)
#   t=20  arrêt brutal de roach3 (docker kill)       -> 2/3 réplicas : écritures toujours acceptées
#   t=50  arrêt brutal de roach2                      -> 1/3 : quorum Raft perdu, écritures refusées
#   t=80  redémarrage de roach2                       -> quorum retrouvé, reprise
#   t=110 redémarrage de roach3                       -> rattrapage du réplica (snapshot Raft)
#   t=150 fin ; vérification qu'aucune écriture acquittée n'a été perdue
#
# Prérequis : docker compose --profile cockroach up -d ; schéma créé (charger_cockroach ou 01_schema.sql)
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
ID=$(date +%Y%m%d_%H%M%S)
OUT=resultats/pannes/cockroach_$ID
mkdir -p "$OUT"
log() { echo "$(date +%T) [t=$(( $(date +%s) - T0 ))s] $*" | tee -a "$OUT/chronologie.log"; }
etat() { docker compose exec -T roach1 ./cockroach node status --insecure --host=roach1:26257 \
          --format=table 2>&1 | tee -a "$OUT/chronologie.log" || true; }

T0=$(date +%s)
log "début, sonde lancée"
$PY -m src.stockage.sonde_cockroach --duree 150 --sortie "$OUT/sonde.jsonl" > "$OUT/bilan_sonde.json" &
SONDE=$!
etat
sleep 20; log "docker kill roach3";      docker compose kill roach3 >/dev/null
sleep 30; log "docker kill roach2";      docker compose kill roach2 >/dev/null
sleep 30; log "docker start roach2";     docker compose start roach2 >/dev/null
sleep 30; log "docker start roach3";     docker compose start roach3 >/dev/null
sleep 10; etat
wait $SONDE
log "fin ; bilan sonde : $(cat "$OUT/bilan_sonde.json")"
$PY scripts/analyser_sonde.py "$OUT" | tee -a "$OUT/chronologie.log"
