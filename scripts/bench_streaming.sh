#!/usr/bin/env bash
# Benchmarks streaming (section 6, scalabilité) : un essai par débit / scénario.
#   ./scripts/bench_streaming.sh                 # 100/s, 500/s, 1000/s, pic 100->1000/s, tardifs, doublons
#   ./scripts/bench_streaming.sh 100 2000        # débits choisis
# Chaque essai : topics recréés, état effacé, job lancé, producteur pendant DUREE s,
# 60 s de vidange, arrêt, bilan (resultats/streaming_<essai>_*.json).
# Si le producteur affiche « retard », c'est lui le goulot : relevé dans producteur.log.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
DUREE=${DUREE:-180}

essai() {  # $1 = débit, $2 = scénario
  local nom="${2}_${1}"
  local out=resultats/streaming/$nom
  mkdir -p "$out"
  rm -f "$out"/*.jsonl
  echo "=== essai $nom ($DUREE s) ==="
  $PY -m src.streaming.creer_topics --supprimer >/dev/null
  $PY -m src.streaming.job_streaming --essai "$nom" --reinitialiser > "$out/job.log" 2>&1 &
  local job=$!
  sleep 15
  $PY generer_donnees_projet.py --flux --cible kafka --serveur "${KAFKA_BOOTSTRAP:-localhost:9092}" \
      --debit "$1" --duree "$DUREE" --scenario "$2" --echelle 0.1 > "$out/producteur.log" 2>&1
  sleep 60
  kill -INT $job 2>/dev/null || true
  wait $job 2>/dev/null || true
  grep -c "retard" "$out/producteur.log" | xargs -I{} echo "  avertissements de retard du producteur : {}"
  $PY -m src.streaming.verifier --essai "$nom" > "$out/bilan.json" 2> "$out/verifier.log" || echo "  verifier en échec"
}

if [ $# -gt 0 ]; then
  for d in "$@"; do essai "$d" normal; done
else
  essai 100 normal
  essai 500 normal
  essai 1000 normal
  essai 100 pic          # 100/s -> 1000/s sur la durée
  essai 100 tardifs      # 5 % d'événements 2 à 15 min dans le passé
  essai 100 doublons
fi
