#!/usr/bin/env bash
# Expérience skew (section 6) : données équilibrées vs déséquilibrées (40 % sur P00042), puis corrections.
# Même échelle et même graine pour les deux jeux ; seul --skew change.
#   ECHELLE=0.5 ./scripts/bench_skew.sh
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}
E=${ECHELLE:-0.5}
REP=${REPETITIONS:-3}

for cas in equilibre desequilibre; do
  if [ $cas = equilibre ]; then opt=""; else opt="--skew 0.4"; fi
  D=donnees_${cas}_e$E
  L=lakehouse_${cas}_e$E
  [ -f $D/_resume.json ] || $PY generer_donnees_projet.py --echelle $E $opt --sortie $D >/dev/null
  if [ ! -d $L/silver/interactions ]; then
    echo "construction Bronze/Silver pour $cas (échelle $E)"
    DONNEES_DIR=$D LAKEHOUSE_DIR=$L $PY -m src.lakehouse.bronze  2>&1 | sh scripts/filtre_logs.sh | tail -2
    DONNEES_DIR=$D LAKEHOUSE_DIR=$L $PY -m src.lakehouse.silver  2>&1 | sh scripts/filtre_logs.sh | tail -1
  fi
  LAKEHOUSE_DIR=$L $PY -m src.batch.bench_spark skew --etiquette ${cas}_e$E --repetitions $REP 2>&1 \
    | sh scripts/filtre_logs.sh
done
