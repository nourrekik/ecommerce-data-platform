"""Mesure la reprise d'un essai streaming interrompu à partir de ses journaux.

- temps de rattrapage : de la relance du job au premier micro-batch dont le retard Kafka
  (offsets disponibles - offsets lus) redevient inférieur à 2 s de débit ;
- micro-batches rejoués : batch_id présents avant l'arrêt et vus de nouveau après la relance ;
- pertes / doublons : lus dans le bilan du vérificateur (resultats/streaming_<essai>_*.json).

Usage : python scripts/reprise_streaming.py <essai>
"""
import glob
import json
import sys
from pathlib import Path

RAC = Path(__file__).resolve().parents[1]
essai = sys.argv[1]
d = RAC / "resultats" / "streaming" / essai
evts = [json.loads(l) for l in open(d / "evenements.jsonl")]
prog = [json.loads(l) for l in open(d / "progress.jsonl")]
lancements = [e["t"] for e in evts if e["evt"] == "lancement"]
res = {"essai": essai, "lancements": len(lancements)}
if len(lancements) >= 2:
    relance = lancements[1]
    avant = [p for p in prog if p["t"] < relance and p["requete"] == "bronze_flux"]
    apres = [p for p in prog if p["t"] >= relance and p["requete"] == "bronze_flux"]
    dernier_avant = avant[-1]["t"] if avant else None
    res["interruption_s"] = round(relance - dernier_avant, 1) if dernier_avant else None

    def retard(p):
        try:
            return (sum(int(o) for tp in p["offsets_dispo"].values() for o in tp.values())
                    - sum(int(o) for tp in p["offsets_fin"].values() for o in tp.values()))
        except Exception:
            return None
    res["retard_max_apres_relance"] = max((retard(p) or 0) for p in apres) if apres else None
    rattrape = next((p for p in apres if retard(p) is not None and retard(p) < 200 and p["lignes_entree"] > 0), None)
    res["rattrapage_s_apres_relance"] = round(rattrape["t"] - relance, 1) if rattrape else None
    ids_avant = {(p["requete"], p["batch_id"]) for p in prog if p["t"] < relance}
    res["batches_rejoues"] = sorted({f"{r}#{b}" for r, b in ((p["requete"], p["batch_id"]) for p in prog
                                     if p["t"] >= relance) if (r, b) in ids_avant})
bilans = sorted(glob.glob(str(RAC / "resultats" / f"streaming_{essai}_*.json")))
if bilans:
    b = json.load(open(bilans[-1]))["bilan"]
    res["bronze"] = b["bronze"]
    res["clicks"] = b["clicks"]
    res["fenetres_1min"] = b["fenetres_1min"]
(d / "reprise.json").write_text(json.dumps(res, indent=2, ensure_ascii=False))
print(json.dumps(res, indent=2, ensure_ascii=False))
