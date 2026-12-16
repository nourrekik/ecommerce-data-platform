"""Résume un journal de sonde de panne : fenêtres d'indisponibilité et temps de récupération.

Usage : python scripts/analyser_sonde.py resultats/pannes/cockroach_<id>
"""
import json
import re
import statistics
import sys
from pathlib import Path

d = Path(sys.argv[1])
ev = [json.loads(l) for l in open(d / "sonde.jsonl")]
chrono = (d / "chronologie.log").read_text() if (d / "chronologie.log").exists() else ""
actions = [(int(t), a) for t, a in re.findall(r"\[t=(\d+)s\] (docker \w+ \w+)", chrono)]

fenetres, debut = [], None
for e in ev:
    if not e["ok"] and debut is None:
        debut = e["t"]
    if e["ok"] and debut is not None:
        fenetres.append({"debut_s": debut, "fin_s": e["t"], "duree_s": round(e["t"] - debut, 1)})
        debut = None
if debut is not None:
    fenetres.append({"debut_s": debut, "fin_s": None, "duree_s": None})

phases = []
bornes = [0] + [t for t, _ in actions] + [10**9]
noms = ["3 nœuds"] + [a for _, a in actions]
for i, nom in enumerate(noms):
    xs = [e for e in ev if bornes[i] <= e["t"] < bornes[i + 1]]
    if xs:
        ok = [e for e in xs if e["ok"]]
        phases.append({"apres": nom, "tentatives": len(xs), "succes": len(ok),
                       "latence_ms_mediane": statistics.median(e["latence_ms"] for e in ok) if ok else None,
                       "erreurs": sorted({e.get("erreur") for e in xs if not e["ok"]})})

for a_t, a in actions:   # temps de récupération : du redémarrage au premier succès
    if "start" in a:
        suivant = next((e["t"] for e in ev if e["t"] >= a_t and e["ok"]), None)
        phases.append({"recuperation_apres": a, "premier_succes_s_apres_action": None if suivant is None
                       else round(suivant - a_t, 1)})

res = {"actions": actions, "fenetres_indisponibilite": fenetres, "phases": phases}
(d / "analyse.json").write_text(json.dumps(res, indent=2, ensure_ascii=False))
print(json.dumps(res, indent=2, ensure_ascii=False))
