"""Scalabilité batch (section 6) : pipeline Bronze -> Silver -> Gold à plusieurs volumes.

Pour chaque échelle : génération (graine 42) dans donnees_e<echelle>, lakehouse séparé
lakehouse_e<echelle>, puis N répétitions de bronze (--forcer), silver et gold, chacun dans un
processus Spark neuf (pas de cache partagé entre étapes ni entre répétitions). On rapporte la
médiane de chaque étape et le débit (interactions brutes par seconde).

Usage : python -m src.batch.bench_scalabilite --echelles 0.1 0.5 1 [--repetitions 3]
"""
import argparse
import glob
import json
import os
import statistics
import subprocess
import sys
import time

from src.commun import RACINE, enregistrer, resume_generation


def dernier(nom, apres):
    fs = [f for f in glob.glob(str(RACINE / "resultats" / f"{nom}_*.json")) if os.path.getmtime(f) >= apres]
    return json.load(open(max(fs, key=os.path.getmtime))) if fs else {}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--echelles", nargs="+", type=float, default=[0.1, 0.5])
    p.add_argument("--repetitions", type=int, default=3)
    a = p.parse_args()
    res = []
    for e in a.echelles:
        donnees = RACINE / f"donnees_e{e}"
        env = {**os.environ, "DONNEES_DIR": str(donnees), "LAKEHOUSE_DIR": str(RACINE / f"lakehouse_e{e}")}
        if not (donnees / "_resume.json").exists():
            subprocess.run([sys.executable, "generer_donnees_projet.py", "--echelle", str(e), "--sortie", str(donnees)],
                           cwd=RACINE, check=True, stdout=subprocess.DEVNULL)
        resume = resume_generation(donnees)
        etapes = {"bronze": [], "silver": [], "gold": [], "total": []}
        for r in range(a.repetitions):
            total = 0
            for etape, args in [("bronze", ["--forcer"]), ("silver", []), ("gold", [])]:
                t0 = time.time()
                subprocess.run([sys.executable, "-m", f"src.lakehouse.{etape}", *args], cwd=RACINE, env=env,
                               check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                mur = time.time() - t0                   # inclut le démarrage de la JVM
                interne = dernier(etape, t0)
                d = interne.get("duree_s") or sum(t.get("duree_s", 0) for t in interne.get("tables", {}).values())
                etapes[etape].append({"mur_s": round(mur, 1), "spark_s": d})
                total += mur
            etapes["total"].append({"mur_s": round(total, 1)})
            print(f"échelle {e} répétition {r + 1}: " + ", ".join(f"{k}={v[-1]['mur_s']}s" for k, v in etapes.items()))
        med = {k: statistics.median(x["mur_s"] for x in v) for k, v in etapes.items()}
        n = resume["lignes"]["interactions"]
        res.append({"echelle": e, "lignes": resume["lignes"], "mesures": etapes, "medianes_mur_s": med,
                    "debit_pipeline_interactions_s": round(n / med["total"])})
        print(f"=> échelle {e}: médianes {med}")
    enregistrer("bench_scalabilite_batch", {"repetitions": a.repetitions, "resultats": res})


if __name__ == "__main__":
    main()
