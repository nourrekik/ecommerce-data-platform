"""Sonde d'écriture/lecture CockroachDB pour les tests de panne (mission 7).

Toutes les --intervalle secondes : INSERT d'une ligne numérotée puis lecture de la ligne, via la
connexion indiquée (nœud survivant). Chaque tentative est journalisée (succès, latence, erreur).
À la fin : nombre de lignes écrites avec succès, présence de toutes dans la table (aucune perte
d'écriture acquittée), et fenêtres d'indisponibilité.

Usage : python -m src.stockage.sonde_cockroach --duree 120 --sortie resultats/pannes/x.jsonl
"""
import argparse
import json
import os
import time
from pathlib import Path

import psycopg

DSN = os.getenv("SONDE_DSN", "postgresql://root@localhost:26257/ecommerce?sslmode=disable&connect_timeout=3")


def connecter():
    c = psycopg.connect(DSN, autocommit=True)
    c.execute("SET statement_timeout = '4s'")
    return c


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--duree", type=float, default=120)
    p.add_argument("--intervalle", type=float, default=0.5)
    p.add_argument("--sortie", required=True)
    a = p.parse_args()
    Path(a.sortie).parent.mkdir(parents=True, exist_ok=True)
    with connecter() as c:
        c.execute("CREATE TABLE IF NOT EXISTS sonde (id INT8 PRIMARY KEY, ts TIMESTAMPTZ DEFAULT now(), essai STRING)")
    essai = Path(a.sortie).stem
    conn, n, acquittes = None, 0, []
    debut = time.time()
    with open(a.sortie, "w") as f:
        while time.time() - debut < a.duree:
            n += 1
            t0 = time.time()
            ev = {"t": round(t0 - debut, 2), "n": n}
            try:
                conn = conn or connecter()
                conn.execute("INSERT INTO sonde (id, essai) VALUES (%s, %s)", (int(debut) * 100000 + n, essai))
                conn.execute("SELECT id FROM sonde WHERE id = %s", (int(debut) * 100000 + n,)).fetchone()
                ev.update(ok=True, latence_ms=round((time.time() - t0) * 1000, 1))
                acquittes.append(int(debut) * 100000 + n)
            except Exception as e:
                ev.update(ok=False, erreur=type(e).__name__, msg=str(e).splitlines()[0][:120],
                          latence_ms=round((time.time() - t0) * 1000, 1))
                try:
                    conn and conn.close()
                except Exception:
                    pass
                conn = None
            f.write(json.dumps(ev) + "\n")
            f.flush()
            time.sleep(max(0, a.intervalle - (time.time() - t0)))
    # vérification finale : toutes les écritures acquittées sont-elles présentes ?
    for _ in range(30):
        try:
            with connecter() as c:
                presents = c.execute("SELECT count(*) FROM sonde WHERE essai = %s", (essai,)).fetchone()[0]
            break
        except Exception:
            time.sleep(2)
    print(json.dumps({"tentatives": n, "ecritures_acquittees": len(acquittes), "presentes_en_base": presents,
                      "pertes": len(acquittes) - presents}))


if __name__ == "__main__":
    main()
