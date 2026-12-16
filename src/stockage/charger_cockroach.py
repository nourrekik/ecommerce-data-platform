"""Chargement des commandes et paiements dans CockroachDB (mission 2).

Les fichiers bruts du générateur sont chargés tels quels : ce sont les CONTRAINTES de la base qui
refusent les lignes invalides (clé étrangère, CHECK, UNIQUE). Chaque lot est inséré en une
transaction ; si le lot échoue, il est rejoué ligne par ligne pour isoler et compter les rejets
par SQLSTATE. ON CONFLICT DO NOTHING rend le chargement idempotent (doublons, relance).

Usage : python -m src.stockage.charger_cockroach [--donnees donnees_brutes] [--lot 200]
"""
import argparse
import os
import time
from collections import Counter
from pathlib import Path

import pandas as pd
import psycopg

from src.commun import DONNEES, RACINE, enregistrer

DSN = os.getenv("COCKROACH_DSN", "postgresql://root@localhost:26257/ecommerce?sslmode=disable")

INSERTS = {
    "clients": ("INSERT INTO clients (user_id, date_inscription, ville, segment) VALUES (%s,%s,%s,%s) "
                "ON CONFLICT DO NOTHING", ["user_id", "date_inscription", "ville", "segment"]),
    "produits": ("INSERT INTO produits (product_id, categorie, prix) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                 ["product_id", "categorie", "prix"]),
    "commandes": ("INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles) "
                  "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                  ["order_id", "user_id", "montant", "statut", "date_commande", "nb_articles"]),
    "lignes_commande": ("INSERT INTO lignes_commande (order_id, num_ligne, product_id, quantite, prix_unitaire) "
                        "VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        ["order_id", "num_ligne", "product_id", "quantite", "prix_unitaire"]),
    "paiements": ("INSERT INTO paiements (payment_id, order_id, montant, statut, moyen, date_paiement) "
                  "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (payment_id) DO NOTHING",
                  ["payment_id", "order_id", "montant", "statut", "moyen", "date_paiement"]),
}


def lignes(df, cols):
    df = df[cols].astype(object).where(df[cols].notna(), None)
    return [tuple(r) for r in df.itertuples(index=False)]


def charger(conn, table, rows, taille_lot):
    sql = INSERTS[table][0]
    ok, rejets = 0, Counter()
    for i in range(0, len(rows), taille_lot):
        lot = rows[i:i + taille_lot]
        try:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.executemany(sql, lot)
            ok += len(lot)
        except psycopg.Error:
            for r in lot:                       # isole la ou les lignes fautives
                try:
                    with conn.transaction():
                        conn.execute(sql, r)
                    ok += 1
                except psycopg.Error as e:
                    rejets[f"{e.sqlstate} {type(e).__name__}"] += 1
    return ok, dict(rejets)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--donnees", default=str(DONNEES))
    p.add_argument("--lot", type=int, default=200)
    a = p.parse_args()
    d = Path(a.donnees)
    with psycopg.connect(DSN.replace("/ecommerce", "/defaultdb"), autocommit=True) as c0:
        c0.execute((RACINE / "sql/cockroach/01_schema.sql").read_text())
    bilan = {}
    with psycopg.connect(DSN, autocommit=True) as conn:
        for table in INSERTS:
            df = pd.read_csv(d / f"{table}.csv", dtype=str, keep_default_na=False, na_values=[""])
            if table == "lignes_commande":
                df["num_ligne"] = df.groupby("order_id").cumcount() + 1
            t0 = time.time()
            ok, rejets = charger(conn, table, lignes(df, INSERTS[table][1]), a.lot)
            n = conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            bilan[table] = {"lignes_fichier": len(df), "inserees_ou_deja_presentes": ok, "en_base": n,
                            "rejets": rejets, "duree_s": round(time.time() - t0, 1),
                            "lignes_par_s": round(len(df) / max(time.time() - t0, 1e-3))}
            print(f"{table:16s} fichier={len(df):>8} en base={n:>8} rejets={rejets} {bilan[table]['duree_s']} s")
    enregistrer("chargement_cockroach", {"dsn_hote": DSN.split("@")[1].split("/")[0], "bilan": bilan})


if __name__ == "__main__":
    main()
