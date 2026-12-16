"""Chargement des interactions dans Cassandra (mission 2).

Chaque interaction est écrite dans les trois tables orientées requêtes (dénormalisation assumée)
et incrémente un compteur. Les écritures sont asynchrones et concurrentes (execute_concurrent).
Une ligne sans user_id, sans product_id ou à la date impossible ne peut pas servir de clé de
partition : elle est rejetée et comptée. Les réémissions (même event_id) écrasent la même cellule :
l'écriture Cassandra est un upsert, donc idempotente, sauf pour le compteur (documenté).

Usage : python -m src.stockage.charger_cassandra [--limite 200000] [--consistance ONE]
"""
import argparse
import os
import time
from collections import Counter
from pathlib import Path
from zlib import crc32

import pandas as pd
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.io.asyncioreactor import AsyncioConnection
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

from src.commun import DONNEES, RACINE, enregistrer

HOTES = os.getenv("CASSANDRA_HOSTS", "127.0.0.1").split(",")
TYPES = {"view", "add_to_cart", "remove_from_cart", "purchase"}


def session(consistance):
    profil = ExecutionProfile(load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1")),
                              consistency_level=getattr(ConsistencyLevel, consistance), request_timeout=30)
    cl = Cluster(HOTES, connection_class=AsyncioConnection, execution_profiles={EXEC_PROFILE_DEFAULT: profil},
                 protocol_version=5)
    return cl, cl.connect()


def appliquer_schema(s):
    texte = (RACINE / "cql/01_schema.cql").read_text()
    instructions = [" ".join(l for l in bloc.splitlines() if not l.strip().startswith("--")).strip()
                    for bloc in texte.split(";")]
    for i in instructions:
        if i:
            s.execute(i)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--donnees", default=str(DONNEES))
    p.add_argument("--limite", type=int, default=0, help="nombre max d'interactions (0 = toutes)")
    p.add_argument("--consistance", default="ONE", help="ONE en mono-nœud, LOCAL_QUORUM en cluster")
    p.add_argument("--concurrence", type=int, default=128)
    a = p.parse_args()
    d = Path(a.donnees)
    fichiers = sorted(d.glob("interactions/*.csv")) or [d / "interactions.csv"]
    df = pd.concat(pd.read_csv(f, dtype=str, keep_default_na=False, na_values=[""]) for f in fichiers)
    if a.limite:
        df = df.head(a.limite)

    rejets = Counter()
    ts = pd.to_datetime(df["event_ts"], format="%Y-%m-%d %H:%M:%S", errors="coerce")
    rejets["date_invalide"] = int(ts.isna().sum())
    rejets["user_id_nul"] = int(df["user_id"].isna().sum())
    rejets["product_id_nul"] = int(df["product_id"].isna().sum())
    rejets["type_inconnu"] = int((~df["event_type"].isin(TYPES)).sum())
    ok = ts.notna() & df["user_id"].notna() & df["product_id"].notna() & df["event_type"].isin(TYPES)
    df, ts = df[ok], ts[ok]
    print(f"{len(df)} interactions valides à écrire, rejets : {dict(rejets)}")

    cl, s = session(a.consistance)
    appliquer_schema(s)
    s.set_keyspace("ecommerce")
    ins_cli = s.prepare("INSERT INTO interactions_par_client (user_id, mois, event_ts, event_id, product_id, "
                        "session_id, event_type, order_id) VALUES (?,?,?,?,?,?,?,?)")
    ins_prod = s.prepare("INSERT INTO interactions_par_produit_jour (product_id, jour, bucket, event_ts, event_id, "
                         "user_id, event_type) VALUES (?,?,?,?,?,?,?)")
    ins_h = s.prepare("INSERT INTO interactions_par_heure (jour, heure, bucket, event_ts, event_id, user_id, "
                      "product_id, event_type) VALUES (?,?,?,?,?,?,?,?)")
    cpt = s.prepare("UPDATE compteurs_produit_jour SET n = n + 1 WHERE product_id=? AND jour=? AND event_type=?")

    py_ts = ts.dt.to_pydatetime()
    jours = ts.dt.date.to_numpy()
    mois = ts.dt.strftime("%Y-%m").to_numpy()
    heures = ts.dt.hour.to_numpy()
    lignes = list(df[["event_id", "user_id", "product_id", "session_id", "event_type", "order_id"]]
                  .itertuples(index=False, name=None))
    b8 = [crc32(e.encode()) % 8 for e, *_ in lignes]
    b16 = [crc32(e.encode()) % 16 for e, *_ in lignes]

    bilan = {}
    for nom, stmt, args in [
        ("interactions_par_client", ins_cli,
         [(u, m, t, e, pid, sid, et, o) for (e, u, pid, sid, et, o), m, t in zip(lignes, mois, py_ts)]),
        ("interactions_par_produit_jour", ins_prod,
         [(pid, j, b, t, e, u, et) for (e, u, pid, sid, et, o), j, b, t in zip(lignes, jours, b8, py_ts)]),
        ("interactions_par_heure", ins_h,
         [(j, int(h), b, t, e, u, pid, et) for (e, u, pid, sid, et, o), j, h, b, t in zip(lignes, jours, heures, b16, py_ts)]),
        ("compteurs_produit_jour", cpt, [(pid, j, et) for (e, u, pid, sid, et, o), j in zip(lignes, jours)]),
    ]:
        t0 = time.time()
        res = execute_concurrent_with_args(s, stmt, args, concurrency=a.concurrence, raise_on_first_error=False)
        echecs = sum(1 for succes, _ in res if not succes)
        duree = time.time() - t0
        bilan[nom] = {"ecritures": len(args), "echecs": echecs, "duree_s": round(duree, 1),
                      "ecritures_par_s": round(len(args) / duree)}
        print(f"{nom:32s} {len(args):>9} écritures {echecs} échecs {duree:6.1f} s ({bilan[nom]['ecritures_par_s']}/s)")

    # taille des partitions : met en évidence la clé chaude (avant correction par bucket)
    top = df.groupby(["product_id", jours]).size().sort_values(ascending=False).head(3)
    bilan["plus_grosses_partitions_sans_bucket"] = [{"product_id": k[0], "jour": str(k[1]), "lignes": int(v)}
                                                    for k, v in top.items()]
    bilan["rejets"] = dict(rejets)
    bilan["consistance"] = a.consistance
    bilan["noeuds"] = [str(h.address) for h in cl.metadata.all_hosts()]
    enregistrer("chargement_cassandra", bilan)
    cl.shutdown()


if __name__ == "__main__":
    main()
