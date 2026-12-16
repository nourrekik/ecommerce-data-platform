"""Récupération historique Feast et contrôle des valeurs (mission 6).

1. feast apply (enregistre entités et Feature Views) ;
2. jeu d'entités : 300 couples (user_id, horodatage) tirés au hasard (graine fixe) + produits ;
3. get_historical_features : jointure point-in-time ;
4. contrôle indépendant : les mêmes features sont recalculées en pandas depuis les CSV bruts
   (même règles de déduplication et de validité que Silver), pour l'instantané attendu
   = fin du jour précédant l'horodatage (dernier instantané <= t) ; écarts attendus : 0 ;
5. preuve d'absence de fuite : on calcule aussi la version « naïve » qui compte toute la journée
   de t (donc des événements postérieurs à t) et on montre qu'elle diffère, alors que Feast non.

Usage (environnement .venv-feast) :
  cd features/feature_repo && ../../.venv-feast/bin/feast apply && cd ../..
  .venv-feast/bin/python features/recuperation_historique.py
"""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from feast import FeatureStore

RAC = Path(__file__).resolve().parents[1]
DONNEES = Path(sys.argv[1]) if len(sys.argv) > 1 else RAC / "donnees_brutes"
TYPES = {"view", "add_to_cart", "remove_from_cart", "purchase"}


def referentiel():
    """Recalcul pandas indépendant des faits utiles, mêmes règles que la couche Silver."""
    f_int = sorted(DONNEES.glob("interactions/*.csv")) or [DONNEES / "interactions.csv"]
    it = pd.concat(pd.read_csv(f, dtype=str) for f in f_int).drop_duplicates("event_id")
    cli = set(pd.read_csv(DONNEES / "clients.csv", dtype=str)["user_id"])
    prod = set(pd.read_csv(DONNEES / "produits.csv", dtype=str)["product_id"])
    it["ts"] = pd.to_datetime(it["event_ts"], format="%Y-%m-%d %H:%M:%S", errors="coerce")
    it = it[it["ts"].notna() & it["user_id"].isin(cli) & it["product_id"].isin(prod) & it["event_type"].isin(TYPES)]

    cmd = pd.read_csv(DONNEES / "commandes.csv", dtype=str).drop_duplicates("order_id")
    cmd["montant"] = pd.to_numeric(cmd["montant"], errors="coerce")
    cmd["ts"] = pd.to_datetime(cmd["date_commande"], errors="coerce")
    cmd_ids_tous = set(cmd["order_id"])
    montant_cmd = cmd.set_index("order_id")["montant"]
    cmd = cmd[cmd["user_id"].isin(cli) & (cmd["montant"] >= 0) & cmd["ts"].notna()]

    pay = pd.read_csv(DONNEES / "paiements.csv", dtype=str).drop_duplicates("payment_id")
    pay["montant"] = pd.to_numeric(pay["montant"], errors="coerce")
    pay["ts"] = pd.to_datetime(pay["date_paiement"], errors="coerce")
    pay = pay.sort_values(["order_id", "ts", "payment_id"])
    pay["rang"] = pay.groupby("order_id").cumcount()
    mc = pay["order_id"].map(montant_cmd)
    pay = pay[pay["order_id"].isin(cmd_ids_tous) & pay["montant"].notna() & (pay["montant"] >= 0)
              & pay["ts"].notna() & (pay["rang"] == 0) & ~((mc >= 0) & ((pay["montant"] - mc).abs() > 0.01))]
    payees = cmd.merge(pay[["order_id", "statut", "montant", "ts"]], on="order_id", suffixes=("", "_p"))
    payees = payees[(payees["statut"] == "payee") & (payees["statut_p"] == "valide")]
    return it, cmd, payees


def attendu(it, cmd, payees, user, fin):
    """Valeurs des features au instant `fin` (inclus)."""
    j = lambda n: fin - pd.Timedelta(days=n)
    sel = payees[(payees.user_id == user) & (payees.ts_p > j(30)) & (payees.ts_p <= fin)]
    return {"user_clicks_24h": int(((it.user_id == user) & (it.ts > j(1)) & (it.ts <= fin)).sum()),
            "user_orders_7d": int(((cmd.user_id == user) & (cmd.ts > j(7)) & (cmd.ts <= fin)).sum()),
            "user_total_spend_30d": round(float(sel.montant_p.sum()), 2),
            "user_avg_order_30d": round(float(sel.montant_p.mean()), 2) if len(sel) else None}


def main():
    store = FeatureStore(repo_path=str(RAC / "features" / "feature_repo"))
    it, cmd, payees = referentiel()
    r = np.random.default_rng(42)
    actifs = cmd["user_id"].value_counts().index[:2000].to_numpy()
    users = r.choice(actifs, 300)
    debut = pd.Timestamp("2026-10-08").value // 10**9
    fin = pd.Timestamp("2026-11-30 23:00").value // 10**9
    ts = pd.to_datetime(r.integers(debut, fin, 300), unit="s")
    entites = pd.DataFrame({"user_id": users, "event_timestamp": ts.tz_localize("UTC")})

    hist = store.get_historical_features(
        entity_df=entites,
        features=["features_client:user_clicks_24h", "features_client:user_orders_7d",
                  "features_client:user_total_spend_30d", "features_client:user_avg_order_30d"]).to_df()

    ecarts, fuites_naives, lignes = 0, 0, []
    for _, row in hist.iterrows():
        t = row.event_timestamp.tz_convert(None)
        fin_du_jour = t.normalize() + pd.Timedelta(hours=23, minutes=59, seconds=59)
        instantane = fin_du_jour if t >= fin_du_jour else fin_du_jour - pd.Timedelta(days=1)   # dernier <= t
        att = attendu(it, cmd, payees, row.user_id, instantane)
        # version naïve qui fuit : instantané de la journée de t (contient des faits postérieurs à t)
        naif = attendu(it, cmd, payees, row.user_id, fin_du_jour)
        obtenu = {k: (None if pd.isna(row[k]) else (round(float(row[k]), 2) if "30d" in k else int(row[k]))) for k in att}
        diff = {k: (obtenu[k], att[k]) for k in att if obtenu[k] != att[k] and not (obtenu[k] is None and att[k] in (0, None))}
        ecarts += bool(diff)
        fuites_naives += naif != att
        if len(lignes) < 8:
            lignes.append({"user_id": row.user_id, "t": str(t), "instantane": str(instantane),
                           "feast": obtenu, "controle": att, "naif_avec_fuite": naif})
    res = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"), "entites": len(hist),
           "lignes_avec_ecart_feast_vs_controle": ecarts,
           "lignes_ou_la_version_naive_differe (fuite evitee)": fuites_naives, "exemples": lignes}
    print(json.dumps(res, indent=2, ensure_ascii=False, default=str))
    out = RAC / "resultats" / f"feast_historique_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    out.write_text(json.dumps(res, indent=2, ensure_ascii=False, default=str))

    prod = store.get_historical_features(
        entity_df=pd.DataFrame({"product_id": ["P00001", "P00042", "P00750"],
                                "event_timestamp": pd.to_datetime(["2026-11-15 12:00"] * 3).tz_localize("UTC")}),
        features=["features_produit:product_popularity_24h"]).to_df()
    print(prod)


if __name__ == "__main__":
    main()
