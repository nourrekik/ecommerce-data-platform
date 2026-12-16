"""Démonstration du versioning Delta Lake (mission 3) : historique, time travel, RESTORE.

Scénario : un lot de remboursements tardifs modifie gold/fait_commandes (UPDATE).
  1. on note la version v0 et le CA payé ;
  2. UPDATE : 100 commandes payées passent en « remboursee » -> version v1, CA plus bas ;
  3. lecture de v0 par versionAsOf et timestampAsOf : le CA d'origine est retrouvé ;
  4. RESTORE TABLE ... TO VERSION AS OF v0 -> version v2, identique à v0 (vérifié par empreinte).

Usage : python -m src.lakehouse.versioning_demo
"""
from pyspark.sql import functions as F

from src.commun import chemin, enregistrer, spark_session

T = chemin("gold", "fait_commandes")


def ca(df):
    return round(df.where("est_payee").agg(F.sum("montant_paye")).first()[0], 2)


def empreinte(df):
    """Empreinte d'ordre indifférent de la table : somme de hash par ligne."""
    return tuple(df.select(F.count("*"), F.sum(F.pmod(F.xxhash64(*df.columns), F.lit(2**31 - 1)))).first())


def main():
    from delta.tables import DeltaTable
    spark = spark_session("versioning")
    dt = DeltaTable.forPath(spark, T)
    v0 = dt.history(1).first()["version"]
    # horodatage formaté par Spark (fuseau de session UTC), pas converti par Python en heure locale
    ts0 = dt.history(1).select(F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSS")).first()[0]
    base = spark.read.format("delta").load(T)
    ca0, h0 = ca(base), empreinte(base)
    print(f"v{v0} ({ts0}) : CA payé = {ca0}")

    ids = [r.order_id for r in base.where("est_payee").orderBy("order_id").limit(100).collect()]
    dt.update(F.col("order_id").isin(ids),
              {"statut": F.lit("remboursee"), "statut_paiement": F.lit("rembourse"), "est_payee": F.lit(False)})
    v1 = dt.history(1).first()["version"]
    ca1 = ca(spark.read.format("delta").load(T))
    print(f"v{v1} après UPDATE de 100 commandes : CA payé = {ca1}")

    ca_v0 = ca(spark.read.format("delta").option("versionAsOf", v0).load(T))
    ca_ts0 = ca(spark.read.format("delta").option("timestampAsOf", ts0).load(T))
    print(f"lecture versionAsOf={v0} : {ca_v0} ; timestampAsOf={ts0} : {ca_ts0}")

    spark.sql(f"RESTORE TABLE delta.`{T}` TO VERSION AS OF {v0}")
    apres = spark.read.format("delta").load(T)
    v2 = dt.history(1).first()["version"]
    ca2, h2 = ca(apres), empreinte(apres)
    print(f"v{v2} après RESTORE : CA payé = {ca2}, identique à v{v0} : {h2 == h0}")

    hist = [{k: str(r[k]) for k in ("version", "timestamp", "operation", "operationParameters")}
            for r in dt.history(5).collect()]
    for h in hist:
        print("  ", h["version"], h["operation"], h["operationParameters"][:80])
    enregistrer("versioning", {
        "table": "gold/fait_commandes", "v0": v0, "ca_v0": ca0, "v1_update": v1, "ca_v1": ca1,
        "ca_lu_versionAsOf_v0": ca_v0, "ca_lu_timestampAsOf_v0": ca_ts0,
        "v2_restore": v2, "ca_v2": ca2, "empreinte_identique_v0_v2": h2 == h0, "historique": hist})
    assert ca_v0 == ca0 == ca2 and ca1 < ca0 and h2 == h0
    spark.stop()


if __name__ == "__main__":
    main()
