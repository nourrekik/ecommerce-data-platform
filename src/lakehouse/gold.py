"""Couche Gold : modèle en étoile et indicateurs métier (pipeline Spark batch, mission 4).

Dimensions : dim_client, dim_produit, dim_date
Faits      : fait_commandes (grain commande), fait_lignes_commande (grain ligne),
             fait_sessions (grain session)
Indicateurs: kpi_ventes_jour (CA des commandes payées, nombre de commandes),
             kpi_popularite_produit (vues, paniers, ventes, conversion),
             agg_interactions_produit_jour (partitionnée par jour)

Règle anti double comptage : Silver garantit un seul paiement par payment_id ET par order_id ;
le CA est calculé sur fait_commandes (une ligne par commande), jamais sur une jointure
lignes x paiements qui multiplierait les montants.

Usage : python -m src.lakehouse.gold [--explain]
"""
import argparse

from pyspark.sql import functions as F

from src.commun import LAKEHOUSE, chemin, chrono, enregistrer, spark_session


def lire(spark, couche, t):
    return spark.read.format("delta").load(chemin(couche, t))


def ecrire(df, t, partition=None):
    w = df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition:
        w = w.partitionBy(partition)
    w.save(chemin("gold", t))


def construire(spark, explain=False):
    s_cli, s_prod = lire(spark, "silver", "clients"), lire(spark, "silver", "produits")
    s_cmd, s_pay = lire(spark, "silver", "commandes"), lire(spark, "silver", "paiements")
    s_lig, s_int = lire(spark, "silver", "lignes_commande"), lire(spark, "silver", "interactions")

    # ------------------------------------------------------------ dimensions
    ecrire(s_cli.select("user_id", "date_inscription", "ville", "segment"), "dim_client")
    ecrire(s_prod.select("product_id", "categorie", "prix"), "dim_produit")
    dim_date = (spark.sql("SELECT explode(sequence(DATE'2026-10-01', DATE'2026-11-30')) AS jour")
                .withColumn("annee", F.year("jour")).withColumn("mois", F.month("jour"))
                .withColumn("semaine_iso", F.weekofyear("jour"))
                .withColumn("jour_semaine", F.date_format("jour", "E"))
                .withColumn("est_weekend", F.dayofweek("jour").isin(1, 7)))
    ecrire(dim_date, "dim_date")

    # ------------------------------------------------------------ fait_commandes
    pay = s_pay.select("order_id", "payment_id", F.col("statut").alias("statut_paiement"), "moyen",
                       F.col("montant").alias("montant_paye"), "date_paiement")
    fait_cmd = (s_cmd.join(pay, "order_id", "left")
                .withColumn("est_payee", (F.col("statut") == "payee") & (F.col("statut_paiement") == "valide"))
                .withColumn("delai_paiement_s", F.col("date_paiement").cast("long") - F.col("date_commande").cast("long"))
                .select("order_id", "user_id", "jour", "date_commande", "statut", "montant", "nb_articles",
                        "payment_id", "statut_paiement", "moyen", "montant_paye", "date_paiement",
                        "delai_paiement_s", "est_payee"))
    if explain:
        fait_cmd.explain("formatted")
    ecrire(fait_cmd, "fait_commandes", "jour")
    fait_cmd = lire(spark, "gold", "fait_commandes")

    # ------------------------------------------------------------ fait_lignes_commande
    fait_lig = (s_lig.join(fait_cmd.select("order_id", "jour", "user_id", "est_payee"), "order_id", "inner")
                .join(F.broadcast(s_prod.select("product_id", "categorie")), "product_id", "left"))
    ecrire(fait_lig, "fait_lignes_commande", "jour")

    # ------------------------------------------------------------ fait_sessions
    sessions = (s_int.groupBy("session_id", "user_id")
                .agg(F.min("event_ts").alias("debut"), F.max("event_ts").alias("fin"),
                     F.count("*").alias("nb_evenements"),
                     F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("nb_vues"),
                     F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("nb_ajouts_panier"),
                     F.max(F.when(F.col("event_type") == "purchase", True).otherwise(False)).alias("a_achete"))
                .withColumn("duree_s", F.col("fin").cast("long") - F.col("debut").cast("long"))
                .withColumn("jour", F.to_date("debut")))
    ecrire(sessions, "fait_sessions", "jour")

    # ------------------------------------------------------------ KPI 1 et 2 : CA payé et commandes par jour
    kpi_jour = (fait_cmd.groupBy("jour")
                .agg(F.count("*").alias("nb_commandes"),
                     F.sum(F.col("est_payee").cast("int")).alias("nb_commandes_payees"),
                     F.round(F.sum(F.when(F.col("est_payee"), F.col("montant_paye"))), 2).alias("ca_paye"),
                     F.countDistinct(F.when(F.col("est_payee"), F.col("user_id"))).alias("nb_clients_acheteurs"))
                .withColumn("panier_moyen_paye", F.round(F.col("ca_paye") / F.col("nb_commandes_payees"), 2))
                .orderBy("jour"))
    ecrire(kpi_jour, "kpi_ventes_jour")

    # ------------------------------------------------------------ KPI 3 : popularité des produits
    agg_int = (s_int.groupBy("jour", "product_id")
               .agg(F.count("*").alias("nb_interactions"),
                    F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("nb_vues"),
                    F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("nb_ajouts_panier"),
                    F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("nb_achats"),
                    F.countDistinct("user_id").alias("nb_clients")))
    ecrire(agg_int, "agg_interactions_produit_jour", "jour")
    agg_int = lire(spark, "gold", "agg_interactions_produit_jour")

    ventes = (lire(spark, "gold", "fait_lignes_commande").where("est_payee")
              .groupBy("product_id").agg(F.sum("quantite").alias("quantite_vendue"),
                                         F.round(F.sum("montant_ligne"), 2).alias("ca_produit")))
    pop = (agg_int.groupBy("product_id")
           .agg(*[F.sum(c).alias(c) for c in ("nb_interactions", "nb_vues", "nb_ajouts_panier")])
           .join(ventes, "product_id", "full")
           .join(F.broadcast(s_prod.select("product_id", "categorie", "prix")), "product_id", "left")
           .na.fill(0, ["nb_interactions", "nb_vues", "nb_ajouts_panier", "quantite_vendue", "ca_produit"])
           .withColumn("taux_ajout_panier", F.round(F.col("nb_ajouts_panier") / F.greatest(F.col("nb_vues"), F.lit(1)), 4))
           .withColumn("rang_vues", F.dense_rank().over(__w("nb_vues")))
           .withColumn("rang_ca", F.dense_rank().over(__w("ca_produit"))))
    ecrire(pop, "kpi_popularite_produit")


def __w(col):
    from pyspark.sql import Window
    return Window.orderBy(F.desc(col))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--explain", action="store_true", help="affiche le plan physique de fait_commandes")
    a = p.parse_args()
    spark = spark_session("gold")
    with chrono(spark, "gold") as m:
        construire(spark, a.explain)
    kpi = lire(spark, "gold", "kpi_ventes_jour")
    tot = kpi.agg(F.sum("nb_commandes").alias("commandes"), F.sum("nb_commandes_payees").alias("payees"),
                  F.round(F.sum("ca_paye"), 2).alias("ca_paye")).first().asDict()
    top = [r.asDict() for r in lire(spark, "gold", "kpi_popularite_produit")
           .orderBy(F.desc("nb_vues")).select("product_id", "categorie", "nb_vues", "quantite_vendue", "ca_produit")
           .limit(5).collect()]
    print(f"Gold construit en {m['duree_s']} s : {tot}")
    for r in top:
        print("  ", r)
    enregistrer("gold", {"lakehouse": str(LAKEHOUSE), "duree_s": m["duree_s"], "totaux": tot, "top5_vues": top})
    spark.stop()


if __name__ == "__main__":
    main()
