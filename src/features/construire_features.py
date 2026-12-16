"""Calcul des features pour l'IA avec Spark (mission 6, bonus) : source pour Feast.

Instantanés quotidiens : pour chaque client et chaque jour J de la période, les features sont
calculées « au soir de J » (event_timestamp = J 23:59:59) avec UNIQUEMENT des faits connus à cet
instant. Grille dense client x jour : un jour sans activité donne 0, pas une ancienne valeur
périmée (sinon Feast renverrait la dernière valeur non nulle).

  user_clicks_24h       interactions du client dans ]T-24h, T]
  user_orders_7d        commandes passées dans ]T-7j, T]
  user_total_spend_30d  montant des commandes PAYÉES dont le paiement est daté <= T, ]T-30j, T]
  user_avg_order_30d    montant moyen de ces mêmes commandes (NULL si aucune)
  product_popularity_24h interactions sur le produit dans ]T-24h, T]

Point de fuite évité : une commande de 23:55 payée à 00:03 n'est comptée comme payée que dans
l'instantané du lendemain (on filtre sur date_paiement, pas sur date_commande).

Sorties : features/donnees/{client,produit}.parquet (FileSource Feast) + copie Delta dans gold/.
Usage : python -m src.features.construire_features
"""
import shutil

from pyspark.sql import Window
from pyspark.sql import functions as F

from src.commun import RACINE, chemin, enregistrer, spark_session

SORTIE = RACINE / "features" / "donnees"


def main():
    spark = spark_session("features")
    it = spark.read.format("delta").load(chemin("silver", "interactions"))
    cmd = spark.read.format("delta").load(chemin("gold", "fait_commandes"))
    clients = spark.read.format("delta").load(chemin("gold", "dim_client")).select("user_id")
    produits = spark.read.format("delta").load(chemin("gold", "dim_produit")).select("product_id")
    jours = spark.read.format("delta").load(chemin("gold", "dim_date")).select("jour")
    # index de jour entier pour des fenêtres glissantes en nombre de jours
    idx = lambda c: F.datediff(c, F.lit("2026-10-01"))

    clic_j = it.groupBy("user_id", F.col("jour")).agg(F.count("*").alias("clics"))
    cmd_j = cmd.groupBy("user_id", F.col("jour")).agg(F.count("*").alias("commandes"))
    payees = (cmd.where("est_payee").withColumn("jour", F.to_date("date_paiement"))
              .groupBy("user_id", "jour").agg(F.sum("montant_paye").alias("depense"), F.count("*").alias("nb_payees")))

    grille = clients.crossJoin(jours)
    base = (grille.join(clic_j, ["user_id", "jour"], "left").join(cmd_j, ["user_id", "jour"], "left")
            .join(payees, ["user_id", "jour"], "left").na.fill(0, ["clics", "commandes", "depense", "nb_payees"])
            .withColumn("d", idx(F.col("jour"))))
    w = lambda n: Window.partitionBy("user_id").orderBy("d").rangeBetween(-(n - 1), 0)
    fc = (base.withColumn("user_clicks_24h", F.col("clics"))
          .withColumn("user_orders_7d", F.sum("commandes").over(w(7)))
          .withColumn("user_total_spend_30d", F.round(F.sum("depense").over(w(30)), 2))
          .withColumn("_n30", F.sum("nb_payees").over(w(30)))
          .withColumn("user_avg_order_30d",
                      F.when(F.col("_n30") > 0, F.round(F.col("user_total_spend_30d") / F.col("_n30"), 2)))
          .withColumn("event_timestamp", F.to_timestamp(F.concat_ws(" ", F.col("jour").cast("string"), F.lit("23:59:59"))))
          .withColumn("created", F.current_timestamp())
          .select("user_id", "event_timestamp", "created", F.col("user_clicks_24h").cast("long"),
                  F.col("user_orders_7d").cast("long"), "user_total_spend_30d", "user_avg_order_30d"))

    fp = (produits.crossJoin(jours)
          .join(it.groupBy("product_id", "jour").agg(F.count("*").alias("product_popularity_24h")),
                ["product_id", "jour"], "left").na.fill(0, ["product_popularity_24h"])
          .withColumn("event_timestamp", F.to_timestamp(F.concat_ws(" ", F.col("jour").cast("string"), F.lit("23:59:59"))))
          .withColumn("created", F.current_timestamp())
          .select("product_id", "event_timestamp", "created", F.col("product_popularity_24h").cast("long")))

    shutil.rmtree(SORTIE, ignore_errors=True)
    SORTIE.mkdir(parents=True)
    # un seul fichier par vue (coalesce) : volumes modestes, lecture simple par Feast/pandas
    for nom, df in (("client", fc), ("produit", fp)):
        df.coalesce(1).write.mode("overwrite").parquet(str(SORTIE / nom))
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(chemin("gold", f"features_{nom}"))
    n_c = spark.read.parquet(str(SORTIE / "client")).count()
    n_p = spark.read.parquet(str(SORTIE / "produit")).count()
    ex = [r.asDict() for r in spark.read.parquet(str(SORTIE / "client")).where("user_total_spend_30d > 0")
          .orderBy(F.desc("user_total_spend_30d")).limit(3).collect()]
    print(f"features client : {n_c} lignes, produit : {n_p} lignes ; exemples : {ex}")
    enregistrer("features_spark", {"lignes_client": n_c, "lignes_produit": n_p, "exemples": ex})
    spark.stop()


if __name__ == "__main__":
    main()
