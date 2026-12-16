"""Couche Silver : typage, règles de qualité, déduplication, enrichissement, quarantaine.

Ordre des opérations (il compte pour la vérification des volumes) :
  1. déduplication sur l'identifiant métier (event_id, order_id, payment_id) : une réémission
     est une copie exacte, on garde la première ingérée ;
  2. typage tolérant (try_cast / try_to_timestamp) : une valeur impossible devient NULL au lieu
     de faire échouer le job (Spark 4 est en mode ANSI) ;
  3. règles de qualité : chaque ligne reçoit la liste de ses motifs de rejet ;
  4. les lignes sans motif vont dans silver/<table>, les autres dans quarantaine/<table>
     avec leurs motifs (rien n'est supprimé silencieusement) ;
  5. enrichissement des interactions (produit, client, retard d'ingestion).

Usage : python -m src.lakehouse.silver [--donnees donnees_brutes]
"""
import argparse
from pathlib import Path

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from src.commun import DONNEES, LAKEHOUSE, chemin, chrono, enregistrer, resume_generation, spark_session
from src.lakehouse.bronze import lot_id

FMT = "yyyy-MM-dd HH:mm:ss"
TYPES_EVENEMENT = ["view", "add_to_cart", "remove_from_cart", "purchase"]
STATUTS_COMMANDE = ["payee", "en_attente", "annulee", "remboursee"]
STATUTS_PAIEMENT = ["valide", "rembourse", "echoue", "en_cours"]
SEUIL_TARDIF_S = 120  # au-delà de 2 min entre event_ts et réception, l'événement est dit tardif


def bronze(spark, table, lot):
    return spark.read.format("delta").load(chemin("bronze", table)).where(F.col("_lot_id") == lot)


def dedupliquer(df: DataFrame, cle: str) -> DataFrame:
    """Garde la première version ingérée de chaque identifiant (idempotence du rechargement)."""
    w = Window.partitionBy(cle).orderBy(F.col("_ts_ingestion"), F.col("_fichier_source"))
    return df.withColumn("_rang", F.row_number().over(w)).where("_rang = 1").drop("_rang")


def motifs(*regles):
    """Construit la colonne _motifs_rejet (tableau des règles violées)."""
    return F.filter(F.array(*[F.when(cond, F.lit(nom)) for nom, cond in regles]), lambda x: x.isNotNull())


def separer(df: DataFrame, nom: str, partition: str | None = None):
    df = df.cache()
    valides = df.where(F.size("_motifs_rejet") == 0).drop("_motifs_rejet")
    rejets = df.where(F.size("_motifs_rejet") > 0).withColumn("_ts_rejet", F.current_timestamp())
    w = valides.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
    if partition:
        w = w.partitionBy(partition)
    w.save(chemin("silver", nom))
    rejets.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(chemin("quarantaine", nom))
    nv = spark_lire(df.sparkSession, "silver", nom).count()
    nr = spark_lire(df.sparkSession, "quarantaine", nom).count()
    detail = {r["motif"]: r["n"] for r in rejets.select(F.explode("_motifs_rejet").alias("motif"))
              .groupBy("motif").agg(F.count("*").alias("n")).collect()}
    df.unpersist()
    return nv, nr, detail


def spark_lire(spark, couche, nom):
    return spark.read.format("delta").load(chemin(couche, nom))


def construire(spark, lot: str):
    bilan = {}

    # ---------------------------------------------------------------- référentiels
    clients = (dedupliquer(bronze(spark, "clients", lot), "user_id")
               .select("user_id", F.to_date(F.try_to_timestamp("date_inscription", F.lit("yyyy-MM-dd"))).alias("date_inscription"),
                       "ville", "segment", "_ts_ingestion")
               .withColumn("_motifs_rejet", motifs(("user_id_nul", F.col("user_id").isNull()),
                                                   ("date_inscription_invalide", F.col("date_inscription").isNull()))))
    bilan["clients"] = separer(clients, "clients")

    produits = (dedupliquer(bronze(spark, "produits", lot), "product_id")
                .select("product_id", "categorie", F.col("prix").try_cast("double").alias("prix"), "_ts_ingestion")
                .withColumn("_motifs_rejet", motifs(("product_id_nul", F.col("product_id").isNull()),
                                                    ("prix_invalide", F.col("prix").isNull() | (F.col("prix") <= 0)))))
    bilan["produits"] = separer(produits, "produits")
    ref_clients = spark_lire(spark, "silver", "clients").select("user_id", "ville", "segment")
    ref_produits = spark_lire(spark, "silver", "produits").select("product_id", "categorie", F.col("prix").alias("prix_catalogue"))

    # ---------------------------------------------------------------- commandes
    b_cmd = bronze(spark, "commandes", lot)
    n_brut = b_cmd.count()
    cmd = (dedupliquer(b_cmd, "order_id")
           .select("order_id", "user_id",
                   F.col("montant").try_cast("double").alias("montant"), "statut",
                   F.try_to_timestamp("date_commande", F.lit(FMT)).alias("date_commande"),
                   F.col("nb_articles").try_cast("int").alias("nb_articles"), "_ts_ingestion", "_lot_id")
           .join(ref_clients.select("user_id", F.lit(True).alias("_client_connu")), "user_id", "left"))
    cmd = cmd.withColumn("_motifs_rejet", motifs(
        ("user_id_nul", F.col("user_id").isNull()),
        ("client_inconnu", F.col("user_id").isNotNull() & F.col("_client_connu").isNull()),
        ("montant_invalide", F.col("montant").isNull() | (F.col("montant") < 0)),
        ("date_invalide", F.col("date_commande").isNull()),
        ("statut_inconnu", ~F.col("statut").isin(STATUTS_COMMANDE)),
    )).drop("_client_connu").withColumn("jour", F.to_date("date_commande"))
    nv, nr, det = separer(cmd, "commandes")
    bilan["commandes"] = (nv, nr, det, n_brut)

    # ---------------------------------------------------------------- lignes de commande
    toutes_cmd = dedupliquer(b_cmd, "order_id").select("order_id", F.lit(True).alias("_cmd_connue"))
    lignes = (bronze(spark, "lignes_commande", lot)
              .select("order_id", "product_id", F.col("quantite").try_cast("int").alias("quantite"),
                      F.col("prix_unitaire").try_cast("double").alias("prix_unitaire"), "_ts_ingestion")
              .join(toutes_cmd, "order_id", "left")
              .join(ref_produits.select("product_id", F.lit(True).alias("_prod_connu")), "product_id", "left"))
    lignes = lignes.withColumn("_motifs_rejet", motifs(
        ("commande_inconnue", F.col("_cmd_connue").isNull()),
        ("produit_inconnu", F.col("_prod_connu").isNull()),
        ("quantite_invalide", F.col("quantite").isNull() | (F.col("quantite") <= 0)),
        ("prix_invalide", F.col("prix_unitaire").isNull() | (F.col("prix_unitaire") <= 0)),
    )).drop("_cmd_connue", "_prod_connu").withColumn("montant_ligne", F.round(F.col("quantite") * F.col("prix_unitaire"), 2))
    bilan["lignes_commande"] = separer(lignes, "lignes_commande")

    # ---------------------------------------------------------------- paiements
    b_pay = bronze(spark, "paiements", lot)
    n_brut = b_pay.count()
    cmd_ref = dedupliquer(b_cmd, "order_id").select(
        "order_id", F.col("montant").try_cast("double").alias("_montant_cmd"), F.lit(True).alias("_cmd_connue"))
    pay = (dedupliquer(b_pay, "payment_id")
           .select("payment_id", "order_id", F.col("montant").try_cast("double").alias("montant"), "statut", "moyen",
                   F.try_to_timestamp("date_paiement", F.lit(FMT)).alias("date_paiement"), "_ts_ingestion", "_lot_id")
           .join(cmd_ref, "order_id", "left"))
    # un seul paiement retenu par commande : protège le CA contre un paiement réémis sous un autre id
    w1 = Window.partitionBy("order_id").orderBy("date_paiement", "payment_id")
    pay = pay.withColumn("_rang_cmd", F.row_number().over(w1))
    pay = pay.withColumn("_motifs_rejet", motifs(
        ("order_id_nul", F.col("order_id").isNull()),
        ("commande_inconnue", F.col("order_id").isNotNull() & F.col("_cmd_connue").isNull()),
        ("montant_invalide", F.col("montant").isNull() | (F.col("montant") < 0)),
        # comparé seulement si le montant de la commande est lui-même plausible (>= 0) : une commande
        # au montant corrompu est déjà en quarantaine, son paiement reste la source fiable
        ("montant_different_commande", F.col("montant").isNotNull() & (F.col("_montant_cmd") >= 0)
         & (F.abs(F.col("montant") - F.col("_montant_cmd")) > 0.01)),
        ("date_invalide", F.col("date_paiement").isNull()),
        ("statut_inconnu", ~F.col("statut").isin(STATUTS_PAIEMENT)),
        ("second_paiement_commande", F.col("_rang_cmd") > 1),
    )).drop("_cmd_connue", "_montant_cmd", "_rang_cmd").withColumn("jour", F.to_date("date_paiement"))
    nv, nr, det = separer(pay, "paiements")
    bilan["paiements"] = (nv, nr, det, n_brut)

    # ---------------------------------------------------------------- interactions
    b_int = bronze(spark, "interactions", lot)
    n_brut = b_int.count()
    it = (dedupliquer(b_int, "event_id")
          .select("event_id", "user_id", "product_id", "session_id", "event_type",
                  F.try_to_timestamp("event_ts", F.lit(FMT)).alias("event_ts"),
                  F.try_to_timestamp("ingestion_ts", F.lit(FMT)).alias("ingestion_ts"),
                  F.nullif(F.col("order_id"), F.lit("")).alias("order_id"), "_ts_ingestion", "_lot_id")
          .join(F.broadcast(ref_produits), "product_id", "left")
          .join(F.broadcast(ref_clients), "user_id", "left"))
    it = it.withColumn("_motifs_rejet", motifs(
        ("user_id_nul", F.col("user_id").isNull()),
        ("client_inconnu", F.col("user_id").isNotNull() & F.col("ville").isNull()),
        ("product_id_nul", F.col("product_id").isNull()),
        ("produit_inconnu", F.col("product_id").isNotNull() & F.col("categorie").isNull()),
        ("type_inconnu", ~F.coalesce(F.col("event_type").isin(TYPES_EVENEMENT), F.lit(False))),
        ("date_invalide", F.col("event_ts").isNull()),
        ("achat_sans_commande", (F.col("event_type") == "purchase") & F.col("order_id").isNull()),
    ))
    it = (it.withColumn("jour", F.to_date("event_ts"))
            .withColumn("heure", F.hour("event_ts"))
            .withColumn("retard_ingestion_s", F.col("ingestion_ts").cast("long") - F.col("event_ts").cast("long"))
            .withColumn("est_tardif", F.col("retard_ingestion_s") > SEUIL_TARDIF_S))
    nv, nr, det = separer(it, "interactions", partition="jour")
    bilan["interactions"] = (nv, nr, det, n_brut)
    return bilan


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--donnees", default=str(DONNEES))
    a = p.parse_args()
    resume = resume_generation(Path(a.donnees))
    lot = lot_id(resume)
    spark = spark_session("silver")
    with chrono(spark, "silver") as m:
        bilan = construire(spark, lot)

    # contrôle : volumes observés contre les anomalies injectées par le générateur (_resume.json)
    inj = resume["injectes"]
    controle = {}
    for t in ("interactions", "commandes", "paiements"):
        nv, nr, det, n_brut = bilan[t]
        controle[t] = {"bronze": n_brut, "doublons_retires": n_brut - nv - nr,
                       "doublons_injectes": inj["doublons"][t], "silver": nv, "quarantaine": nr,
                       "invalides_injectes": inj["invalides"][t], "motifs": det}
    for t in ("clients", "produits", "lignes_commande"):
        nv, nr, det = bilan[t]
        controle[t] = {"silver": nv, "quarantaine": nr, "motifs": det}
    tardifs = spark_lire(spark, "silver", "interactions").where("est_tardif").count()
    controle["interactions"]["tardifs_observes"] = tardifs
    controle["interactions"]["tardifs_injectes"] = inj["tardifs_interactions"]

    print(f"Silver construit en {m['duree_s']} s")
    for t, c in controle.items():
        print(f"  {t:16s} " + "  ".join(f"{k}={v}" for k, v in c.items() if k != "motifs"))
        if c["motifs"]:
            print(f"  {'':16s} motifs : {c['motifs']}")
    enregistrer("silver", {"lot_id": lot, "echelle": resume["echelle"], "skew": resume["skew"],
                           "lakehouse": str(LAKEHOUSE), "duree_s": m["duree_s"], "controle": controle})
    spark.stop()


if __name__ == "__main__":
    main()
