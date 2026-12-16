"""Pipeline Spark Structured Streaming (mission 5) : Kafka -> Bronze / Silver / Gold (Delta).

Requêtes lancées dans la même application (déclencheur toutes les --declencheur secondes) :

  bronze_flux        clicks+orders+payments bruts (clé, valeur, topic, partition, offset)
                     -> bronze/flux_evenements. Rien n'est filtré : c'est la source de rejeu.
  silver_clicks      JSON typé, règles qualité, quarantaine, déduplication EXACTE par MERGE Delta
  silver_payments    (insertion seulement si l'identifiant est absent) -> silver/flux_*.
  gold_clics_1min    clics par produit, fenêtre fixe de 1 min en temps événement,
                     watermark --watermark, dropDuplicatesWithinWatermark(event_id).
  gold_paiements_5min montant des paiements validés, fenêtre fixe de 5 min, même politique.

Garanties :
  - source Kafka rejouable + offsets dans le checkpoint de chaque requête ;
  - chaque écriture foreachBatch est idempotente : Delta txnAppId/txnVersion (= batch_id), ou MERGE
    insert-only ; un micro-batch rejoué après une panne n'écrit rien deux fois ;
  - le producteur (générateur) est « au moins une fois » et réémet volontairement des doublons :
    ils sont éliminés par MERGE (Silver, sans limite de temps) et par dropDuplicatesWithinWatermark
    (Gold, état borné par le watermark).
Devenir des événements trop tardifs (event_ts < watermark) : ils restent dans Bronze et dans Silver
(MERGE ne dépend pas du watermark) mais sont exclus des fenêtres Gold ; leur nombre est relevé dans
la métrique numRowsDroppedByWatermark (fichier progress.jsonl) et src/streaming/verifier.py
recalcule les fenêtres exactes depuis Silver pour mesurer l'écart.

Latence de bout en bout (définition retenue) : instant du commit Delta du micro-batch moins ts_envoi
(horodatage posé par le producteur juste avant l'envoi à Kafka). Elle est écrite par micro-batch
dans resultats/streaming/<essai>/latences.jsonl.

Usage : python -m src.streaming.job_streaming --essai normal_100 [--duree 300] [--reinitialiser]
"""
import argparse
import json
import shutil
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.commun import CHECKPOINTS, KAFKA, RESULTATS, chemin, spark_session

S_CLICK = T.StructType([T.StructField(c, T.StringType()) for c in
                        ("event_id", "user_id", "product_id", "session_id", "event_type", "event_ts", "ts_envoi")])
S_PAY = T.StructType([T.StructField(c, T.StringType()) for c in
                      ("payment_id", "order_id", "statut", "event_ts", "ts_envoi")]
                     + [T.StructField("montant", T.DoubleType())])
S_ORDER = T.StructType([T.StructField(c, T.StringType()) for c in
                        ("order_id", "user_id", "product_id", "statut", "event_ts", "ts_envoi")]
                       + [T.StructField("quantite", T.IntegerType()), T.StructField("montant", T.DoubleType())])
TYPES = ["view", "add_to_cart", "remove_from_cart", "purchase"]
TABLES_FLUX = [("bronze", "flux_evenements"), ("silver", "flux_clicks"), ("silver", "flux_orders"),
               ("silver", "flux_payments"), ("quarantaine", "flux_clicks"), ("quarantaine", "flux_payments"),
               ("gold", "flux_clics_produit_1min"), ("gold", "flux_paiements_valides_5min")]


class Journal:
    """Fichiers JSONL de mesures d'un essai."""

    def __init__(self, essai):
        self.dossier = RESULTATS / "streaming" / essai
        self.dossier.mkdir(parents=True, exist_ok=True)

    def ecrire(self, fichier, obj):
        with open(self.dossier / fichier, "a") as f:
            f.write(json.dumps(obj, default=str) + "\n")


def kafka(spark, topics, max_offsets):
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", topics).option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", max_offsets).load())


def parser(df, schema):
    return (df.select(F.col("timestamp").alias("kafka_ts"), F.col("partition"), F.col("offset"),
                      F.from_json(F.col("value").cast("string"), schema).alias("v"))
            .select("kafka_ts", "partition", "offset", "v.*")
            .withColumn("event_ts", F.try_to_timestamp("event_ts"))
            .withColumn("ts_envoi", F.try_to_timestamp("ts_envoi")))


def mesurer(journal, requete, df, batch_id, ecrire):
    """Exécute l'écriture puis journalise la latence publication -> commit du micro-batch."""
    df = df.persist()
    st = df.agg(F.count("*").alias("n"),
                F.percentile_approx(F.unix_micros("ts_envoi"), [0.05, 0.5, 0.95]).alias("q"),
                F.min(F.unix_micros("ts_envoi")).alias("min")).first()
    ecrire(df)
    t_commit = time.time()
    if st["n"]:
        q5, q50, q95 = (x / 1e6 for x in st["q"])
        journal.ecrire("latences.jsonl", {
            "requete": requete, "batch_id": batch_id, "lignes": st["n"], "t_commit": t_commit,
            "latence_p50_s": round(t_commit - q50, 3), "latence_p95_s": round(t_commit - q5, 3),
            "latence_max_s": round(t_commit - st["min"] / 1e6, 3), "latence_min_s": round(t_commit - q95, 3)})
    df.unpersist()


def ajout_idempotent(df, table, app, batch_id, partition=None):
    """Append Delta idempotent : rejouer le même batch_id ne réécrit rien."""
    w = (df.write.format("delta").mode("append")
         .option("txnAppId", app).option("txnVersion", batch_id))
    if partition:
        w = w.partitionBy(partition)
    w.save(table)


def merge_insert(spark, df, table, cle, partition=None):
    """Déduplication exacte : insère seulement les identifiants absents de la table."""
    from delta.tables import DeltaTable
    df = df.dropDuplicates([cle])                                     # doublons dans le même micro-batch
    if not DeltaTable.isDeltaTable(spark, table):
        w = df.write.format("delta").mode("append")
        (w.partitionBy(partition) if partition else w).save(table)
        return
    (DeltaTable.forPath(spark, table).alias("t")
     .merge(df.alias("s"), f"t.{cle} = s.{cle}")
     .whenNotMatchedInsertAll().execute())


def demarrer(spark, a, journal):
    ck = lambda n: str(CHECKPOINTS / n)
    trig = {"processingTime": f"{a.declencheur} seconds"}
    q = []

    # ---------------------------------------------------------------- Bronze : brut, rejouable
    brut = (kafka(spark, "clicks,orders,payments", a.max_offsets)
            .select("topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
                    F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"))
            .withColumn("_ts_ingestion", F.current_timestamp())
            .withColumn("ts_envoi", F.try_to_timestamp(F.get_json_object("valeur", "$.ts_envoi"))))

    def fb_bronze(df, bid):
        mesurer(journal, "bronze_flux", df, bid,
                lambda d: ajout_idempotent(d, chemin("bronze", "flux_evenements"), "bronze_flux", bid, "topic"))
    q.append(brut.writeStream.queryName("bronze_flux").foreachBatch(fb_bronze)
             .option("checkpointLocation", ck("bronze_flux")).trigger(**trig).start())

    # ---------------------------------------------------------------- Silver clicks
    clicks = parser(kafka(spark, "clicks", a.max_offsets), S_CLICK)
    motifs = F.filter(F.array(
        F.when(F.col("event_id").isNull(), F.lit("event_id_nul")),
        F.when(F.col("user_id").isNull(), F.lit("user_id_nul")),
        F.when(F.col("product_id").isNull(), F.lit("product_id_nul")),
        F.when(F.col("event_ts").isNull(), F.lit("date_invalide")),
        F.when(~F.coalesce(F.col("event_type").isin(TYPES), F.lit(False)), F.lit("type_inconnu"))),
        lambda x: x.isNotNull())

    def fb_silver_clicks(df, bid):
        df = (df.withColumn("_motifs_rejet", motifs)
              .withColumn("retard_s", (F.unix_micros("ts_envoi") - F.unix_micros("event_ts")) / 1e6)
              .withColumn("jour", F.to_date("event_ts")))

        def ecrire(d):
            ajout_idempotent(d.where(F.size("_motifs_rejet") > 0), chemin("quarantaine", "flux_clicks"),
                             "quarantaine_clicks", bid)
            merge_insert(spark, d.where(F.size("_motifs_rejet") == 0).drop("_motifs_rejet"),
                         chemin("silver", "flux_clicks"), "event_id")
        mesurer(journal, "silver_clicks", df, bid, ecrire)
    q.append(clicks.writeStream.queryName("silver_clicks").foreachBatch(fb_silver_clicks)
             .option("checkpointLocation", ck("silver_clicks")).trigger(**trig).start())

    # ---------------------------------------------------------------- Silver payments et orders
    pays = parser(kafka(spark, "payments", a.max_offsets), S_PAY)

    def fb_silver_pay(df, bid):
        def ecrire(d):
            invalide = F.coalesce(F.col("payment_id").isNull() | F.col("order_id").isNull()
                                  | F.col("event_ts").isNull() | F.col("montant").isNull() | (F.col("montant") < 0),
                                  F.lit(True))
            ajout_idempotent(d.where(invalide), chemin("quarantaine", "flux_payments"), "quarantaine_payments", bid)
            merge_insert(spark, d.where(~invalide), chemin("silver", "flux_payments"), "payment_id")
        mesurer(journal, "silver_payments", df, bid, ecrire)
    q.append(pays.writeStream.queryName("silver_payments").foreachBatch(fb_silver_pay)
             .option("checkpointLocation", ck("silver_payments")).trigger(**trig).start())

    orders = parser(kafka(spark, "orders", a.max_offsets), S_ORDER)
    q.append(orders.writeStream.queryName("silver_orders")
             .foreachBatch(lambda df, bid: merge_insert(spark, df.where(F.col("order_id").isNotNull()),
                                                        chemin("silver", "flux_orders"), "order_id"))
             .option("checkpointLocation", ck("silver_orders")).trigger(**trig).start())

    # ---------------------------------------------------------------- Gold : fenêtres en temps événement
    clics_1min = (parser(kafka(spark, "clicks", a.max_offsets), S_CLICK)
                  .where(F.col("event_ts").isNotNull() & F.col("product_id").isNotNull() & F.col("event_id").isNotNull())
                  .withWatermark("event_ts", a.watermark)
                  .dropDuplicatesWithinWatermark(["event_id"])
                  .groupBy(F.window("event_ts", "1 minute").alias("fenetre"), "product_id")
                  .agg(F.count("*").alias("nb_clics"), F.max("ts_envoi").alias("dernier_envoi"))
                  .select(F.col("fenetre.start").alias("debut"), F.col("fenetre.end").alias("fin"),
                          "product_id", "nb_clics", "dernier_envoi"))

    def fb_gold_clics(df, bid):
        mesurer(journal, "gold_clics_1min", df.withColumnRenamed("dernier_envoi", "ts_envoi"), bid,
                lambda d: ajout_idempotent(d.withColumnRenamed("ts_envoi", "dernier_envoi")
                                           .withColumn("ts_ecriture", F.current_timestamp()),
                                           chemin("gold", "flux_clics_produit_1min"), "gold_clics", bid))
    q.append(clics_1min.writeStream.queryName("gold_clics_1min").outputMode("append").foreachBatch(fb_gold_clics)
             .option("checkpointLocation", ck("gold_clics_1min")).trigger(**trig).start())

    pay_5min = (parser(kafka(spark, "payments", a.max_offsets), S_PAY)
                .where((F.col("statut") == "valide") & F.col("event_ts").isNotNull() & F.col("payment_id").isNotNull()
                       & (F.col("montant") >= 0))
                .withWatermark("event_ts", a.watermark)
                .dropDuplicatesWithinWatermark(["payment_id"])
                .groupBy(F.window("event_ts", "5 minutes").alias("fenetre"))
                .agg(F.count("*").alias("nb_paiements"), F.round(F.sum("montant"), 2).alias("montant_valide"),
                     F.max("ts_envoi").alias("dernier_envoi"))
                .select(F.col("fenetre.start").alias("debut"), F.col("fenetre.end").alias("fin"),
                        "nb_paiements", "montant_valide", "dernier_envoi"))

    def fb_gold_pay(df, bid):
        mesurer(journal, "gold_paiements_5min", df.withColumnRenamed("dernier_envoi", "ts_envoi"), bid,
                lambda d: ajout_idempotent(d.withColumnRenamed("ts_envoi", "dernier_envoi")
                                           .withColumn("ts_ecriture", F.current_timestamp()),
                                           chemin("gold", "flux_paiements_valides_5min"), "gold_paiements", bid))
    q.append(pay_5min.writeStream.queryName("gold_paiements_5min").outputMode("append").foreachBatch(fb_gold_pay)
             .option("checkpointLocation", ck("gold_paiements_5min")).trigger(**trig).start())
    return q


def ecouteur(spark, journal):
    """Journalise chaque StreamingQueryProgress (débit, durée de batch, lignes écartées par le watermark)."""
    from pyspark.sql.streaming import StreamingQueryListener

    class Ecouteur(StreamingQueryListener):
        def onQueryStarted(self, e):
            journal.ecrire("evenements.jsonl", {"t": time.time(), "evt": "demarrage", "requete": e.name})

        def onQueryProgress(self, e):
            p = e.progress
            journal.ecrire("progress.jsonl", {
                "t": time.time(), "requete": p.name, "batch_id": p.batchId,
                "lignes_entree": p.numInputRows, "debit_entree_s": p.inputRowsPerSecond,
                "debit_traite_s": p.processedRowsPerSecond, "duree_batch_ms": p.batchDuration,
                "watermark": p.eventTime.get("watermark") if p.eventTime else None,
                "ecartees_watermark": sum(s.numRowsDroppedByWatermark for s in p.stateOperators),
                "lignes_etat": sum(s.numRowsTotal for s in p.stateOperators),
                "offsets_fin": json.loads(p.sources[0].endOffset) if p.sources and p.sources[0].endOffset else None,
                "offsets_dispo": json.loads(p.sources[0].latestOffset) if p.sources and p.sources[0].latestOffset else None})

        def onQueryIdle(self, e):
            pass

        def onQueryTerminated(self, e):
            journal.ecrire("evenements.jsonl", {"t": time.time(), "evt": "arret", "exception": e.exception})

    spark.streams.addListener(Ecouteur())


def reinitialiser():
    for c, t in TABLES_FLUX:
        shutil.rmtree(chemin(c, t), ignore_errors=True)
    shutil.rmtree(CHECKPOINTS, ignore_errors=True)
    print("Tables flux_* et checkpoints supprimés")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--essai", default="essai", help="nom du dossier de mesures resultats/streaming/<essai>")
    p.add_argument("--duree", type=int, default=0, help="secondes avant arrêt propre (0 = Ctrl+C)")
    p.add_argument("--watermark", default="2 minutes")
    p.add_argument("--declencheur", type=int, default=5)
    p.add_argument("--max-offsets", type=int, default=200_000, help="maxOffsetsPerTrigger par requête")
    p.add_argument("--reinitialiser", action="store_true", help="efface checkpoints et tables flux_* avant")
    a = p.parse_args()
    if a.reinitialiser:
        reinitialiser()
    spark = spark_session("streaming", {"spark.sql.shuffle.partitions": "8",
                                        "spark.sql.streaming.stateStore.providerClass":
                                        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"},
                          kafka=True)
    journal = Journal(a.essai)
    journal.ecrire("evenements.jsonl", {"t": time.time(), "evt": "lancement", "parametres": vars(a)})
    ecouteur(spark, journal)
    requetes = demarrer(spark, a, journal)
    print(f"{len(requetes)} requêtes démarrées ; mesures dans {journal.dossier}")
    try:
        debut = time.time()
        while all(r.isActive for r in requetes):
            if a.duree and time.time() - debut > a.duree:
                break
            time.sleep(2)
        for r in requetes:
            if r.exception():
                print(r.name, r.exception())
    except KeyboardInterrupt:
        pass
    for r in requetes:
        r.stop()
    spark.stop()


if __name__ == "__main__":
    main()
