"""Bilan d'un essai streaming : pertes, doublons, effet du watermark, débit, latence, retard accumulé.

Comptages comparés :
  Kafka (offsets de fin - offsets de début, par topic)        = messages publiés, doublons compris
  bronze/flux_evenements (lignes, et (topic, partition, offset) distincts)
      -> perte si lignes < Kafka ; double écriture si lignes > distincts
  silver/flux_clicks : lignes et event_id distincts (doublon si différents)
      + quarantaine ; event_id distincts publiés (lus dans Bronze) = attendu
  gold/flux_clics_produit_1min : somme des nb_clics comparée à un recalcul batch exact depuis Silver
      sur les fenêtres déjà fermées -> l'écart = événements exclus car trop tardifs

Usage : python -m src.streaming.verifier --essai normal_100
"""
import argparse
import json
import statistics

from pyspark.sql import functions as F

from src.commun import KAFKA, RESULTATS, chemin, enregistrer, spark_session


def offsets_kafka():
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA)
    res = {}
    for t in ("clicks", "orders", "payments"):
        parts = [TopicPartition(t, p) for p in (c.partitions_for_topic(t) or [])]
        fin, debut = c.end_offsets(parts), c.beginning_offsets(parts)
        res[t] = sum(fin[p] - debut[p] for p in parts)
    c.close()
    return res


def lire(spark, couche, t):
    return spark.read.format("delta").load(chemin(couche, t))


def quantiles(v, qs=(0.5, 0.95)):
    if not v:
        return {}
    v = sorted(v)
    return {f"p{int(q * 100)}": round(v[min(len(v) - 1, int(q * len(v)))], 3) for q in qs}


def analyser_journaux(essai):
    d = RESULTATS / "streaming" / essai
    lat = [json.loads(l) for l in open(d / "latences.jsonl")] if (d / "latences.jsonl").exists() else []
    prog = [json.loads(l) for l in open(d / "progress.jsonl")] if (d / "progress.jsonl").exists() else []
    res = {}
    for req in sorted({x["requete"] for x in lat}):
        xs = [x for x in lat if x["requete"] == req]
        res[req] = {"micro_batches": len(xs), "lignes": sum(x["lignes"] for x in xs),
                    "latence_p50_s_mediane": round(statistics.median(x["latence_p50_s"] for x in xs), 3),
                    "latence_p95_s_mediane": round(statistics.median(x["latence_p95_s"] for x in xs), 3),
                    "latence_p95_s_max": max(x["latence_p95_s"] for x in xs)}
    for req in sorted({x["requete"] for x in prog}):
        xs = [x for x in prog if x["requete"] == req and x["lignes_entree"]]
        if not xs:
            continue
        duree = (xs[-1]["t"] - xs[0]["t"]) or 1
        retard = []
        for x in xs:   # retard accumulé = messages disponibles dans Kafka mais pas encore lus
            if x["offsets_dispo"] and x["offsets_fin"]:
                retard.append(sum(int(o) for tp in x["offsets_dispo"].values() for o in tp.values())
                              - sum(int(o) for tp in x["offsets_fin"].values() for o in tp.values()))
        res.setdefault(req, {}).update({
            "debit_traite_moyen_s": round(sum(x["lignes_entree"] for x in xs) / duree, 1),
            "debit_traite_spark_mediane_s": round(statistics.median(x["debit_traite_s"] or 0 for x in xs), 1),
            "duree_batch_ms": quantiles([x["duree_batch_ms"] for x in xs]),
            "ecartees_watermark_total": sum(x["ecartees_watermark"] or 0 for x in xs),
            "retard_accumule_max_messages": max(retard) if retard else None,
            "retard_accumule_fin_messages": retard[-1] if retard else None})
    return res


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--essai", required=True)
    a = p.parse_args()
    spark = spark_session("verifier", kafka=False)
    kafka = offsets_kafka()
    bronze = lire(spark, "bronze", "flux_evenements")
    b_topic = {r["topic"]: (r["n"], r["d"]) for r in bronze.groupBy("topic").agg(
        F.count("*").alias("n"), F.countDistinct("partition", "offset").alias("d")).collect()}
    ids_publies = (bronze.where("topic = 'clicks'")
                   .select(F.get_json_object("valeur", "$.event_id").alias("event_id")).distinct().count())
    s_clk = lire(spark, "silver", "flux_clicks")
    s_n, s_d = s_clk.count(), s_clk.select("event_id").distinct().count()
    try:
        q_n = lire(spark, "quarantaine", "flux_clicks").select("event_id").distinct().count()
    except Exception:
        q_n = 0
    s_pay = lire(spark, "silver", "flux_payments")

    # recalcul exact des fenêtres 1 min depuis Silver, sur les fenêtres déjà émises par le streaming
    g = lire(spark, "gold", "flux_clics_produit_1min")
    doublons_fenetres = g.groupBy("debut", "product_id").count().where("count > 1").count()
    exact = (s_clk.withColumn("debut", F.window("event_ts", "1 minute").start)
             .groupBy("debut", "product_id").agg(F.count("*").alias("exact")))
    fen = g.select("debut").distinct()
    comp = (exact.join(fen, "debut").join(g.select("debut", "product_id", "nb_clics"), ["debut", "product_id"], "left")
            .na.fill(0, ["nb_clics"]))
    c = comp.agg(F.sum("exact").alias("exact"), F.sum("nb_clics").alias("streaming"),
                 F.sum(F.when(F.col("exact") != F.col("nb_clics"), 1).otherwise(0)).alias("cellules_differentes")).first()
    tardifs = s_clk.where("retard_s > 120").count()

    gp = lire(spark, "gold", "flux_paiements_valides_5min")
    bilan = {
        "kafka_messages": kafka,
        "bronze": {t: {"lignes": n, "offsets_distincts": d, "perte": kafka.get(t, 0) - d, "double_ecriture": n - d}
                   for t, (n, d) in b_topic.items()},
        "clicks": {"event_id_publies_distincts": ids_publies, "messages_publies": kafka.get("clicks"),
                   "doublons_publies": kafka.get("clicks", 0) - ids_publies,
                   "silver_lignes": s_n, "silver_event_id_distincts": s_d, "silver_doublons": s_n - s_d,
                   "quarantaine": q_n, "perte_silver": ids_publies - s_d - q_n,
                   "silver_tardifs_plus_2min": tardifs},
        "paiements": {"silver_lignes": s_pay.count(), "silver_distincts": s_pay.select("payment_id").distinct().count()},
        "fenetres_1min": {"fenetres": fen.count(), "clics_exacts_silver": c["exact"], "clics_streaming": c["streaming"],
                          "ecart": (c["exact"] or 0) - (c["streaming"] or 0),
                          "cellules_differentes": c["cellules_differentes"], "doublons_de_fenetre": doublons_fenetres},
        "fenetres_5min_paiements": {"fenetres": gp.count(),
                                    "montant_total": gp.agg(F.round(F.sum("montant_valide"), 2)).first()[0]},
        "journaux": analyser_journaux(a.essai),
    }
    print(json.dumps(bilan, indent=2, ensure_ascii=False, default=str))
    enregistrer(f"streaming_{a.essai}", {"essai": a.essai, "bilan": bilan})
    spark.stop()


if __name__ == "__main__":
    main()
