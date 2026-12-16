"""Benchmarks Spark batch (mission 4 et section 6) : jointures, skew, plans d'exécution.

Méthode commune :
  - lecture des tables Silver (Delta) ; une exécution « à blanc » chauffe le cache disque et la JVM ;
  - chaque variante est exécutée N fois (3 par défaut) ; on retient la médiane de la durée murale ;
  - l'action est une écriture vers le puits `noop` : tout le plan s'exécute, rien n'est rapatrié ;
  - shuffle, nombre de tâches et distribution des durées de tâches viennent de l'API REST du Spark UI ;
  - le plan physique (explain formatted) de chaque variante est sauvegardé dans resultats/plans/ ;
  - l'équivalence des résultats est vérifiée contre la variante de référence (mêmes lignes, mêmes valeurs).

Usage :
  python -m src.batch.bench_spark jointures [--repetitions 3]
  LAKEHOUSE_DIR=lakehouse_skew python -m src.batch.bench_spark skew --etiquette desequilibre
  python -m src.batch.bench_spark skew --etiquette equilibre
"""
import argparse
import re
import statistics

from pyspark.sql import functions as F

from src.commun import RESULTATS, chemin, chrono, enregistrer, spark_session, stages_depuis

BASE = {"spark.sql.adaptive.enabled": "false", "spark.sql.autoBroadcastJoinThreshold": "-1"}


def requete(spark, variante, sel=16):
    """Interactions x produits, puis agrégat par catégorie et type d'événement."""
    # user_id traverse le shuffle (clients distincts) : sans colonne peu compressible, les lignes de la
    # clé chaude sont identiques, se compressent presque entièrement, et AQE (qui mesure des octets)
    # ne voit plus le skew (constaté au premier essai, cf. resultats/bench_skew_v1_*).
    it = spark.read.format("delta").load(chemin("silver", "interactions")).select("user_id", "product_id", "event_type")
    pr = spark.read.format("delta").load(chemin("silver", "produits")).select("product_id", "categorie", "prix")
    if variante == "broadcast":
        j = it.join(F.broadcast(pr), "product_id")
    elif variante == "salage":
        # sel aléatoire côté gros (interactions), réplication du petit côté sur toutes les valeurs du sel
        it = it.withColumn("sel", (F.rand(7) * sel).cast("int"))
        pr = pr.withColumn("sel", F.explode(F.sequence(F.lit(0), F.lit(sel - 1))))
        j = it.join(pr, ["product_id", "sel"]).drop("sel")
    else:
        j = it.join(pr, "product_id")
    return (j.groupBy("categorie", "event_type")
            .agg(F.count("*").alias("n"), F.round(F.sum("prix"), 2).alias("somme_prix"),
                 F.approx_count_distinct("user_id", 0.01).alias("clients_distincts_approx")))


def analyser_plan(texte):
    """Compte les nœuds du plan physique (section détaillée « (n) Nœud » du format formatted)."""
    noeuds = re.findall(r"^\(\d+\) (\w+)", texte, flags=re.M)
    return {"exchanges_shuffle": len(re.findall(r"Arguments: hashpartitioning", texte)),
            "broadcast_exchange": noeuds.count("BroadcastExchange"),
            "sort_merge_join": noeuds.count("SortMergeJoin"),
            "broadcast_hash_join": noeuds.count("BroadcastHashJoin"),
            "aqe": "AdaptiveSparkPlan" in texte}


def executer(spark, nom, confs, variante, repetitions, reference=None):
    for k, v in {**BASE, **confs}.items():
        spark.conf.set(k, v)
    df = requete(spark, variante)
    plan = df._jdf.queryExecution().explainString(spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
    (RESULTATS / "plans").mkdir(parents=True, exist_ok=True)
    df.write.format("noop").mode("overwrite").save()                     # exécution à blanc
    essais = []
    for i in range(repetitions):
        with chrono(spark, f"{nom}_{i}") as m:
            requete(spark, variante).write.format("noop").mode("overwrite").save()
        m.update(stages_depuis(spark, f"{nom}_{i}"))
        essais.append(m)
        print(f"  {nom:28s} essai {i + 1}: {m['duree_s']:7.2f} s  shuffle écrit {m['shuffle_write_octets'] / 2**20:8.1f} Mio")
    # plan final après exécution (avec AQE, le plan adaptatif n'est connu qu'à la fin)
    df_final = requete(spark, variante)
    resultat = sorted(tuple(r) for r in df_final.collect())
    plan_final = df_final._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
    (RESULTATS / "plans" / f"{nom}.txt").write_text(f"== plan avant exécution ==\n{plan}\n\n== plan final ==\n{plan_final}")
    med = sorted(essais, key=lambda e: e["duree_s"])[len(essais) // 2]
    pire = max(med["stages"], key=lambda s: s["tache_ms_max"], default={})
    return {
        "variante": nom, "confs": confs, "durees_s": [e["duree_s"] for e in essais],
        "duree_mediane_s": statistics.median(e["duree_s"] for e in essais),
        "shuffle_write_mio": round(med["shuffle_write_octets"] / 2**20, 2),
        "shuffle_read_mio": round(med["shuffle_read_octets"] / 2**20, 2),
        "nb_taches": med["nb_taches"], "stage_le_plus_lent": pire,
        "ratio_tache_max_sur_mediane": round(pire.get("tache_ms_max", 0) / max(pire.get("tache_ms_mediane", 1), 1), 1),
        "plan": analyser_plan(plan_final), "plan_fichier": f"resultats/plans/{nom}.txt",
        "resultat_identique_reference": None if reference is None else resultat == reference,
    }, resultat


def distribution_cles(spark):
    it = spark.read.format("delta").load(chemin("silver", "interactions"))
    n = it.count()
    top = it.groupBy("product_id").count().orderBy(F.desc("count")).limit(5).collect()
    return {"interactions": n, "top_produits": [{"product_id": r[0], "n": r[1], "part": round(r[1] / n, 4)} for r in top]}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("test", choices=["jointures", "skew"])
    p.add_argument("--repetitions", type=int, default=3)
    p.add_argument("--etiquette", default="", help="ex. equilibre / desequilibre")
    a = p.parse_args()
    spark = spark_session(f"bench_{a.test}", {"spark.sql.shuffle.partitions": "16"})
    dist = distribution_cles(spark)
    print(f"Données : {dist}")
    variantes = []
    if a.test == "jointures":
        plan = [("reference_sort_merge", {}, "simple"),
                ("optimisee_broadcast", {}, "broadcast"),
                ("aqe_auto", {"spark.sql.adaptive.enabled": "true",
                              "spark.sql.autoBroadcastJoinThreshold": "10MB"}, "simple")]
    else:
        e = a.etiquette or "skew"
        aqe_skew = {"spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.skewJoin.enabled": "true",
                    "spark.sql.adaptive.coalescePartitions.enabled": "false",
                    "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
                    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "1MB",
                    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "1MB"}
        plan = [(f"{e}_sort_merge_sans_aqe", {}, "simple"),
                (f"{e}_aqe_skew_join", aqe_skew, "simple"),
                (f"{e}_salage_16", {}, "salage"),
                (f"{e}_broadcast", {}, "broadcast")]
    ref = None
    for nom, confs, var in plan:
        r, res = executer(spark, nom, confs, var, a.repetitions, ref)
        ref = ref if ref is not None else res
        variantes.append(r)
        print(f"  => {nom}: médiane {r['duree_mediane_s']} s, tâche max/médiane {r['ratio_tache_max_sur_mediane']}, "
              f"plan {r['plan']}, identique={r['resultat_identique_reference']}")
    enregistrer(f"bench_{a.test}{'_' + a.etiquette if a.etiquette else ''}",
                {"test": a.test, "etiquette": a.etiquette, "repetitions": a.repetitions,
                 "lakehouse": chemin("silver", ""), "donnees": dist, "variantes": variantes})
    spark.stop()


if __name__ == "__main__":
    main()
