"""Couche Bronze : copie brute et rejouable des exports batch, avec métadonnées d'ingestion.

- Toutes les colonnes restent en texte : aucune donnée n'est perdue ou corrigée ici
  (une date impossible comme 2026-13-45 doit rester visible pour la couche Silver).
- Métadonnées ajoutées : _lot_id, _fichier_source, _ts_ingestion, _source.
- Idempotence : un lot (_lot_id = empreinte des paramètres de génération) n'est ingéré qu'une fois ;
  relancer le job ne duplique pas Bronze. --forcer remplace le lot existant (replaceWhere).

Usage : python -m src.lakehouse.bronze [--donnees donnees_brutes]
"""
import argparse
import hashlib
import json
from pathlib import Path

from pyspark.sql import functions as F

from src.commun import DONNEES, chemin, chrono, enregistrer, resume_generation, spark_session

TABLES = {  # nom -> (chemin relatif, colonne de partition éventuelle)
    "clients": ("clients.csv", None),
    "produits": ("produits.csv", None),
    "commandes": ("commandes.csv", None),
    "lignes_commande": ("lignes_commande.csv", None),
    "paiements": ("paiements.csv", None),
    "interactions": ("interactions/*.csv", "_jour_brut"),
}


def lot_id(resume: dict) -> str:
    cle = {k: resume.get(k) for k in ("graine", "echelle", "skew", "tardifs", "doublons", "invalides")}
    return hashlib.sha1(json.dumps(cle, sort_keys=True).encode()).hexdigest()[:12]


def ingerer(spark, dossier: Path, forcer: bool = False):
    from delta.tables import DeltaTable

    resume = resume_generation(dossier)
    if not resume:
        raise SystemExit(f"{dossier}/_resume.json absent : lancez d'abord le générateur")
    lot = lot_id(resume)
    bilan = {"lot_id": lot, "parametres_generation": {k: resume[k] for k in
             ("graine", "echelle", "skew", "tardifs", "doublons", "invalides")}, "tables": {}}

    for table, (motif, partition) in TABLES.items():
        cible = chemin("bronze", table)
        if DeltaTable.isDeltaTable(spark, cible) and not forcer:
            deja = spark.read.format("delta").load(cible).where(F.col("_lot_id") == lot).limit(1).count()
            if deja:
                print(f"  {table:16s} lot {lot} déjà présent : ignoré (idempotence)")
                bilan["tables"][table] = {"statut": "deja_ingere"}
                continue
        source = dossier / motif
        if not list(dossier.glob(motif)):           # petite échelle : un seul fichier interactions.csv
            source = dossier / f"{table}.csv"
        with chrono(spark, f"bronze_{table}") as m:
            df = (spark.read.option("header", True).option("inferSchema", False)
                  .csv(str(source))
                  .withColumn("_fichier_source", F.col("_metadata.file_path"))
                  .withColumn("_ts_ingestion", F.current_timestamp())
                  .withColumn("_lot_id", F.lit(lot))
                  .withColumn("_source", F.lit("export_batch_generateur")))
            if partition:
                df = df.withColumn(partition, F.substring("event_ts", 1, 10))
            w = df.write.format("delta").option("mergeSchema", "true")
            if partition:
                w = w.partitionBy(partition)
            if forcer and DeltaTable.isDeltaTable(spark, cible):
                w.mode("overwrite").option("replaceWhere", f"_lot_id = '{lot}'").save(cible)
            else:
                w.mode("append").save(cible)
        n = spark.read.format("delta").load(cible).where(F.col("_lot_id") == lot).count()
        bilan["tables"][table] = {"lignes": n, "duree_s": m["duree_s"]}
        print(f"  {table:16s} {n:>10,} lignes  {m['duree_s']:6.1f} s")
    return bilan


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--donnees", default=str(DONNEES))
    p.add_argument("--forcer", action="store_true")
    a = p.parse_args()
    spark = spark_session("bronze")
    bilan = ingerer(spark, Path(a.donnees), a.forcer)
    enregistrer("bronze", bilan)
    spark.stop()


if __name__ == "__main__":
    main()
