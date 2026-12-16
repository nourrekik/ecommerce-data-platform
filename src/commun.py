"""Socle commun : chemins, session Spark avec Delta Lake, lecture des métriques du Spark UI.

Toutes les valeurs se règlent par variables d'environnement (voir conf/env.exemple).
"""
import json
import os
import time
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

RACINE = Path(__file__).resolve().parents[1]
DONNEES = Path(os.getenv("DONNEES_DIR", RACINE / "donnees_brutes"))
LAKEHOUSE = Path(os.getenv("LAKEHOUSE_DIR", RACINE / "lakehouse"))
CHECKPOINTS = Path(os.getenv("CHECKPOINT_DIR", RACINE / "checkpoints"))
RESULTATS = Path(os.getenv("RESULTATS_DIR", RACINE / "resultats"))

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
SPARK_VERSION = "4.0.1"
SCALA = "2.13"
PAQUETS = [f"io.delta:delta-spark_{SCALA}:4.0.0",
           f"org.apache.spark:spark-sql-kafka-0-10_{SCALA}:{SPARK_VERSION}"]


def chemin(couche: str, table: str) -> str:
    return str(LAKEHOUSE / couche / table)


def spark_session(nom: str, extra: dict | None = None, kafka: bool = False):
    """Session Spark locale avec Delta Lake.

    `extra` permet aux benchmarks de fixer AQE, broadcast, partitions de shuffle, etc.
    """
    from pyspark.sql import SparkSession

    paquets = PAQUETS if kafka else PAQUETS[:1]
    b = SparkSession.builder.appName(nom)
    # lancé par spark-submit (Kubernetes, cluster) : le master vient de spark-submit, ne pas l'écraser
    if os.getenv("SPARK_MASTER") or not os.getenv("PYSPARK_GATEWAY_PORT"):
        b = b.master(os.getenv("SPARK_MASTER", "local[*]"))
    if not os.getenv("SPARK_JARS_INCLUS"):          # image Docker/K8s : jars déjà dans /opt/spark/jars
        b = b.config("spark.jars.packages", ",".join(paquets))
    b = (b
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "3g"))
         .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.databricks.delta.schema.autoMerge.enabled", "false"))
    for k, v in (extra or {}).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --------------------------------------------------------------------------- mesures
def ui_api(spark, suffixe: str):
    """Interroge l'API REST du Spark UI (mêmes chiffres que l'onglet Stages)."""
    url = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    with urllib.request.urlopen(f"{url}/api/v1/applications/{app}/{suffixe}", timeout=10) as r:
        return json.load(r)


def stages_depuis(spark, groupe: str):
    """Métriques agrégées des stages d'un job group (durée, shuffle, distribution des tâches)."""
    jobs = [j for j in ui_api(spark, "jobs") if j.get("jobGroup") == groupe]
    ids = sorted({s for j in jobs for s in j["stageIds"]})
    res = {"shuffle_read_octets": 0, "shuffle_write_octets": 0, "entree_octets": 0,
           "nb_stages": 0, "nb_taches": 0, "stages": []}
    for sid in ids:
        for st in ui_api(spark, f"stages/{sid}"):
            if st["status"] not in ("COMPLETE",):
                continue
            res["nb_stages"] += 1
            res["nb_taches"] += st["numTasks"]
            res["shuffle_read_octets"] += st["shuffleReadBytes"]
            res["shuffle_write_octets"] += st["shuffleWriteBytes"]
            res["entree_octets"] += st["inputBytes"]
            q = ui_api(spark, f"stages/{sid}/{st['attemptId']}/taskSummary?quantiles=0.0,0.5,0.95,1.0")
            duree = q.get("executorRunTime", [0, 0, 0, 0])
            res["stages"].append({
                "stage": sid, "nom": st["name"][:60], "taches": st["numTasks"],
                "shuffle_read": st["shuffleReadBytes"], "shuffle_write": st["shuffleWriteBytes"],
                "tache_ms_min": duree[0], "tache_ms_mediane": duree[1],
                "tache_ms_p95": duree[2], "tache_ms_max": duree[3],
            })
    return res


@contextmanager
def chrono(spark, groupe: str, description: str = ""):
    """Mesure la durée murale d'un bloc et rattache ses jobs Spark à un groupe."""
    spark.sparkContext.setJobGroup(groupe, description or groupe, interruptOnCancel=False)
    t0 = time.perf_counter()
    mesure = {"groupe": groupe}
    try:
        yield mesure
    finally:
        mesure["duree_s"] = round(time.perf_counter() - t0, 3)
        spark.sparkContext.setLocalProperty("spark.jobGroup.id", None)


def machine():
    import platform
    import subprocess
    info = {"os": platform.platform(), "python": platform.python_version(),
            "cpu_logiques": os.cpu_count()}
    try:
        info["memoire_go"] = round(int(subprocess.check_output(["sysctl", "-n", "hw.memsize"])) / 2**30, 1)
        info["cpu"] = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"]).decode().strip()
    except Exception:
        try:
            info["memoire_go"] = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30, 1)
        except Exception:
            pass
    return info


def enregistrer(nom: str, contenu: dict):
    """Écrit un résultat horodaté dans resultats/ (jamais écrasé : un fichier par essai)."""
    RESULTATS.mkdir(parents=True, exist_ok=True)
    contenu = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "machine": machine(), **contenu}
    f = RESULTATS / f"{nom}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    f.write_text(json.dumps(contenu, indent=2, ensure_ascii=False, default=str))
    print(f"-> {f.relative_to(RACINE)}")
    return f


def resume_generation(dossier: Path = DONNEES) -> dict:
    f = Path(dossier) / "_resume.json"
    return json.loads(f.read_text()) if f.exists() else {}
