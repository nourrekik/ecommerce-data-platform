#!/usr/bin/env bash
# Soumission d'un job du pipeline sur Kubernetes en mode cluster (le driver tourne dans un pod).
#
#   ./k8s/spark-submit.sh bronze           # puis silver, gold
#   EXECUTEURS=2 ./k8s/spark-submit.sh gold
#
# Prérequis (cluster local : Docker Desktop Kubernetes, kind ou minikube) :
#   docker build -f docker/spark.Dockerfile -t ecommerce-spark:4.0.1 .
#   kind load docker-image ecommerce-spark:4.0.1        # kind seulement
#   kubectl apply -f k8s/00-namespace-rbac.yaml -f k8s/01-stockage.yaml
#   kubectl -n ecommerce wait --for=condition=complete job/generer-donnees --timeout=300s
#   spark-submit disponible : .venv/bin/spark-submit (paquet pyspark) ou $SPARK_HOME/bin
set -euo pipefail
cd "$(dirname "$0")/.."
ETAPE=${1:?bronze|silver|gold}
APISERVER=$(kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}')
SUBMIT=${SPARK_SUBMIT:-.venv/bin/spark-submit}
EXECUTEURS=${EXECUTEURS:-2}

$SUBMIT \
  --master "k8s://$APISERVER" \
  --deploy-mode cluster \
  --name "ecommerce-$ETAPE" \
  --conf spark.kubernetes.namespace=ecommerce \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.container.image=ecommerce-spark:4.0.1 \
  --conf spark.kubernetes.container.image.pullPolicy=IfNotPresent \
  --conf spark.executor.instances="$EXECUTEURS" \
  --conf spark.driver.cores=1 --conf spark.driver.memory=1g \
  --conf spark.executor.cores=1 --conf spark.executor.memory=1g \
  --conf spark.kubernetes.executor.request.cores=500m \
  --conf spark.kubernetes.driver.request.cores=500m \
  --conf spark.kubernetes.memoryOverheadFactor=0.2 \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.kubernetes.driverEnv.DONNEES_DIR=/data/donnees_brutes \
  --conf spark.kubernetes.driverEnv.LAKEHOUSE_DIR=/data/lakehouse \
  --conf spark.kubernetes.driverEnv.RESULTATS_DIR=/data/resultats \
  --conf spark.kubernetes.driverEnv.SPARK_JARS_INCLUS=1 \
  --conf spark.executorEnv.PYTHONPATH=/app \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.data.options.claimName=lakehouse \
  --conf spark.kubernetes.driver.volumes.persistentVolumeClaim.data.mount.path=/data \
  --conf spark.kubernetes.executor.volumes.persistentVolumeClaim.data.options.claimName=lakehouse \
  --conf spark.kubernetes.executor.volumes.persistentVolumeClaim.data.mount.path=/data \
  --conf spark.kubernetes.driver.label.app=ecommerce --conf spark.kubernetes.executor.label.app=ecommerce \
  "local:///app/src/lakehouse/$ETAPE.py"

echo "Logs du driver : kubectl -n ecommerce logs -l spark-role=driver,app=ecommerce --tail=50"
