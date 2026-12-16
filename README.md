# Real-Time E-Commerce Data Platform

Projet final du module **Données distribuées** (M2, 2026-2027) : plateforme distribuée batch et
streaming pour un site de commerce électronique fictif. Elle va de l'ingestion jusqu'aux features
pour l'IA, avec des mesures reproductibles.

| Sujet | Fichier |
|---|---|
| Architecture, choix, CAP, consensus, points de défaillance (mission 1) | [docs/architecture.md](docs/architecture.md) |
| Rapport technique (à exporter en PDF) | [docs/rapport.md](docs/rapport.md) |
| Résultats mesurés (générés depuis `resultats/*.json`) | [docs/resultats.md](docs/resultats.md) |
| Sujet et kit d'origine | `sujet_projet_donnees_distribuees.pdf`, [docs/kit_README.md](docs/kit_README.md) |

## Arborescence

```
generer_donnees_projet.py      générateur fourni (non modifié)
docker-compose.yml             Kafka, CockroachDB x3, Cassandra (x1 ou x3), Spark : par profils
docker/spark.Dockerfile        image Spark 4.0.1 + Delta + connecteur Kafka (Compose et Kubernetes)
k8s/                           namespace, RBAC, quota, PVC, job de génération, spark-submit en mode cluster
cql/, sql/cockroach/           schémas et requêtes de vérification Cassandra / CockroachDB
src/commun.py                  session Spark + Delta, chemins, métriques du Spark UI, journal des mesures
src/stockage/                  chargeurs Cassandra et CockroachDB, transaction métier, sonde de panne
src/lakehouse/                 bronze.py, silver.py, gold.py, versioning_demo.py
src/batch/                     bench_spark.py (jointures, skew, plans), bench_scalabilite.py
src/streaming/                 creer_topics.py, job_streaming.py, verifier.py
src/features/ + features/      features Spark, dépôt Feast, récupération historique contrôlée (bonus)
scripts/                       bench_skew.sh, bench_streaming.sh, panne_cockroach.sh, panne_streaming.sh,
                               generer_figures.py, analyses de journaux
resultats/                     mesures JSON horodatées (versionnées), plans d'exécution, journaux de panne
```

## Prérequis

- Python 3.10 à 3.13 et Java 17 (Spark 4.0.1). Machine de référence : Apple M1, 8 cœurs, 8 Go de RAM.
- Docker Desktop (ou équivalent) pour Kafka, Cassandra et CockroachDB ; prévoir environ 4 Go de RAM
  pour Docker. Les services se lancent **par profil** : inutile de tout démarrer en même temps.
- Facultatif : un cluster Kubernetes local (Docker Desktop, kind ou minikube) pour la mission 7.
- Environ 3 Go de disque libre aux échelles 0.1 et 0.5.

```bash
make installer                     # .venv + requirements.txt (pyspark, delta-spark, clients des bases)
python3 -m venv .venv-feast && .venv-feast/bin/pip install -r requirements-feast.txt   # bonus Feast
```

Au premier lancement, Spark télécharge les jars Delta et Kafka depuis Maven Central (cache Ivy).

## Parcours de démonstration

Chaque commande `make` correspond à une commande Python ou shell explicite (voir le `Makefile`).
`make aide` liste les cibles.

### 1. Données et lakehouse (sans Docker)
```bash
make donnees                 # échelle 0.1 : 10 000 clients, 505 000 interactions, 50 500 commandes
make lakehouse               # Bronze -> Silver (bilan qualité vs _resume.json) -> Gold (KPI)
make versioning              # UPDATE, lecture versionAsOf / timestampAsOf, RESTORE
```
Contrôle attendu : Silver retire exactement les doublons et isole exactement les invalides annoncés
dans `donnees_brutes/_resume.json`. Le bilan est affiché et enregistré dans `resultats/silver_*.json`.

### 2. Spark batch : plans et optimisations
```bash
.venv/bin/python -m src.lakehouse.gold --explain   # plan physique formaté de fait_commandes
make bench-jointures         # sort-merge vs broadcast vs AQE ; plans dans resultats/plans/
make bench-skew ECHELLE=0.5  # équilibré / 40 % sur P00042 ; sans AQE, AQE skew join, salage, broadcast
make bench-scalabilite       # pipeline complet à 0.1 et 0.5, 3 répétitions
```
Le Spark UI est sur http://localhost:4040 pendant les jobs ; les métriques des benchmarks sont lues
par son API REST et enregistrées avec chaque résultat.

### 3. Bases distribuées
```bash
make cockroach-up            # 3 nœuds, UI http://localhost:8080
make cockroach               # schéma, chargement (les contraintes rejettent les invalides), requêtes de vérification
make transaction             # atomicité : succès, rollback sur contrainte, rollback explicite, concurrence
make panne-cockroach         # kill d'un nœud, puis de deux, puis redémarrages, avec une sonde d'écriture continue

make cassandra-up            # 1 nœud
make cassandra               # 3 tables orientées requêtes + compteurs, puis requêtes CQL
```

### 4. Streaming
```bash
make kafka-up                # broker KRaft, UI http://localhost:8088
make topics                  # clicks (6 partitions, clé user_id), orders / payments (3, clé order_id)
make streaming               # terminal 1 : job Structured Streaming
make producteur              # terminal 2 : 100 événements/s pendant 120 s
make verifier                # bilan : Kafka vs Bronze vs Silver, fenêtres, latence, retard accumulé
make bench-streaming         # 100, 500, 1000 msg/s, pic, tardifs, doublons (environ 30 min)
make panne-streaming         # kill -9 du job en plein flux, puis reprise sur checkpoints
```

### 5. Features pour l'IA (bonus)
```bash
make features                # instantanés quotidiens client et produit (Spark -> Parquet + Delta)
make feast                   # feast apply, get_historical_features, contrôle indépendant en pandas
```

### 6. Kubernetes
```bash
make image                   # image ecommerce-spark:4.0.1
make k8s-apply               # namespace, RBAC, quota, PVC, génération des données dans le volume
make k8s-gold                # bronze, silver, gold soumis en mode cluster (1 driver + 2 exécuteurs)
```

### 7. Rapport
```bash
make figures                 # docs/resultats.md + docs/figures/*.png à partir des mesures réelles
```

## Hypothèses

- Échelle 0.1 pour le développement, et 0.1 et 0.5 pour les mesures de scalabilité (5 M d'interactions à
  l'échelle 1 dépassent le disque libre de la machine de référence). L'échelle est notée dans chaque résultat.
- Graine 42 partout. Les identifiants des clients et des produits du flux existent dans les référentiels
  batch (même `--echelle`).
- CA « payé » = commandes au statut `payee` dont l'unique paiement retenu est `valide`. Une commande en
  quarantaine (client nul, montant négatif) n'est pas comptée, même si son paiement est valide.
- Un paiement dont la commande a un montant corrompu n'est pas rejeté pour « montant différent » :
  c'est la commande qui est fautive, et le paiement reste la source fiable.
- L'historique Bronze provient des exports CSV du générateur, qui contiennent exactement ce qui est chargé
  dans Cassandra et CockroachDB. Il n'y a pas de CDC (facultative selon le sujet).

## Limites connues

- **Topologies** : seul CockroachDB est en cluster (3 conteneurs sur une seule machine, ce qui ne
  protège ni contre une panne de la machine, ni contre une partition réseau réelle). Kafka (1 broker,
  RF=1) et Cassandra (1 nœud par défaut) sont des points uniques de défaillance. Spark tourne en
  `local[*]` : un seul driver.
- **Reprise ≠ haute disponibilité** : après un crash, le streaming reprend sans perte depuis ses
  checkpoints, mais rien n'est traité pendant la panne.
- **Exactement une fois** : il est garanti de Kafka jusqu'à Delta (offsets dans le checkpoint et commits
  idempotents). Il ne l'est **pas** côté producteur (au moins une fois, avec des doublons volontaires).
  Les doublons sont éliminés par MERGE en Silver (sans limite de temps) et par
  `dropDuplicatesWithinWatermark` en Gold : un doublon qui arrive après le watermark n'est pas
  dédupliqué dans les fenêtres.
- **Événements trop tardifs** : ils sont exclus des fenêtres Gold (comptés dans
  `numRowsDroppedByWatermark`), mais conservés en Bronze et Silver. Un recalcul batch peut corriger les fenêtres.
- **Latence** : un micro-batch toutes les 5 s, plus la fenêtre et le watermark pour les agrégats (mode
  append). Une fenêtre de 1 min n'est donc publiée qu'environ 3 min après son début.
- Les compteurs Cassandra ne sont pas idempotents (un rejeu compte deux fois) : ils servent uniquement
  à la démonstration.
- Le producteur Python est mono-thread : au-delà de quelques milliers de messages par seconde, c'est lui
  le goulot (le message « retard » est relevé dans `producteur.log`).
- Pas de secret : toutes les bases tournent en mode `--insecure` / sans authentification, en local uniquement.
