# Raccourcis du parcours de démonstration (voir README.md). `make aide` liste les cibles.
PY      ?= .venv/bin/python
ECHELLE ?= 0.1
FILTRE  := 2>&1 | sh scripts/filtre_logs.sh

.PHONY: aide installer donnees lakehouse bronze silver gold versioning plans bench-jointures bench-skew \
        bench-scalabilite kafka-up cockroach-up cassandra-up stockage cockroach cassandra transaction \
        topics streaming producteur verifier bench-streaming panne-streaming panne-cockroach features feast \
        figures image k8s-apply k8s-gold arreter nettoyer

aide:
	@grep -E '^[a-z-]+:.*## ' Makefile | awk -F':.*## ' '{printf "  %-20s %s\n", $$1, $$2}'

installer: ## crée .venv et installe les dépendances
	python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

donnees: ## génère l'historique (ECHELLE=0.1 par défaut)
	$(PY) generer_donnees_projet.py --echelle $(ECHELLE)

bronze: ## Bronze : CSV -> Delta brut + métadonnées
	$(PY) -m src.lakehouse.bronze $(FILTRE)
silver: ## Silver : typage, qualité, déduplication, quarantaine
	$(PY) -m src.lakehouse.silver $(FILTRE)
gold: ## Gold : étoile + KPI
	$(PY) -m src.lakehouse.gold $(FILTRE)
lakehouse: bronze silver gold ## Bronze + Silver + Gold
versioning: ## démo time travel / RESTORE Delta
	$(PY) -m src.lakehouse.versioning_demo $(FILTRE)

bench-jointures: ## benchmark sort-merge vs broadcast vs AQE (3 répétitions)
	$(PY) -m src.batch.bench_spark jointures $(FILTRE)
bench-skew: ## skew : équilibré / déséquilibré / AQE / salage / broadcast (ECHELLE=0.5)
	ECHELLE=$(ECHELLE) ./scripts/bench_skew.sh
bench-scalabilite: ## pipeline complet à 0.1 et 0.5
	$(PY) -m src.batch.bench_scalabilite --echelles 0.1 0.5 --repetitions 3

kafka-up: ## démarre Kafka (+ UI sur http://localhost:8088)
	docker compose --profile kafka up -d --wait kafka
cockroach-up: ## démarre CockroachDB 3 nœuds (UI http://localhost:8080)
	docker compose --profile cockroach up -d --wait roach1 roach2 roach3 && docker compose --profile cockroach up roach-init
cassandra-up: ## démarre Cassandra 1 nœud
	docker compose --profile cassandra up -d --wait cassandra1

cockroach: ## charge commandes/paiements dans CockroachDB + vérifications SQL
	$(PY) -m src.stockage.charger_cockroach
	docker compose exec -T roach1 ./cockroach sql --insecure --host=roach1:26257 < sql/cockroach/02_verifications.sql || true
transaction: ## démo d'atomicité CockroachDB
	$(PY) -m src.stockage.transaction_demo
cassandra: ## charge les interactions dans Cassandra + requêtes CQL
	$(PY) -m src.stockage.charger_cassandra
	docker compose exec -T cassandra1 cqlsh < cql/02_verifications.cql
panne-cockroach: ## protocole de panne CockroachDB (150 s)
	./scripts/panne_cockroach.sh

topics: ## crée les topics clicks / orders / payments
	$(PY) -m src.streaming.creer_topics
streaming: ## lance le job Structured Streaming (Ctrl+C pour arrêter)
	$(PY) -m src.streaming.job_streaming --essai demo
producteur: ## publie 100 événements/s pendant 120 s
	$(PY) generer_donnees_projet.py --flux --cible kafka --debit 100 --duree 120 --echelle $(ECHELLE)
verifier: ## bilan pertes / doublons / latence de l'essai demo
	$(PY) -m src.streaming.verifier --essai demo $(FILTRE)
bench-streaming: ## débits 100/500/1000, pic, tardifs, doublons (~30 min)
	./scripts/bench_streaming.sh
panne-streaming: ## kill -9 du job puis reprise sur checkpoints
	./scripts/panne_streaming.sh

features: ## calcule les features avec Spark (bonus)
	$(PY) -m src.features.construire_features $(FILTRE)
feast: ## feast apply + récupération historique + contrôle
	cd features/feature_repo && ../../.venv-feast/bin/feast apply
	.venv-feast/bin/python features/recuperation_historique.py

figures: ## graphiques et tableaux de résultats pour le rapport
	$(PY) scripts/generer_figures.py

image: ## construit l'image Spark (Compose et Kubernetes)
	docker build -f docker/spark.Dockerfile -t ecommerce-spark:4.0.1 .
k8s-apply: ## namespace, RBAC, PVC, job de génération
	kubectl apply -f k8s/00-namespace-rbac.yaml -f k8s/01-stockage.yaml
k8s-gold: ## bronze, silver, gold sur Kubernetes
	./k8s/spark-submit.sh bronze && ./k8s/spark-submit.sh silver && ./k8s/spark-submit.sh gold

arreter: ## arrête tous les conteneurs du projet
	docker compose --profile kafka --profile cockroach --profile cassandra --profile cassandra-cluster down
nettoyer: ## supprime données générées, lakehouse et checkpoints (pas les résultats)
	rm -rf donnees_brutes donnees_e* donnees_equilibre_* donnees_desequilibre_* lakehouse lakehouse_* checkpoints features/donnees
