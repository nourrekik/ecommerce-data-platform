# Architecture de la plateforme (mission 1)

## 1. Diagramme des composants et des flux

```mermaid
flowchart TB
  G["Générateur Python<br/>generer_donnees_projet.py<br/>graine 42"]
  subgraph OLTP["Bases opérationnelles"]
    CA[("Cassandra<br/>interactions<br/>1 nœud (3 en option), RF=1")]
    CR[("CockroachDB<br/>commandes, paiements<br/>3 nœuds, RF=3, Raft")]
  end
  subgraph ING["Ingestion"]
    K{{"Kafka KRaft, 1 broker<br/>clicks (6 part., clé user_id)<br/>orders / payments (3 part., clé order_id)"}}
    X["Exports batch<br/>CSV du générateur"]
  end
  subgraph LH["Lakehouse Delta Lake (fichiers locaux / PVC)"]
    B["Bronze<br/>texte brut + _lot_id, _fichier_source,<br/>_ts_ingestion ; flux : topic/partition/offset"]
    S["Silver<br/>typé, dédupliqué, enrichi<br/>+ quarantaine (motifs de rejet)"]
    Gd["Gold<br/>étoile : dim_client, dim_produit, dim_date,<br/>fait_commandes, fait_lignes, fait_sessions<br/>KPI + fenêtres streaming + features"]
  end
  SB["Spark batch<br/>bronze.py / silver.py / gold.py"]
  SS["Spark Structured Streaming<br/>job_streaming.py<br/>watermark, dédup, checkpoints"]
  BI["SQL Spark / tableaux<br/>KPI CA, commandes, popularité"]
  F["Feast (bonus)<br/>FileSource Parquet, PIT join"]

  G -->|"historique (CSV)"| X
  G -->|"chargeur Python"| CA
  G -->|"chargeur Python, contraintes"| CR
  G -->|"flux JSON, acks=all"| K
  X --> B
  K -->|"lecture directe<br/>(flèche pointillée du sujet)"| SS
  SS --> B
  B --> SB --> S
  SS --> S
  S --> SB --> Gd
  SS -->|"fenêtres 1 min / 5 min"| Gd
  Gd --> BI
  Gd --> F
```

Fichier PNG/PDF équivalent pour le rapport : `docs/figures/architecture.png` (export du bloc Mermaid ci-dessus,
par exemple `npx @mermaid-js/mermaid-cli -i docs/architecture.md -o docs/figures/architecture.png`).

### Sources, destinations et modes de rejeu

| Flux | Source | Destination | Rejeu |
|---|---|---|---|
| Historique | CSV du générateur (même contenu que celui chargé dans Cassandra/CockroachDB) | `bronze/<table>` (Delta) | relancer `bronze.py` ; un lot déjà présent est ignoré (`_lot_id`), `--forcer` le remplace (`replaceWhere`) |
| Temps réel | topics Kafka `clicks`, `orders`, `payments` | `bronze/flux_evenements`, `silver/flux_*`, `gold/flux_*` | offsets dans les checkpoints ; rétention Kafka 7 jours ; Bronze conserve les messages bruts pour un recalcul batch |
| Opérationnel | générateur | Cassandra (interactions), CockroachDB (commandes, paiements) | chargeurs idempotents (upsert Cassandra, `ON CONFLICT DO NOTHING`) |

Choix assumé : l'historique Bronze est lu depuis les **exports batch** (les CSV du générateur), pas
par CDC depuis les bases. Le sujet rend la CDC facultative ; un export par
`EXPORT INTO PARQUET` (CockroachDB) ou par le connecteur Spark-Cassandra est une extension possible.
Docker Compose et Kubernetes sont des **environnements d'exécution**, pas des étapes du pipeline.

## 2. Justification des choix technologiques

### Cassandra pour les clics et interactions
- **Charge** : écritures massives, append-only, sans transaction multi-lignes. Le chemin d'écriture de
  Cassandra (commitlog puis memtable, flush en SSTable) n'exige ni lecture préalable ni verrou.
- **Requêtes connues d'avance** (historique d'un client, interactions d'un produit sur un jour, d'une heure) :
  on peut écrire une table par requête (`cql/01_schema.cql`). Toute requête lit alors une seule
  partition, ou un petit nombre connu (les buckets).
- **Disponibilité** (AP, cohérence réglable) : on peut perdre un clic isolé, mais pas rester
  indisponible pendant un pic. Avec RF=3, `LOCAL_QUORUM` en écriture et en lecture donne
  R + W > RF : on relit ses propres écritures, et la plateforme tolère la perte d'un nœud.
- Écarté : CockroachDB pour les clics. Chaque écriture y passe par un consensus Raft, ce qui coûte trop
  cher pour des événements qui n'ont pas besoin d'atomicité.

### CockroachDB pour les commandes et paiements
- **Besoin transactionnel** : une commande écrit 4 tables (commande, lignes, stock, paiement) de façon
  atomique ; l'isolation `SERIALIZABLE` est le niveau par défaut. La transaction est démontrée par
  `src/stockage/transaction_demo.py` (succès, rollback sur contrainte, rollback explicite, conflit concurrent).
- **Intégrité** déclarée dans la base : clés étrangères, `CHECK`, `UNIQUE (order_id)` sur les paiements.
- **SQL distribué** : les données sont découpées en ranges d'environ 512 Mio, chacune répliquée 3 fois
  et gérée par son propre groupe Raft. On garde la tolérance aux pannes sans sharding manuel.
- Écarté : PostgreSQL mono-instance (pas de tolérance aux pannes sans réplication externe), ou Cassandra
  (pas de transactions multi-partitions ni d'intégrité référentielle ; les LWT sont limitées à une partition).

### Kafka pour l'ingestion
- Journal **durable et rejouable** : les offsets permettent de reprendre exactement là où le consommateur
  s'est arrêté. C'est ce qui rend la reprise du streaming possible.
- **Découplage** : le producteur n'attend pas le traitement, et Kafka absorbe les pics (scénario `pic`).
  Le retard accumulé est mesuré : offsets disponibles moins offsets lus.
- **Ordre par clé** : le partitionnement par `user_id` préserve l'ordre des clics d'un client, et le
  partitionnement par `order_id` celui des événements d'une commande. Voir `src/streaming/creer_topics.py`.

### Spark Structured Streaming plutôt que Flink
- Un seul moteur pour le batch et le streaming : la même API DataFrame et les mêmes règles qualité.
  Les fenêtres streaming peuvent être recalculées en batch depuis Silver (`verifier.py`).
- Intégration native de Delta Lake comme puits transactionnel. Combinée à
  `foreachBatch` + `txnAppId/txnVersion`, elle donne des écritures idempotentes.
- Temps événement, watermark, `dropDuplicatesWithinWatermark` (Spark 3.5+), état RocksDB, checkpoints.
- Limite reconnue : un modèle en micro-batch (déclencheur de 5 s) donne une latence de plusieurs secondes.
  Flink, qui traite événement par événement, descendrait sous la seconde. Le besoin (tableaux de bord à
  la minute) ne justifie pas un second moteur.

### Delta Lake plutôt qu'Iceberg
- Fonctionne avec `pip install delta-spark` sur des fichiers locaux, sans catalogue externe.
- Time travel (`versionAsOf`, `timestampAsOf`), `RESTORE`, `MERGE`, écritures idempotentes en streaming.
- Iceberg serait préférable avec plusieurs moteurs (Trino, Flink) partageant un catalogue (REST, Nessie).

## 3. Réplication, partitionnement, CAP et consensus

| Composant | Partitionnement | Réplication | Choix CAP sous partition réseau | Consensus |
|---|---|---|---|---|
| Cassandra | hachage Murmur3 de la clé de partition sur l'anneau de tokens (vnodes) | RF par keyspace (1 en local, 3 visé), réplicas choisis par `NetworkTopologyStrategy` | **AP** par défaut : avec `ONE`, un côté de la partition continue d'accepter les écritures. Avec `QUORUM`, le côté minoritaire refuse (comportement CP « à la demande »). Convergence par horodatage (dernière écriture gagnante), hinted handoff, read repair, `nodetool repair` | pas de consensus pour les écritures normales ; Paxos seulement pour les LWT (`IF NOT EXISTS`) |
| CockroachDB | plages de clés triées (ranges), découpage et rééquilibrage automatiques ; clés primaires hash-sharded pour éviter le point chaud des identifiants croissants | 3 réplicas par range (zone config `num_replicas = 3`), répartis sur 3 localités | **CP** : une range sans majorité (2/3) refuse lectures et écritures, et le client attend puis échoue. Démontré par `scripts/panne_cockroach.sh` | **Raft** par range : le leader (en général le leaseholder) valide une écriture une fois qu'elle est acquittée par une majorité ; nouvelle élection si le leader tombe |
| Kafka | partitions de topic ; partition choisie par hachage de la clé (murmur2) | RF=1 en local (un broker). En production : RF=3, `min.insync.replicas=2`, `acks=all` | `acks=all` + `min.insync.replicas` met Kafka du côté **CP** pour les écritures (refus si l'ISR est trop petit) ; `unclean.leader.election=false` évite de perdre des messages acquittés | **KRaft** (Raft) pour les métadonnées et l'élection des leaders de partition ; réplication des données par l'ISR |
| Spark | partitions de DataFrame ; shuffle par hachage (`spark.sql.shuffle.partitions`) | pas de réplication des données : on recalcule depuis la lignée (et depuis les checkpoints en streaming) | sans objet (moteur de calcul) | aucun ; le driver est un point unique |
| Delta Lake | partitions Hive (`jour`, `topic`) | celle du stockage sous-jacent (aucune en local, 3 copies sur S3/HDFS) | le journal `_delta_log` sérialise les commits : contrôle de concurrence optimiste, le second écrivain en conflit échoue | aucun ; atomicité du renommage/put-if-absent du stockage |

**Lecture du compromis CAP du projet** : les clics privilégient la disponibilité. Un clic perdu ou
dupliqué est toléré : la déduplication est faite plus loin, en Silver. L'argent (commandes, paiements)
privilégie la cohérence : mieux vaut refuser une commande pendant une panne que débiter deux fois.
La plateforme combine donc un stockage AP et un stockage CP, chacun là où son compromis est le bon.

## 4. Principaux points de défaillance

| Point | Effet | Mitigation dans le projet | Limite restante |
|---|---|---|---|
| Broker Kafka unique | plus d'ingestion temps réel ; le producteur met en mémoire puis échoue | rétention, rejeu depuis les offsets | **SPOF assumé en local** : il faudrait 3 brokers, RF=3 |
| Driver Spark streaming | traitement arrêté | checkpoints + reprise (testé par `scripts/panne_streaming.sh`) | reprise ≠ haute disponibilité : rien n'est traité pendant la panne |
| Nœud CockroachDB | 1/3 perdu : aucune indisponibilité attendue (quorum maintenu) ; 2/3 perdus : indisponible | RF=3, Raft | les 3 nœuds sont sur la même machine (même alimentation, même disque) |
| Nœud Cassandra | en mono-nœud : indisponible | profil `cassandra-cluster` + RF=3 | non démontré en local (manque de RAM) |
| Disque local du lakehouse | perte des tables Delta | données brutes regénérables (graine fixe), Bronze rejouable | aucune réplication ; il faudrait un stockage objet en production |
| Producteur (générateur) | goulot possible à fort débit (Python mono-thread) | message « retard » relevé dans les mesures | débit maximal limité par le producteur, pas forcément par Kafka |
| Clé chaude (P00042, heure courante) | partition et réplicas surchargés | buckets Cassandra, AQE skew join / salage Spark, clé `user_id` dans Kafka | une requête par produit doit lire tous les buckets |

## 5. Topologies réellement utilisées

| Composant | Topologie | Démontre la tolérance aux pannes ? |
|---|---|---|
| CockroachDB | 3 nœuds (conteneurs) sur 1 machine, RF=3 | oui, au niveau du processus (pas d'une machine ni d'un réseau réel) |
| Cassandra | 1 nœud (3 en option avec `--profile cassandra-cluster`) | non en mono-nœud |
| Kafka | 1 broker KRaft | non |
| Spark | `local[*]` (8 cœurs) ; manifests Kubernetes fournis | non (le driver est un point unique) |
