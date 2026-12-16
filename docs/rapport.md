---
title: "Real-Time E-Commerce Data Platform — rapport technique"
subtitle: "Projet final, Données distribuées, M2 2026-2027"
lang: fr
---

<!-- Export PDF : pandoc docs/rapport.md docs/resultats.md -o rapport.pdf --toc -V geometry:margin=2cm
     (ou toute conversion Markdown -> PDF). Les chiffres cités ici sont ceux de docs/resultats.md,
     lui-même généré depuis resultats/*.json par scripts/generer_figures.py. -->

# 1. Objectif et périmètre

La plateforme collecte les clics, les commandes et les paiements d'un site marchand fictif. Elle les
stocke dans deux bases distribuées aux compromis opposés, les transforme en batch et en continu dans
un lakehouse versionné (Bronze, Silver, Gold), et produit des indicateurs métier ainsi que des features
temporellement cohérentes pour un futur modèle de recommandation.

Toutes les mesures ont été obtenues sur un Apple M1 (8 cœurs, 8 Go de RAM), avec Spark 4.0.1 en
`local[*]`, Delta Lake 4.0.0 et la graine 42. Les volumes utilisés (échelles 0.1 et 0.5 du générateur)
sont indiqués avec chaque résultat. **Aucun chiffre n'a été saisi à la main** : chaque tableau renvoie
au fichier JSON qui l'a produit.

# 2. Architecture

Voir `docs/architecture.md` : diagramme annoté, justification de Cassandra, CockroachDB, Kafka et Spark
Structured Streaming, réplication, partitionnement, compromis CAP, consensus et points de défaillance.

Le choix structurant consiste à **séparer les données selon leur tolérance à l'incohérence** :

- les clics (beaucoup d'écritures, perte isolée tolérable) vont dans Cassandra, qui est AP avec une
  cohérence réglable par requête ;
- l'argent (commandes, paiements) va dans CockroachDB, qui est CP : Raft par range, isolation
  SERIALIZABLE et contraintes d'intégrité ;
- Kafka découple production et traitement, et rend le flux rejouable ;
- un seul moteur, Spark, sert au batch et au streaming, avec les mêmes règles de qualité dans les deux
  chemins. On peut ainsi recalculer en batch ce que le streaming a produit et mesurer l'écart.

# 3. Stockage distribué (mission 2)

## 3.1 Cassandra : une table par requête
| Requête | Table | Clé de partition | Clustering |
|---|---|---|---|
| historique d'un client | `interactions_par_client` | `(user_id, mois)` | `event_ts DESC, event_id` |
| interactions d'un produit un jour donné | `interactions_par_produit_jour` | `(product_id, jour, bucket 0-7)` | `event_ts DESC, event_id` |
| interactions d'une heure | `interactions_par_heure` | `(jour, heure, bucket 0-15)` | `event_ts, event_id` |
| popularité | `compteurs_produit_jour` (counter) | `(product_id, jour)` | `event_type` |

**Points chauds identifiés.**

- Le produit chaud du scénario skew (P00042, 40 % des interactions) produirait une partition
  `(product_id, jour)` unique, recevant 40 % des écritures sur les mêmes réplicas.
- L'heure courante concentre toutes les écritures de la table par heure.

Correction : un bucket calculé par hachage de `event_id` répartit chaque clé chaude sur 8 (ou 16)
partitions. En contrepartie, une lecture doit interroger tous les buckets (`IN (0..7)`).
L'ajout de `mois` dans la clé de la table client borne la taille des partitions des clients très actifs.

## 3.2 CockroachDB : intégrité et transaction
- Clés étrangères, `CHECK` (montants positifs, statuts énumérés, stock positif ou nul) et
  `UNIQUE (paiements.order_id)` : la règle « un paiement par commande » est garantie par la base.
- Les identifiants croissants (`O0000001`…) en clé primaire créeraient un point chaud d'écriture sur la
  dernière range. Les clés primaires des commandes et des paiements sont donc **hash-sharded** (8 buckets).
- Transaction métier `passer_commande` : décrément du stock, puis commande, lignes et paiement, dans une
  seule transaction SERIALIZABLE, avec une boucle de reprise sur l'erreur 40001. Démonstration
  (`src/stockage/transaction_demo.py`) : succès ; échec au milieu (stock insuffisant sur la 2e ligne,
  après le décrément de la 1re), où rien ne subsiste ; ROLLBACK explicite (paiement refusé) ; deux
  transactions concurrentes sur le même stock.

Résultats : section « Chargement CockroachDB » et « Transaction CockroachDB » de `docs/resultats.md`.

# 4. Lakehouse (mission 3)

| Couche | Contenu | Partitionnement | Écriture |
|---|---|---|---|
| Bronze | texte brut + `_lot_id`, `_fichier_source`, `_ts_ingestion`, `_source` ; flux : topic, partition, offset, clé, valeur | `_jour_brut` (interactions), `topic` (flux) | append idempotent par lot / `txnVersion` |
| Silver | typé (`try_cast`), dédupliqué par identifiant, enrichi (catégorie, ville, segment, retard d'ingestion, tardif) | `jour` | overwrite par lot / MERGE (flux) |
| Quarantaine | lignes rejetées + tableau `_motifs_rejet` + `_ts_rejet` | — | overwrite |
| Gold | `dim_client`, `dim_produit`, `dim_date`, `fait_commandes`, `fait_lignes_commande`, `fait_sessions`, `kpi_ventes_jour`, `kpi_popularite_produit`, `agg_interactions_produit_jour`, fenêtres streaming, features | `jour` pour les faits | overwrite |

**Contrôle qualité vérifiable.** Le générateur annonce le nombre d'anomalies qu'il injecte (`_resume.json`).
Silver retrouve exactement ces nombres :
5 000 doublons d'interactions retirés pour 5 000 injectés, et 2 500 interactions en quarantaine pour
2 500 invalides injectées. Les nombres concordent aussi pour les commandes et les paiements (échelle 0.1,
voir la section « Qualité » de `docs/resultats.md`). Les règles sont donc ni trop laxistes, ni trop strictes.

**Versioning.** Une correction (UPDATE de 100 commandes passées en « remboursée ») crée une nouvelle
version. La version précédente se relit par numéro (`versionAsOf`) et par date (`timestampAsOf`), puis
`RESTORE` la rétablit. L'empreinte de la table restaurée (nombre de lignes et somme des hash) est
identique à l'originale.

# 5. Spark batch (mission 4)

Indicateurs produits : CA des commandes payées, nombre de commandes (total et payées) par jour, et
popularité des produits (vues, ajouts au panier, quantités vendues, CA, rangs). Pour éviter tout double
comptage d'un paiement réémis, trois protections se cumulent :

1. déduplication par `payment_id` ;
2. règle « un seul paiement retenu par commande » ;
3. calcul du CA sur `fait_commandes` (une ligne par commande), jamais sur une jointure lignes × paiements.

## 5.1 Plans d'exécution

Le plan formaté (`resultats/plans/*.txt`, `gold.py --explain`) fait apparaître :

- **transformations** : lecture Parquet avec filtres poussés (`PushedFilters: IsNotNull(product_id)`),
  projections, `HashAggregate` partiel puis final ;
- **actions** : écriture Delta, ou écriture `noop` dans les benchmarks ;
- **shuffles** : `Exchange hashpartitioning(product_id, 16)` des deux côtés d'un `SortMergeJoin`, puis un
  `Exchange` pour l'agrégat final ;
- avec un broadcast, le grand côté n'est plus échangé : il reste un `BroadcastExchange` du petit côté
  et l'`Exchange` de l'agrégat.

## 5.2 Optimisation de jointure, skew, scalabilité

<!-- ANALYSE_BATCH -->

# 6. Streaming (mission 5)

- Topics : `clicks` (6 partitions, clé `user_id`), `orders` et `payments` (3 partitions, clé `order_id`).
  Clé `product_id` rejetée pour `clicks` : en scénario skew, 40 % du trafic irait dans une seule partition.
- Temps événement (`event_ts`) avec un watermark de 2 minutes. Fenêtres fixes : clics par produit sur
  1 minute, montant des paiements validés sur 5 minutes. La déduplication se fait par
  `dropDuplicatesWithinWatermark(event_id | payment_id)` dans les fenêtres, et par MERGE insert-only
  (sans limite de temps) en Silver.
- Checkpoints par requête et écritures idempotentes (`txnAppId`, `txnVersion` = batch_id) : un
  micro-batch rejoué après un crash n'écrit rien deux fois.
- **Devenir des événements trop tardifs** : ils sont exclus des fenêtres (comptés par
  `numRowsDroppedByWatermark`), mais conservés en Bronze et en Silver. `verifier.py` recalcule les
  fenêtres exactes depuis Silver et mesure l'écart.
- **Garanties de bout en bout réellement obtenues** :
  - de Kafka à Delta : exactement une fois (offsets du checkpoint et commits idempotents) ;
  - du producteur à Kafka : au moins une fois (doublons volontaires) ;
  - en Silver, les doublons sont éliminés quel que soit leur retard ;
  - dans les fenêtres Gold, ils ne le sont que s'ils arrivent avant le watermark.

<!-- ANALYSE_STREAMING -->

# 7. Déploiement et résilience (mission 7)

- Docker Compose par profils (`kafka`, `cockroach`, `cassandra`, `cassandra-cluster`, `spark`). Sur 8 Go
  de RAM, on ne lance que ce qu'exige l'étape en cours.
- Kubernetes : namespace, RBAC du driver, quota, PVC et job de génération ; `spark-submit` en mode
  cluster (1 driver et 2 exécuteurs à 1 Gio). L'image Spark embarque les jars Delta et Kafka, ce qui
  évite tout téléchargement au démarrage des pods.
- Protocoles de panne (`scripts/panne_cockroach.sh`, `scripts/panne_streaming.sh`), avec une sonde ou un
  vérificateur qui chiffre les pertes et les doublons.

<!-- ANALYSE_RESILIENCE -->

# 8. Features pour l'IA (bonus)

Les instantanés quotidiens client × jour sont calculés en Spark et datés de J 23:59:59. Ils couvrent
`user_clicks_24h`, `user_orders_7d`, `user_total_spend_30d`, `user_avg_order_30d`, ainsi que
`product_popularity_24h` par produit. La grille est dense : un jour sans activité vaut 0, et non une
ancienne valeur.

Le piège de fuite traité est le suivant : une commande payée après minuit n'est comptée qu'au lendemain,
car le filtre porte sur `date_paiement`. Feast (FileSource Parquet, TTL d'un jour) fait la jointure
point-in-time. Un contrôle indépendant en pandas, à partir des CSV bruts, recalcule chaque valeur. On
mesure aussi combien de lignes auraient été fausses avec une jointure naïve « même jour ».

<!-- ANALYSE_FEAST -->

# 9. Analyse critique et limites

<!-- ANALYSE_LIMITES -->
