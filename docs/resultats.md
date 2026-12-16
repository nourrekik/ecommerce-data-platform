# Résultats mesurés

Fichier généré par `scripts/generer_figures.py` à partir de `resultats/*.json` : ne pas éditer à la main.

**Machine** : Apple M1, 8 cœurs logiques, 8.0 Go de RAM, macOS-26.5.1-arm64-arm-64bit-Mach-O, Python 3.13.3, Spark 4.0.1 en `local[*]`.

## Qualité des données (Silver)

Source : `resultats/silver_20261215_144616.json`

| Table | Bronze | Doublons retirés / injectés | Quarantaine / invalides injectés | Silver | Motifs |
|---|---:|---:|---:|---:|---|
| interactions | 2525000 | 25000 / 25000 | 12500 / 12500 | 2487500 | date_invalide: 3122, produit_inconnu: 3089, type_inconnu: 3204, user_id_nul: 3085 |
| commandes | 252500 | 2500 / 2500 | 1250 / 1250 | 248750 | montant_invalide: 648, user_id_nul: 602 |
| paiements | 252500 | 2500 / 2500 | 1250 / 1250 | 248750 | montant_invalide: 604, second_paiement_commande: 645, commande_inconnue: 646 |
| clients |  |  /  | 0 /  | 50000 |  |
| produits |  |  /  | 0 /  | 5000 |  |
| lignes_commande |  |  /  | 0 /  | 436945 |  |

Événements tardifs (> 2 min entre event_ts et ingestion_ts) : 50108 observés en Silver pour 50372 injectés (la différence correspond aux lignes tardives également invalides, donc en quarantaine).

## Indicateurs Gold

Source : `resultats/gold_20261215_142956.json` (durée 45.048 s)

- Commandes valides : **49750**, payées (commande `payee` et paiement `valide`) : **42615**
- Chiffre d'affaires des commandes payées : **6,642,661.26 €**

| Produit | Catégorie | Vues | Quantité vendue | CA produit |
|---|---|---:|---:|---:|
| P00750 | livres | 10204 | 3174 | 76207.74 |
| P00347 | jouets | 6671 | 2149 | 106590.4 |
| P00784 | mode | 5240 | 1626 | 93966.54 |
| P00375 | maison | 4521 | 1392 | 178649.28 |
| P00813 | jouets | 3882 | 1093 | 30811.67 |

## Versioning Delta

Source : `resultats/versioning_20261215_143037.json`

| Étape | Version | CA payé |
|---|---:|---:|
| état initial | 3 | 6642661.26 |
| UPDATE de 100 commandes | 4 | 6627683.17 |
| lecture `versionAsOf=3` | 3 | 6642661.26 |
| lecture `timestampAsOf` | 3 | 6642661.26 |
| RESTORE | 5 | 6642661.26 |

Empreinte (nombre de lignes, somme des hash) identique entre v3 et v5 : **True**

## Benchmark des jointures Spark

Source : `resultats/bench_jointures_20261215_143155.json` ; 1 répétitions ; interactions Silver : 497500 lignes x produits ; plans dans `resultats/plans/`.

| Variante | Durées (s) | Médiane (s) | Shuffle écrit (Mio) | Tâches | Tâche max / médiane | Jointure | Résultat identique |
|---|---|---:|---:|---:|---:|---|---|
| reference_sort_merge | 1.865 | 1.86 | 3.18 | 171 | 1.9 | SortMergeJoin | référence |
| optimisee_broadcast | 1.045 | 1.04 | 0.07 | 155 | 1.3 | BroadcastHashJoin | True |
| aqe_auto | 0.935 | 0.94 | 0.07 | 140 | 1.2 | BroadcastHashJoin + AQE | True |

![jointures](figures/jointures.png)

## Skew

### desequilibre_e0.5_v1_sans_user_id

Source : `resultats/bench_skew_v1_desequilibre_e0.5_20261215_144748.json` ; top produits : P00042 40.0%, P00999 0.8%, P03678 0.5%

| Variante | Durées (s) | Médiane (s) | Shuffle écrit (Mio) | Tâches | Tâche max / médiane | Jointure | Résultat identique |
|---|---|---:|---:|---:|---:|---|---|
| desequilibre_e0.5_sort_merge_sans_aqe | 3.015, 3.145, 2.47 | 3.02 | 12.49 | 171 | 3.1 | SortMergeJoin | référence |
| desequilibre_e0.5_aqe_skew_join | 3.662, 3.437, 3.139 | 3.44 | 12.49 | 171 | 3.6 | SortMergeJoin + AQE | True |
| desequilibre_e0.5_salage_16 | 3.042, 3.281, 3.103 | 3.10 | 23.06 | 171 | 1.6 | SortMergeJoin | True |
| desequilibre_e0.5_broadcast | 1.422, 1.562, 1.509 | 1.51 | 0.07 | 155 | 1.5 | BroadcastHashJoin | True |

### equilibre_e0.5_v1_sans_user_id

Source : `resultats/bench_skew_v1_equilibre_e0.5_20261215_144314.json` ; top produits : P00999 1.4%, P03678 0.9%, P03939 0.7%

| Variante | Durées (s) | Médiane (s) | Shuffle écrit (Mio) | Tâches | Tâche max / médiane | Jointure | Résultat identique |
|---|---|---:|---:|---:|---:|---|---|
| equilibre_e0.5_sort_merge_sans_aqe | 3.994, 3.09, 2.847 | 3.09 | 17.09 | 171 | 1.5 | SortMergeJoin | référence |
| equilibre_e0.5_aqe_skew_join | 2.761, 3.154, 2.285 | 2.76 | 17.09 | 171 | 1.5 | SortMergeJoin + AQE | True |
| equilibre_e0.5_salage_16 | 2.491, 2.294, 2.359 | 2.36 | 28.76 | 171 | 1.2 | SortMergeJoin | True |
| equilibre_e0.5_broadcast | 1.227, 1.665, 1.445 | 1.45 | 0.07 | 155 | 1.5 | BroadcastHashJoin | True |

![skew](figures/skew_taches.png)

## Scalabilité batch

Non mesuré.

## Streaming

Latence = commit Delta du micro-batch moins `ts_envoi` du producteur (médiane des p50 / p95 par micro-batch).

| Essai | Messages clicks | Débit traité Bronze (msg/s) | Latence Bronze p50 / p95 (s) | Latence fenêtre 1 min p50 (s) | Retard max (msg) | Écartés par watermark | Doublons publiés | Doublons Silver | Pertes Silver | Écart fenêtres |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|---:|
| test_fumee | 6172 | 104.4 | 29.408 / 38.63 | 49.068 | 0 | 135 | 172 | 0 | 0 | 130 |

## Résilience

Non mesuré (`make panne-cockroach`, `make panne-streaming`).

## Chargement CockroachDB

Non mesuré.

## Transaction CockroachDB

Non mesuré.

## Chargement Cassandra

Non mesuré.

## Features Spark

Non mesuré.

## Feast : récupération historique

Non mesuré.
