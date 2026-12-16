-- Modèle Cassandra des interactions (mission 2) : une table par requête.
-- cqlsh -f cql/01_schema.cql   (ou docker compose exec cassandra1 cqlsh -f /dev/stdin < cql/01_schema.cql)
--
-- Facteur de réplication : 1 en mono-nœud (profil cassandra). Pour le profil cassandra-cluster,
-- passer à {'dc1': 3} : ALTER KEYSPACE ecommerce WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};
-- puis nodetool repair. Lecture/écriture en LOCAL_QUORUM (2/3) => lecture de sa propre écriture.

CREATE KEYSPACE IF NOT EXISTS ecommerce
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1};

USE ecommerce;

-- Q1 « historique d'un client » : derniers événements d'un user_id.
-- Partition (user_id, mois) : borne la taille de partition des clients très actifs (loi gamma du
-- générateur) ; un mois d'activité = une partition. Tri du plus récent au plus ancien.
CREATE TABLE IF NOT EXISTS interactions_par_client (
    user_id    text,
    mois       text,          -- 'AAAA-MM'
    event_ts   timestamp,
    event_id   text,
    product_id text,
    session_id text,
    event_type text,
    order_id   text,
    PRIMARY KEY ((user_id, mois), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);

-- Q2 « interactions d'un produit sur une période » (jour).
-- RISQUE DE HOT SPOT : avec le scénario skew, 40 % des écritures visent P00042 ; une partition
-- (product_id, jour) unique concentrerait ce trafic sur les mêmes réplicas et dépasserait la taille
-- de partition recommandée (~100 Mo). Correction : un « bucket » de 0 à 7 (hash de event_id)
-- répartit la clé chaude sur 8 partitions ; la lecture d'un jour interroge les 8 buckets.
CREATE TABLE IF NOT EXISTS interactions_par_produit_jour (
    product_id text,
    jour       date,
    bucket     tinyint,
    event_ts   timestamp,
    event_id   text,
    user_id    text,
    event_type text,
    PRIMARY KEY ((product_id, jour, bucket), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);

-- Q3 « toutes les interactions d'une période » (heure).
-- RISQUE DE HOT SPOT temporel : à un instant donné, toutes les écritures visent l'heure courante.
-- Même correction par bucket (16 ici, car toutes les clés produits passent par cette table).
CREATE TABLE IF NOT EXISTS interactions_par_heure (
    jour       date,
    heure      tinyint,
    bucket     tinyint,
    event_ts   timestamp,
    event_id   text,
    user_id    text,
    product_id text,
    event_type text,
    PRIMARY KEY ((jour, heure, bucket), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts ASC, event_id ASC);

-- Compteurs de popularité (type counter : incrément sans lecture préalable, commutatif).
-- Attention : un counter n'est PAS idempotent ; un rejeu compte deux fois. Il est alimenté
-- par le chargeur seulement pour la démonstration, les chiffres de référence viennent de Gold.
CREATE TABLE IF NOT EXISTS compteurs_produit_jour (
    product_id text,
    jour       date,
    event_type text,
    n          counter,
    PRIMARY KEY ((product_id, jour), event_type)
);
