-- Requêtes de vérification Cassandra (mission 2)
-- cqlsh -f cql/02_verifications.cql
USE ecommerce;
CONSISTENCY ONE;   -- mono-nœud ; LOCAL_QUORUM avec le profil cassandra-cluster

-- Q1 : 10 derniers événements d'un client sur un mois (une seule partition lue)
SELECT event_ts, event_type, product_id, session_id FROM interactions_par_client
WHERE user_id = 'U000042' AND mois = '2026-11' LIMIT 10;

-- Q2 : interactions d'un produit un jour donné, entre 10 h et 12 h (8 buckets lus avec IN)
SELECT bucket, event_ts, event_type, user_id FROM interactions_par_produit_jour
WHERE product_id = 'P00042' AND jour = '2026-11-15' AND bucket IN (0,1,2,3,4,5,6,7)
  AND event_ts >= '2026-11-15 10:00:00+0000' AND event_ts < '2026-11-15 12:00:00+0000';

-- Q3 : volume d'une heure donnée (16 buckets)
SELECT count(*) FROM interactions_par_heure
WHERE jour = '2026-11-15' AND heure = 14 AND bucket IN (0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15);

-- Compteurs : vues / paniers / achats d'un produit un jour donné
SELECT event_type, n FROM compteurs_produit_jour WHERE product_id = 'P00042' AND jour = '2026-11-15';

-- Requête NON supportée par le modèle (pas de clé de partition) : refusée sans ALLOW FILTERING,
-- illustre la règle « une table par requête ».
-- SELECT * FROM interactions_par_client WHERE product_id = 'P00042';
