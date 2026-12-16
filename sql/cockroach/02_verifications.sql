-- Requêtes de vérification après chargement (mission 2)
-- cockroach sql --insecure --host=localhost:26257 -d ecommerce < sql/cockroach/02_verifications.sql
USE ecommerce;

-- 1. Volumes chargés
SELECT 'clients' AS t, count(*) FROM clients UNION ALL
SELECT 'produits', count(*) FROM produits UNION ALL
SELECT 'commandes', count(*) FROM commandes UNION ALL
SELECT 'lignes_commande', count(*) FROM lignes_commande UNION ALL
SELECT 'paiements', count(*) FROM paiements;

-- 2. Cohérence montant commande = somme des lignes (attendu : 0 écart)
SELECT count(*) AS commandes_incoherentes
FROM commandes c
JOIN (SELECT order_id, sum(quantite * prix_unitaire) AS total FROM lignes_commande GROUP BY order_id) l
  USING (order_id)
WHERE abs(c.montant - l.total) > 0.01;

-- 3. Paiement = montant de la commande, et un seul paiement par commande
SELECT count(*) AS paiements_montant_different
FROM paiements p JOIN commandes c USING (order_id)
WHERE p.montant <> c.montant;
SELECT order_id, count(*) FROM paiements GROUP BY order_id HAVING count(*) > 1 LIMIT 5;

-- 4. Commandes sans paiement (celles dont le paiement était invalide dans les données brutes)
SELECT count(*) AS commandes_sans_paiement
FROM commandes c LEFT JOIN paiements p USING (order_id) WHERE p.order_id IS NULL;

-- 5. Indicateur métier : chiffre d'affaires des commandes payées (paiement validé)
SELECT count(*) AS commandes_payees, sum(p.montant) AS ca_paye
FROM commandes c JOIN paiements p USING (order_id)
WHERE c.statut = 'payee' AND p.statut = 'valide';

-- 6. Historique d'un client (utilise l'index commandes_par_client)
EXPLAIN SELECT order_id, date_commande, montant FROM commandes
WHERE user_id = 'U000042' ORDER BY date_commande DESC LIMIT 10;

-- 7. Topologie : réplicas et leaseholders des ranges de la table commandes
SELECT range_id, replicas, lease_holder FROM [SHOW RANGES FROM TABLE commandes WITH DETAILS] LIMIT 10;
SELECT node_id, address, is_live FROM crdb_internal.gossip_liveness l
JOIN crdb_internal.gossip_nodes n USING (node_id) ORDER BY node_id;

-- 8. Les contraintes refusent les données invalides (chaque instruction doit échouer)
INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles)
VALUES ('OTEST01', 'U_INCONNU', 10, 'payee', now(), 1);          -- clé étrangère
INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles)
VALUES ('OTEST02', 'U000001', -5, 'payee', now(), 1);            -- CHECK montant >= 0
