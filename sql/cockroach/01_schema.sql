-- Schéma transactionnel CockroachDB : commandes et paiements (mission 2)
-- Exécution : cockroach sql --insecure --host=localhost:26257 < sql/cockroach/01_schema.sql
--
-- Choix :
--  * intégrité déclarée dans la base (clés étrangères, CHECK, UNIQUE) : une commande sans client,
--    un montant négatif ou un second paiement pour la même commande sont refusés à l'écriture ;
--  * paiements.order_id UNIQUE : « exactement un paiement par commande » est garanti par la base,
--    pas seulement par le code ;
--  * les identifiants O0000001, O0000002… sont croissants : en clé primaire simple, toutes les
--    insertions tomberaient dans la dernière range (point chaud d'écriture sur un seul leaseholder).
--    Les clés primaires des commandes et paiements sont donc « hash-sharded » (USING HASH) :
--    les insertions sont réparties sur 8 ranges ;
--  * replication factor 3 (défaut de CockroachDB) : chaque range a 3 réplicas, un groupe Raft
--    par range, écriture validée quand 2 réplicas sur 3 l'ont acquittée.

CREATE DATABASE IF NOT EXISTS ecommerce;
USE ecommerce;

ALTER DATABASE ecommerce CONFIGURE ZONE USING num_replicas = 3;

CREATE TABLE IF NOT EXISTS clients (
    user_id          STRING PRIMARY KEY,
    date_inscription DATE   NOT NULL,
    ville            STRING NOT NULL,
    segment          STRING NOT NULL CHECK (segment IN ('standard', 'premium'))
);

CREATE TABLE IF NOT EXISTS produits (
    product_id STRING PRIMARY KEY,
    categorie  STRING        NOT NULL,
    prix       DECIMAL(10,2) NOT NULL CHECK (prix > 0),
    stock      INT8          NOT NULL DEFAULT 100000 CHECK (stock >= 0)
);

CREATE TABLE IF NOT EXISTS commandes (
    order_id      STRING        NOT NULL,
    user_id       STRING        NOT NULL REFERENCES clients (user_id),
    montant       DECIMAL(12,2) NOT NULL CHECK (montant >= 0),
    statut        STRING        NOT NULL CHECK (statut IN ('payee', 'en_attente', 'annulee', 'remboursee')),
    date_commande TIMESTAMP     NOT NULL,
    nb_articles   INT4          NOT NULL CHECK (nb_articles > 0),
    CONSTRAINT commandes_pk PRIMARY KEY (order_id) USING HASH WITH (bucket_count = 8),
    INDEX commandes_par_client (user_id, date_commande DESC)
);

CREATE TABLE IF NOT EXISTS lignes_commande (
    order_id      STRING        NOT NULL REFERENCES commandes (order_id) ON DELETE CASCADE,
    num_ligne     INT4          NOT NULL,
    product_id    STRING        NOT NULL REFERENCES produits (product_id),
    quantite      INT4          NOT NULL CHECK (quantite > 0),
    prix_unitaire DECIMAL(10,2) NOT NULL CHECK (prix_unitaire > 0),
    PRIMARY KEY (order_id, num_ligne)
);

CREATE TABLE IF NOT EXISTS paiements (
    payment_id    STRING        NOT NULL,
    order_id      STRING        NOT NULL UNIQUE REFERENCES commandes (order_id),
    montant       DECIMAL(12,2) NOT NULL CHECK (montant >= 0),
    statut        STRING        NOT NULL CHECK (statut IN ('valide', 'rembourse', 'echoue', 'en_cours')),
    moyen         STRING        NOT NULL CHECK (moyen IN ('carte', 'paypal', 'virement')),
    date_paiement TIMESTAMP     NOT NULL,
    CONSTRAINT paiements_pk PRIMARY KEY (payment_id) USING HASH WITH (bucket_count = 8)
);
