"""Transaction métier « passer une commande » et démonstration de son atomicité (mission 2).

Une commande touche 4 tables : commandes, lignes_commande, produits (décrément du stock) et
paiements. Elles sont modifiées dans UNE transaction SERIALIZABLE (niveau par défaut de
CockroachDB) : soit tout est écrit, soit rien.

Démonstrations :
  A. succès : la commande, ses lignes, le paiement et le nouveau stock sont visibles ensemble ;
  B. échec en cours de route : la seconde ligne demande plus que le stock -> CHECK (stock >= 0)
     viole -> toute la transaction est annulée : aucune commande, aucune ligne, stock inchangé ;
  C. ROLLBACK explicite (paiement refusé par la banque) : même résultat ;
  D. conflit concurrent : deux transactions décrémentent le même stock ; CockroachDB en fait
     échouer une (SQLSTATE 40001) ; la boucle de reprise côté client la rejoue.

Usage : python -m src.stockage.transaction_demo
"""
import threading
import time
import uuid

import psycopg

from src.commun import enregistrer
from src.stockage.charger_cockroach import DSN


class PaiementRefuse(Exception):
    pass


def passer_commande(conn, user_id, lignes, moyen="carte", refuser_paiement=False, pause=0.0):
    """lignes : [(product_id, quantite)]. Rejoue la transaction en cas d'erreur 40001."""
    oid = "OT" + uuid.uuid4().hex[:10].upper()
    for essai in range(1, 6):
        try:
            with conn.transaction():
                prix = {}
                for pid, q in lignes:
                    r = conn.execute("UPDATE produits SET stock = stock - %s WHERE product_id = %s RETURNING prix",
                                     (q, pid)).fetchone()
                    if r is None:
                        raise ValueError(f"produit inconnu {pid}")
                    prix[pid] = r[0]
                    if pause:
                        time.sleep(pause)            # élargit la fenêtre de conflit (démo D)
                montant = sum(prix[p] * q for p, q in lignes)
                conn.execute("INSERT INTO commandes (order_id, user_id, montant, statut, date_commande, nb_articles) "
                             "VALUES (%s, %s, %s, 'payee', now(), %s)", (oid, user_id, montant, len(lignes)))
                for i, (pid, q) in enumerate(lignes, 1):
                    conn.execute("INSERT INTO lignes_commande VALUES (%s, %s, %s, %s, %s)", (oid, i, pid, q, prix[pid]))
                if refuser_paiement:
                    raise PaiementRefuse("paiement refusé par la banque")   # -> ROLLBACK
                conn.execute("INSERT INTO paiements (payment_id, order_id, montant, statut, moyen, date_paiement) "
                             "VALUES (%s, %s, %s, 'valide', %s, now())", ("PAY" + oid, oid, montant, moyen))
            return oid, essai
        except psycopg.errors.SerializationFailure:
            time.sleep(0.05 * essai)
    raise RuntimeError("abandon après 5 essais")


def etat(conn, oid, pid):
    return {"commande": conn.execute("SELECT count(*) FROM commandes WHERE order_id=%s", (oid,)).fetchone()[0],
            "lignes": conn.execute("SELECT count(*) FROM lignes_commande WHERE order_id=%s", (oid,)).fetchone()[0],
            "paiement": conn.execute("SELECT count(*) FROM paiements WHERE order_id=%s", (oid,)).fetchone()[0],
            "stock": conn.execute("SELECT stock FROM produits WHERE product_id=%s", (pid,)).fetchone()[0]}


def main():
    res = {}
    with psycopg.connect(DSN, autocommit=True) as c:
        print("Isolation :", c.execute("SHOW transaction_isolation").fetchone()[0])
        u = c.execute("SELECT user_id FROM clients ORDER BY user_id LIMIT 1").fetchone()[0]
        p1, p2 = [r[0] for r in c.execute("SELECT product_id FROM produits ORDER BY product_id LIMIT 2")]
        c.execute("UPDATE produits SET stock = 10 WHERE product_id IN (%s, %s)", (p1, p2))

        # A. succès
        oid, _ = passer_commande(c, u, [(p1, 2), (p2, 1)])
        res["A_succes"] = etat(c, oid, p1)
        print("A succès         :", res["A_succes"])

        # B. échec au milieu : 2 unités de p1 décrémentées, puis p2 en rupture -> tout est annulé
        stock_avant = etat(c, "-", p1)["stock"]
        try:
            passer_commande(c, u, [(p1, 2), (p2, 999)])
        except psycopg.errors.CheckViolation as e:
            print("B erreur attendue:", e.diag.message_primary)
        b = c.execute("SELECT count(*) FROM commandes WHERE user_id=%s AND order_id LIKE 'OT%%'", (u,)).fetchone()[0]
        res["B_echec_contrainte"] = {"stock_p1_avant": stock_avant, "stock_p1_apres": etat(c, "-", p1)["stock"],
                                     "commandes_OT_du_client": b}
        print("B après rollback :", res["B_echec_contrainte"])

        # C. rollback explicite (exception métier)
        try:
            passer_commande(c, u, [(p1, 1)], refuser_paiement=True)
        except PaiementRefuse as e:
            print("C erreur attendue:", e)
        res["C_rollback_explicite"] = {"stock_p1": etat(c, "-", p1)["stock"],
                                       "commandes_OT_du_client": c.execute(
                                           "SELECT count(*) FROM commandes WHERE user_id=%s AND order_id LIKE 'OT%%'",
                                           (u,)).fetchone()[0]}
        print("C après rollback :", res["C_rollback_explicite"])

    # D. deux transactions concurrentes sur le même stock
    essais = {}

    def client(nom):
        with psycopg.connect(DSN, autocommit=True) as cx:
            essais[nom] = passer_commande(cx, u, [(p1, 1)], pause=0.5)[1]
    th = [threading.Thread(target=client, args=(n,)) for n in ("t1", "t2")]
    [t.start() for t in th]
    [t.join() for t in th]
    with psycopg.connect(DSN, autocommit=True) as c:
        res["D_concurrence"] = {"essais_par_transaction": essais, "stock_p1_final": etat(c, "-", p1)["stock"]}
    print("D concurrence    :", res["D_concurrence"])
    enregistrer("transaction_cockroach", res)


if __name__ == "__main__":
    main()
