"""Création des topics Kafka (mission 5).

Clés de partitionnement (posées par le producteur, le partitionneur par défaut hache la clé) :
  clicks   : user_id  -> tous les clics d'un client dans la même partition, donc dans l'ordre
             (utile pour les sessions) ; 100 000 clients répartissent bien la charge, y compris
             dans le scénario skew, où la clé chaude est un PRODUIT et non un client.
             Clé product_id rejetée : 40 % du trafic irait dans une seule partition.
  orders   : order_id -> création et mises à jour d'une commande ordonnées ;
  payments : order_id -> paiement co-partitionné avec sa commande (jointure par partition possible).

Nombre de partitions : 6 pour clicks (le plus gros débit, permet 6 tâches de lecture parallèles),
3 pour orders et payments. Facteur de réplication 1 : un seul broker en local (limite documentée) ;
en production RF=3 et min.insync.replicas=2 avec acks=all (le générateur utilise déjà acks=all).

Usage : python -m src.streaming.creer_topics [--supprimer]
"""
import argparse
import time

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError, UnknownTopicOrPartitionError

from src.commun import KAFKA

TOPICS = {"clicks": 6, "orders": 3, "payments": 3}
RF = 1
CONFIG = {"retention.ms": str(7 * 24 * 3600 * 1000), "cleanup.policy": "delete"}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--supprimer", action="store_true", help="supprime puis recrée les topics (essai propre)")
    a = p.parse_args()
    admin = KafkaAdminClient(bootstrap_servers=KAFKA, client_id="creer_topics")
    if a.supprimer:
        try:
            admin.delete_topics(list(TOPICS))
            print("topics supprimés")
            time.sleep(3)
        except UnknownTopicOrPartitionError:
            pass
    for t, n in TOPICS.items():
        try:
            admin.create_topics([NewTopic(t, num_partitions=n, replication_factor=RF, topic_configs=CONFIG)])
            print(f"topic {t} créé : {n} partitions, RF={RF}")
        except TopicAlreadyExistsError:
            print(f"topic {t} existe déjà")
    for d in admin.describe_topics(list(TOPICS)):
        print(f"  {d['topic']}: {len(d['partitions'])} partitions")
    admin.close()


if __name__ == "__main__":
    main()
