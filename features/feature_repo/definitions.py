"""Définitions Feast : entités, sources et Feature Views (mission 6).

TTL d'un jour : les instantanés sont quotidiens (J 23:59:59). Pour un horodatage t, Feast prend
le dernier instantané <= t, et refuse un instantané de plus de 24 h : une valeur ne peut être ni
future (jointure point-in-time) ni périmée de plus d'un jour.
"""
from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureView, Field, FileSource, ValueType
from feast.types import Float64, Int64

DONNEES = Path(__file__).resolve().parents[1] / "donnees"

client = Entity(name="client", join_keys=["user_id"], value_type=ValueType.STRING,
                description="Client du site (user_id du générateur)")
produit = Entity(name="produit", join_keys=["product_id"], value_type=ValueType.STRING,
                 description="Produit du catalogue")

source_client = FileSource(name="features_client_source", path=str(DONNEES / "client"),
                           timestamp_field="event_timestamp", created_timestamp_column="created")
source_produit = FileSource(name="features_produit_source", path=str(DONNEES / "produit"),
                            timestamp_field="event_timestamp", created_timestamp_column="created")

features_client = FeatureView(
    name="features_client", entities=[client], ttl=timedelta(days=1), source=source_client, online=True,
    schema=[Field(name="user_clicks_24h", dtype=Int64),
            Field(name="user_orders_7d", dtype=Int64),
            Field(name="user_total_spend_30d", dtype=Float64),
            Field(name="user_avg_order_30d", dtype=Float64)],
    tags={"equipe": "data", "calcul": "spark", "frequence": "quotidienne"})

features_produit = FeatureView(
    name="features_produit", entities=[produit], ttl=timedelta(days=1), source=source_produit, online=True,
    schema=[Field(name="product_popularity_24h", dtype=Int64)],
    tags={"equipe": "data", "calcul": "spark", "frequence": "quotidienne"})
