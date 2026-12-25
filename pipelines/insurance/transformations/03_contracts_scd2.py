# Contrats en SCD Type 2 avec AUTO CDC (anciennement APPLY CHANGES).
# Aucun MERGE à écrire : on déclare la clé, l'ordre (sequence_by) et la règle de suppression.
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.temporary_view(comment="Flux CDC des contrats, typé")
def contracts_cdc():
    return (
        spark.readStream.table("contracts_bronze")
        .select(
            "contract_id",
            "customer_id",
            "broker_id",
            "product",
            F.col("premium").cast("decimal(12,2)").alias("premium"),
            F.to_date("start_date").alias("start_date"),
            "status",
            "op",
            F.to_timestamp("updated_at").alias("updated_at"),
        )
    )


dp.create_streaming_table(
    name="contracts_scd2",
    comment="Historique complet des contrats : une ligne par version, avec __START_AT et __END_AT",
)

dp.create_auto_cdc_flow(
    target="contracts_scd2",
    source="contracts_cdc",
    keys=["contract_id"],                      # identifie un contrat
    sequence_by=F.col("updated_at"),           # l'ordre des événements, même s'ils arrivent dans le désordre
    apply_as_deletes=F.expr("op = 'DELETE'"),  # une résiliation ferme la dernière version
    except_column_list=["op"],                 # colonne technique, pas gardée dans la cible
    stored_as_scd_type=2,                      # garder l'historique (1 = seulement le dernier état)
)
