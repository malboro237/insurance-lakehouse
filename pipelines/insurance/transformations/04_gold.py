# Gold : les réponses métier, recalculées à partir du silver.
from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name="claims_by_product", comment="Nombre et montant des sinistres par produit")
def claims_by_product():
    # Une ligne par contrat, sinon un contrat à 3 versions compterait 3 fois ses sinistres
    products = spark.read.table("contracts_scd2").select("contract_id", "product").distinct()
    return (
        spark.read.table("claims_valid")
        .join(products, "contract_id")
        .groupBy("product")
        .agg(F.count("*").alias("nb_claims"), F.sum("amount").alias("total_amount"))
    )
