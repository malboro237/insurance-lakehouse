# Silver claims déclaratif : typage, dédoublonnage, expectations et quarantaine.
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Les règles de qualité : une ligne valide doit toutes les respecter
RULES = {
    "valid_contract_id": "contract_id IS NOT NULL",
    "positive_amount": "amount > 0",
    "valid_event_time": "event_time IS NOT NULL",
}
# Une ligne invalide = au moins une règle violée
QUARANTINE_RULE = "NOT ({})".format(" AND ".join(RULES.values()))


@dp.temporary_view(comment="Sinistres typés et dédoublonnés, point de départ commun du silver et de la quarantaine")
def claims_clean():
    return (
        spark.readStream.table("claims_bronze")
        .select(
            "claim_id",
            "contract_id",
            F.to_date("claim_date").alias("claim_date"),
            F.to_timestamp("event_time").alias("event_time"),
            F.col("amount").cast("decimal(12,2)").alias("amount"),
            "status",
            "channel",
            "_ingested_at",
            "_source_file",
        )
        .withWatermark("event_time", "14 days")
        .dropDuplicatesWithinWatermark(["claim_id"])
    )


@dp.table(name="claims_silver", comment="Sinistres valides, dédoublonnés")
@dp.expect_all_or_drop(RULES)  # les lignes qui violent une règle sont retirées, et comptées dans l'event log
def claims_silver():
    return spark.readStream.table("claims_clean")


@dp.table(name="claims_quarantine", comment="Sinistres rejetés par les règles de qualité, gardés pour analyse")
def claims_quarantine():
    return (
        spark.readStream.table("claims_clean")
        .filter(QUARANTINE_RULE)
        .withColumn("_rejected_at", F.current_timestamp())
    )
