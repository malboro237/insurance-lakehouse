# Silver claims en deux temps :
#  1. streaming table : typage et dédoublonnage, un travail fait une seule fois par ligne
#  2. materialized views : contrôle qualité, dont la réponse peut changer quand un contrat arrive en retard
from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Les règles de qualité : une ligne valide doit toutes les respecter
RULES = {
    "valid_contract_id": "contract_id IS NOT NULL",
    "known_contract": "contract_exists",
    "positive_amount": "amount IS NOT NULL AND amount > 0",
    "valid_event_time": "event_time IS NOT NULL",
}
# Une ligne invalide = au moins une règle violée
QUARANTINE_RULE = "NOT ({})".format(" AND ".join(RULES.values()))


@dp.table(name="claims_clean", comment="Sinistres typés et dédoublonnés, avant contrôle qualité")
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


@dp.temporary_view(comment="Sinistres avec l'information : le contrat existe-t-il aujourd'hui ?")
def claims_checked():
    # Un contrat a plusieurs versions en SCD2 : distinct() évite de multiplier les sinistres dans la jointure
    known_contracts = (
        spark.read.table("contracts_scd2")
        .select("contract_id")
        .distinct()
        .withColumn("contract_exists", F.lit(True))
    )
    return (
        spark.read.table("claims_clean")
        .join(known_contracts, "contract_id", "left")
        .withColumn("contract_exists", F.coalesce("contract_exists", F.lit(False)))
    )


@dp.materialized_view(name="claims_valid", comment="Sinistres valides, dédoublonnés")
@dp.expect_all_or_drop(RULES)  # les lignes qui violent une règle sont retirées, et comptées dans l'event log
def claims_valid():
    return spark.read.table("claims_checked")


@dp.materialized_view(name="claims_rejected", comment="Sinistres rejetés par les règles de qualité, à l'état actuel")
def claims_rejected():
    return spark.read.table("claims_checked").filter(QUARANTINE_RULE)
