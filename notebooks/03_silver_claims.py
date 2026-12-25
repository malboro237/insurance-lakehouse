# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver claims : typer et dédoublonner en streaming
# MAGIC
# MAGIC `bronze.claims_raw` → `silver.claims`
# MAGIC
# MAGIC 1. **READ** : lecture en streaming de la table bronze (seules les nouvelles lignes sont lues, grâce au checkpoint).
# MAGIC 2. **TYPE** : `event_time` et `claim_date` passent de string à timestamp / date, `amount` en decimal.
# MAGIC 3. **DEDUP** : watermark de 14 jours sur `event_time` + `dropDuplicatesWithinWatermark` sur `claim_id`.
# MAGIC 4. **WRITE** : append dans `silver.claims`, trigger `availableNow`.
# MAGIC
# MAGIC Les lignes invalides (montant négatif, contrat inconnu) sont gardées ici : on les mettra en quarantaine avec des expectations à la session 4.

# COMMAND ----------

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0], "Catalog")
catalog = dbutils.widgets.get("catalog")

SOURCE_TABLE = f"{catalog}.bronze.claims_raw"
TARGET_TABLE = f"{catalog}.silver.claims"
CHECKPOINT = f"/Volumes/{catalog}/bronze/checkpoints/silver/claims"

# Retard maximal accepté : nos sinistres arrivent jusqu'à 10 jours après l'événement
WATERMARK_DELAY = "14 days"

# COMMAND ----------

from pyspark.sql import functions as F

# 1. READ : une table Delta peut être lue en streaming, comme une source de fichiers
claims_stream = spark.readStream.table(SOURCE_TABLE)

# 2. TYPE : le silver type proprement ce que le bronze a gardé brut
claims_typed = claims_stream.select(
    "claim_id",
    "contract_id",
    F.to_date("claim_date").alias("claim_date"),
    F.to_timestamp("event_time").alias("event_time"),
    F.col("amount").cast("decimal(12,2)").alias("amount"),
    "status",
    "channel",            # null pour les lots 1 et 2 (avant la schema evolution)
    "_ingested_at",
    "_source_file",
)

# 3. DEDUP : on garde en mémoire (state) les claim_id vus sur les 14 derniers jours d'event_time
claims_dedup = (
    claims_typed
    .withWatermark("event_time", WATERMARK_DELAY)
    .dropDuplicatesWithinWatermark(["claim_id"])
)

# COMMAND ----------

# 4. WRITE : append, car chaque sinistre unique n'est écrit qu'une fois
query = (
    claims_dedup.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(TARGET_TABLE)
)
query.awaitTermination()
print(f"{TARGET_TABLE} à jour")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vérifications

# COMMAND ----------

# Plus aucun doublon : chaque claim_id doit apparaître une seule fois
display(spark.sql(f"""
    SELECT
      (SELECT COUNT(*) FROM {SOURCE_TABLE})                   AS lignes_bronze,
      (SELECT COUNT(DISTINCT claim_id) FROM {SOURCE_TABLE})   AS claim_id_distincts_bronze,
      (SELECT COUNT(*) FROM {TARGET_TABLE})                   AS lignes_silver,
      (SELECT COUNT(*) FROM (SELECT claim_id FROM {TARGET_TABLE} GROUP BY claim_id HAVING COUNT(*) > 1)) AS doublons_silver
"""))
