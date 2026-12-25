# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Silver customers : upsert CDC avec foreachBatch + MERGE
# MAGIC
# MAGIC `bronze.customers_raw` → `silver.customers` (une ligne par client, dans son **dernier état** = SCD Type 1)
# MAGIC
# MAGIC Le streaming sait ajouter des lignes (append), pas mettre à jour une ligne existante.
# MAGIC `foreachBatch` donne la main sur chaque micro-batch comme sur un DataFrame batch : on peut alors faire un `MERGE INTO`.
# MAGIC
# MAGIC 1. **READ** : lecture en streaming de `bronze.customers_raw`.
# MAGIC 2. **foreachBatch** : pour chaque micro-batch :
# MAGIC    - garder **la dernière version** de chaque client dans le batch (il peut y avoir un INSERT et un UPDATE du même client) ;
# MAGIC    - `MERGE` dans `silver.customers` : mise à jour si plus récent, insertion si nouveau, suppression si `op = DELETE`.
# MAGIC 3. **WRITE** : trigger `availableNow`, un checkpoint dédié.

# COMMAND ----------

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0], "Catalog")
catalog = dbutils.widgets.get("catalog")

SOURCE_TABLE = f"{catalog}.bronze.customers_raw"
TARGET_TABLE = f"{catalog}.silver.customers"
CHECKPOINT = f"/Volumes/{catalog}/bronze/checkpoints/silver/customers"

# COMMAND ----------

# La table cible est créée une fois, avec un schéma explicite (le silver a un contrat clair)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
      customer_id STRING NOT NULL,
      first_name  STRING,
      last_name   STRING,
      email       STRING,
      iban        STRING,
      country     STRING,
      birth_date  DATE,
      updated_at  TIMESTAMP,
      _ingested_at TIMESTAMP
    )
    CLUSTER BY (customer_id)
    COMMENT 'Clients - dernier état connu (SCD Type 1)'
""")

# COMMAND ----------

from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

def upsert_customers(batch_df, batch_id):
    # 1. Typer
    typed = batch_df.select(
        "customer_id", "first_name", "last_name", "email", "iban", "country",
        F.to_date("birth_date").alias("birth_date"),
        F.to_timestamp("updated_at").alias("updated_at"),
        "op",
        "_ingested_at",
    )

    # 2. Une seule ligne par client dans ce batch : la plus récente.
    #    À updated_at égal, un UPDATE passe devant l'INSERT (l'UPDATE vient après dans la vie du client).
    op_rank = F.when(F.col("op") == "DELETE", 0).when(F.col("op") == "UPDATE", 1).otherwise(2)
    w = Window.partitionBy("customer_id").orderBy(F.col("updated_at").desc(), op_rank)
    latest = typed.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    # 3. MERGE dans la table silver
    target = DeltaTable.forName(batch_df.sparkSession, TARGET_TABLE)
    (
        target.alias("t")
        .merge(latest.alias("s"), "t.customer_id = s.customer_id")
        .whenMatchedDelete(condition="s.op = 'DELETE'")
        .whenMatchedUpdateAll(condition="s.op != 'DELETE' AND s.updated_at >= t.updated_at")
        .whenNotMatchedInsertAll(condition="s.op != 'DELETE'")
        .execute()
    )

# COMMAND ----------

query = (
    spark.readStream.table(SOURCE_TABLE)
    .writeStream
    .foreachBatch(upsert_customers)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()
print(f"{TARGET_TABLE} à jour")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vérifications

# COMMAND ----------

display(spark.sql(f"""
    SELECT
      (SELECT COUNT(*) FROM {SOURCE_TABLE})                   AS lignes_bronze,
      (SELECT COUNT(DISTINCT customer_id) FROM {SOURCE_TABLE}) AS clients_distincts_bronze,
      (SELECT COUNT(*) FROM {TARGET_TABLE})                   AS lignes_silver
"""))

# Un client modifié : son email doit être le dernier reçu
display(spark.sql(f"""
    SELECT customer_id, email, updated_at FROM {TARGET_TABLE}
    WHERE email LIKE '%@newmail.test' ORDER BY updated_at DESC LIMIT 5
"""))
