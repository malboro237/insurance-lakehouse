# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC Crée les schémas `bronze`, `silver`, `gold`, `ldp` (pipeline Lakeflow) et les volumes `landing` (fichiers bruts) et `checkpoints`.
# MAGIC À lancer une seule fois. Les commandes sont idempotentes (`IF NOT EXISTS`) : on peut les relancer sans risque.

# COMMAND ----------

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0], "Catalog")
catalog = dbutils.widgets.get("catalog")
print(f"Catalog utilisé : {catalog}")

# COMMAND ----------

for schema in ["bronze", "silver", "gold", "ldp"]:  # ldp = tables du pipeline Lakeflow
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT 'Insurance Lakehouse - couche {schema}'")

# Volumes = dossiers gouvernés par Unity Catalog (fichiers non tabulaires)
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.landing COMMENT 'Fichiers bruts envoyés par les systèmes sources'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.checkpoints COMMENT 'Checkpoints et schémas Auto Loader'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
display(spark.sql(f"SHOW VOLUMES IN {catalog}.bronze"))
