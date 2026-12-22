# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze avec Auto Loader (exercice)
# MAGIC
# MAGIC **Objectif** : une seule fonction d'ingestion, pilotée par la config, qui charge les 4 sources en **singleplex** (une table bronze par source).
# MAGIC
# MAGIC À toi d'écrire les parties `TODO`. Le corrigé n'est pas fourni : on le construit ensemble si tu bloques.
# MAGIC
# MAGIC Rappels :
# MAGIC - Lecture : `spark.readStream.format("cloudFiles")` + `cloudFiles.format` + `cloudFiles.schemaLocation`.
# MAGIC - Écriture : `checkpointLocation` + `.trigger(availableNow=True)` (le seul trigger accepté en serverless) + `.toTable(...)`.
# MAGIC - Un checkpoint et un schemaLocation **par source**, construits à partir du nom de la source.

# COMMAND ----------

dbutils.widgets.text("catalog", spark.sql("SELECT current_catalog()").first()[0], "Catalog")
catalog = dbutils.widgets.get("catalog")

LANDING = f"/Volumes/{catalog}/bronze/landing"
CHECKPOINTS = f"/Volumes/{catalog}/bronze/checkpoints"

SOURCES = {
    "brokers":   {"format": "csv",  "options": {"header": "true"}},
    "customers": {"format": "json", "options": {}},
    "contracts": {"format": "json", "options": {}},
    "claims":    {"format": "json", "options": {}},
}

# COMMAND ----------

from pyspark.sql import functions as F

def ingest(source: str, cfg: dict):
    source_path = f"{LANDING}/{source}"
    target_table = f"{catalog}.bronze.{source}_raw"
    checkpoint = f"{CHECKPOINTS}/{source}"
    schema_location = f"{CHECKPOINTS}/{source}/_schema"

    # TODO 1 : readStream Auto Loader (format cloudFiles, cloudFiles.format, schemaLocation, options du format)
    # TODO 2 : ajouter des colonnes techniques : _ingested_at (current_timestamp) et _source_file (_metadata.file_path)
    # TODO 3 : writeStream avec checkpointLocation, trigger availableNow et toTable(target_table)
    # TODO 4 : retourner la query et attendre sa fin (query.awaitTermination())
    raise NotImplementedError(source)

# COMMAND ----------

for source, cfg in SOURCES.items():
    ingest(source, cfg)
    print(f"{source} ingéré")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vérifications
# MAGIC 1. Compte les lignes de chaque table `bronze.*_raw`.
# MAGIC 2. Relance le générateur, puis ce notebook : seules les nouvelles lignes doivent arriver.
# MAGIC 3. Au lot 3, regarde ce qui se passe avec la nouvelle colonne `channel` (indice : `cloudFiles.schemaEvolutionMode`).
# MAGIC 4. Regarde la colonne `_rescued_data` : qu'y trouve-t-on ?
