# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze avec Auto Loader
# MAGIC
# MAGIC **Objectif** : une seule fonction d'ingestion, pilotée par la config, qui charge les 4 sources en **singleplex** (une table bronze par source).
# MAGIC
# MAGIC Version complétée : chaque étape est commentée (read, transform, write, wait).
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

    # 1. READ : Auto Loader surveille le dossier de la source
    reader = (
        spark.readStream
        .format("cloudFiles")                                  # cloudFiles = Auto Loader
        .option("cloudFiles.format", cfg["format"])            # format réel des fichiers : json ou csv
        .option("cloudFiles.schemaLocation", schema_location)  # où Auto Loader range le schéma qu'il a déduit
        .option("cloudFiles.inferColumnTypes", "true")         # déduit les vrais types (sinon tout est string)
        .options(**cfg["options"])                             # options propres au format (header pour le CSV)
    )

    # 2. TRANSFORM : on ajoute seulement des colonnes techniques (le bronze reste brut)
    df = (
        reader.load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())     # quand la ligne est arrivée
        .withColumn("_source_file", F.col("_metadata.file_path"))  # de quel fichier elle vient
    )

    # 3. WRITE : écriture incrémentale dans la table bronze
    query = (
        df.writeStream
        .option("checkpointLocation", checkpoint)              # le marque-page : fichiers déjà traités
        .option("mergeSchema", "true")                         # accepte les nouvelles colonnes dans la table
        .trigger(availableNow=True)                            # traite tout ce qui est nouveau, puis s'arrête
        .toTable(target_table)
    )

    # 4. WAIT : on attend la fin avant de passer à la source suivante
    query.awaitTermination()
    return query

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
