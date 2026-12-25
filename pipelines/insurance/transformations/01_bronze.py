# Bronze déclaratif : Auto Loader dans un pipeline Lakeflow.
# Différence avec le notebook 02 : pas de checkpoint, pas de schemaLocation, pas de trigger à gérer.
# Le pipeline s'en occupe, et redémarre tout seul quand Auto Loader détecte une nouvelle colonne.
from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING = spark.conf.get("landing_path")  # paramètre défini dans la configuration du pipeline


# Un Full refresh ne videra jamais ces tables : le bronze peut être la seule copie des données
PROTECTED = {"pipelines.reset.allowed": "false"}


def autoloader(source: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(f"{LANDING}/{source}")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dp.table(name="claims_bronze", comment="Sinistres bruts (Auto Loader)", table_properties=PROTECTED)
def claims_bronze():
    return autoloader("claims")


@dp.table(name="contracts_bronze", comment="Journal des changements de contrats (Auto Loader)", table_properties=PROTECTED)
def contracts_bronze():
    return autoloader("contracts")
