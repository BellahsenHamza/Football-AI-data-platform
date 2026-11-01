
import os
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip


# --------------------------------------------------
# 1. Configuration des chemins
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

bronze_path = PROJECT_ROOT / "data" / "bronze" / "results"
silver_path = PROJECT_ROOT / "data" / "silver" / "results"


# --------------------------------------------------
# 2. Configuration Spark
# --------------------------------------------------

builder = (
    SparkSession.builder
    .appName("AuditSilverResults")
    .master("local[*]")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.host", "127.0.0.1")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


try:

    # --------------------------------------------------
    # 3. Lecture des tables
    # --------------------------------------------------

    bronze_df = spark.read.format("delta").load(str(bronze_path))
    silver_df = spark.read.format("delta").load(str(silver_path))

    # --------------------------------------------------
    # 4. Contrôle du volume
    # --------------------------------------------------

    bronze_count = bronze_df.count()
    silver_count = silver_df.count()

    print("\n--- Contrôle du volume ---")
    print(f"Bronze : {bronze_count}")
    print(f"Silver : {silver_count}")
    print(f"Correspondance : {bronze_count == silver_count}")

    # --------------------------------------------------
    # 5. Contrôle du schéma
    # --------------------------------------------------

    expected_columns = [
        "date",
        "home_team",
        "away_team",
        "home_score",
        "away_score",
        "tournament",
        "city",
        "country",
        "neutral",
        "ingested_at",
        "source_file",
        "transformed_at"
    ]

    print("\n--- Contrôle du schéma ---")
    print("Colonnes attendues :", expected_columns)
    print("Colonnes obtenues :", silver_df.columns)
    print("Schéma conforme :", set(expected_columns) == set(silver_df.columns))

    silver_df.printSchema()

    # --------------------------------------------------
    # 6. Contrôle des chaînes vides
    # --------------------------------------------------

    string_columns = [
        field.name
        for field in silver_df.schema.fields
        if field.dataType.simpleString() == "string"
    ]

    print("\n--- Contrôle des chaînes vides ---")

    silver_df.select([
        F.count(
            F.when(
                F.trim(F.col(c)) == "",
                1
            )
        ).alias(c)
        for c in string_columns
    ]).show(truncate=False)

    # --------------------------------------------------
    # 7. Contrôle des métadonnées
    # --------------------------------------------------

    print("\n--- Contrôle des métadonnées ---")

    metadata_columns = [
        "ingested_at",
        "source_file",
        "transformed_at"
    ]

    silver_df.select([
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in metadata_columns
    ]).show(truncate=False)

finally:
    spark.stop()
    print("\nSession Spark arrêtée.")
