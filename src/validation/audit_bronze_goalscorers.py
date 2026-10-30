
import os
import sys
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession

from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip


# --------------------------------------------------
# 1. Configuration des chemins
# --------------------------------------------------

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

bronze_path = PROJECT_ROOT / "data" / "bronze" / "goalscorers"

builder = (
        SparkSession.builder
        .appName("AtlasLionsBronzeGoalscorers")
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

print("Avant session Spark")

spark = configure_spark_with_delta_pip(
    builder
).getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Session Spark OK :", spark.version)

try:
    df = spark.read.format("delta").load(str(bronze_path))

    print("Nombre de buteurs :", df.count())

    print("\nValeurs nulles par colonne :")
    df.select([
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ]).show(truncate=False)

    # Contrôle des doublons sur les colonnes métier
    business_columns = [
        "date",
        "home_team",
        "away_team",
        "team",
        "scorer",
        "minute",
        "own_goal",
        "penalty",
        "assist"
    ]
 

    duplicates = (
        df.groupBy(business_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    print("\nDoublons métier :")
    duplicates.show(truncate=False)

    goals_morocco = df.filter(
        F.col("team") == "Morocco"
    ).count()

    print(f"\nNombre de buts marocains: {goals_morocco}")

    goalscorers_morocco = df.filter(
            F.col("team") == "Morocco"
        ).select("scorer").distinct().count()
    
    print(f"\nNombre de buteurs marocains distincts: {goalscorers_morocco}")

    
    print("\nContrôle des métadonnées :")

    df.select(
        F.count(F.when(F.col("ingested_at").isNull(), 1))
        .alias("ingested_at_null"),
        F.count(F.when(F.col("source_file").isNull(), 1))
        .alias("source_file_null")
    ).show()


finally:
    spark.stop()
    print("Session Spark arrêtée.")