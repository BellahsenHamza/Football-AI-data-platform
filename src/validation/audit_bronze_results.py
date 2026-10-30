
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

bronze_path = PROJECT_ROOT / "data" / "bronze" / "results"

builder = (
        SparkSession.builder
        .appName("AtlasLionsBronzeResults")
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

    print("Nombre de matchs :", df.count())

    print("\nValeurs nulles par colonne :")
    df.select([
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in df.columns
    ]).show(truncate=False)

    
    # Contrôle des scores négatifs
    print("\nScores négatifs :")
    df.filter(
        (F.col("home_score") < 0) |
        (F.col("away_score") < 0)
    ).show(truncate=False)

    # Contrôle des doublons sur les colonnes métier
    business_columns = [
        "date",
        "home_team",
        "away_team",
        "home_score",
        "away_score",
        "tournament",
        "city",
        "country",
        "neutral"
    ]

    duplicates = (
        df.groupBy(business_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    print("\nDoublons métier :")
    duplicates.show(truncate=False)

    # Vérification du nombre de matchs du Maroc
    morocco_home = df.filter(
        F.col("home_team") == "Morocco"
    ).count()

    morocco_away = df.filter(
        F.col("away_team") == "Morocco"
    ).count()

    print(f"\nMatchs du Maroc à domicile : {morocco_home}")
    print(f"Matchs du Maroc à l'extérieur : {morocco_away}")
    print(f"Total des matchs du Maroc : {morocco_home + morocco_away}")

    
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