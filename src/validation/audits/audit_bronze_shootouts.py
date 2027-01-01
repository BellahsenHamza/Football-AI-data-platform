import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone


from pyspark.sql import functions as F
from src.spark_session import get_spark_session


# --------------------------------------------------
# 1. Configuration des chemins
# --------------------------------------------------

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]

bronze_path = PROJECT_ROOT / "data" / "bronze" / "shootouts"

print("Avant session Spark")

spark = get_spark_session("AtlasLionsBronzeShootouts")

spark.sparkContext.setLogLevel("ERROR")

print("Session Spark OK :", spark.version)

try:
    df = spark.read.format("delta").load(str(bronze_path))

    print("Shootouts count:", df.count())

    print("\nNulls for each column:")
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
        "winner",
        "first_shooter"
    ]

    duplicates = (
        df.groupBy(business_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    print("\nDuplicates:")
    duplicates.show(truncate=False)

    morocco_home = df.filter(
            F.col("home_team") == "Morocco"
        ).count()
    
    morocco_away = df.filter(
            F.col("away_team") == "Morocco"
        ).count()

    print(f"Morocco total shootouts : {morocco_home + morocco_away}")


    
    print("\nMetadate control:")

    df.select(
        F.count(F.when(F.col("ingested_at").isNull(), 1))
        .alias("ingested_at_null"),
        F.count(F.when(F.col("source_file").isNull(), 1))
        .alias("source_file_null")
    ).show()


finally:
    spark.stop()
    print("Session Spark arrêtée.")