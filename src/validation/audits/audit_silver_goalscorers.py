
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

PROJECT_ROOT = Path(__file__).resolve().parents[2]
BRONZE_PATH = PROJECT_ROOT / "data" / "bronze" / "goalscorers"
SILVER_PATH = PROJECT_ROOT / "data" / "silver" / "goalscorers"

builder = (
    SparkSession.builder
    .appName("AuditSilverGoalscorers")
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
    bronze = spark.read.format("delta").load(str(BRONZE_PATH))
    silver = spark.read.format("delta").load(str(SILVER_PATH))

    checks = {
        "Même nombre de lignes": bronze.count() == silver.count(),
        "Même schéma": bronze.schema == silver.drop("transformed_at").schema,
        "Aucune chaîne vide": not any(
            silver.filter(
                (silver[c].isNotNull()) & (silver[c] == "")
            ).limit(1).count() > 0
            for c, t in silver.dtypes
            if t == "string"
        ),
        "ingested_at non null": silver.filter(
            "ingested_at IS NULL"
        ).limit(1).count() == 0,
        "source_file non null": silver.filter(
            "source_file IS NULL"
        ).limit(1).count() == 0,
        "transformed_at non null": silver.filter(
            "transformed_at IS NULL"
        ).limit(1).count() == 0
    }

    for name, result in checks.items():
        print(f"{name}: {result}")

    print("\nAudit global:", all(checks.values()))

finally:
    spark.stop()
