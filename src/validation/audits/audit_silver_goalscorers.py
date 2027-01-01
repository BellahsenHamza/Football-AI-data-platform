from pathlib import Path

from src.spark_session import get_spark_session

PROJECT_ROOT = Path(__file__).resolve().parents[3]
BRONZE_PATH = PROJECT_ROOT / "data" / "bronze" / "goalscorers"
SILVER_PATH = PROJECT_ROOT / "data" / "silver" / "goalscorers"

spark = get_spark_session("AuditSilverGoalscorers")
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
