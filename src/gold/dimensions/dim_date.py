
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F


PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "data" / "gold" / "dim_date"


def build_dim_date(spark, df_results):

    # 1. Extraction des dates distinctes depuis Silver
    source_dates = (
        df_results
        .select(F.to_date("date").alias("date"))
        .filter(F.col("date").isNotNull())
        .distinct()
    )

    # 2. Construction de la dimension
    source_dim = (
        source_dates
        .withColumn("dateSK", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("month", F.month("date"))
        .withColumn("year", F.year("date"))
        .withColumn("day_of_week", F.dayofweek("date"))
        .select(
            "dateSK",
            "date",
            "day",
            "month",
            "year",
            "day_of_week"
        )
    )

    # 3. Initialisation de la dimension
    if not DeltaTable.isDeltaTable(spark, str(GOLD_PATH)):

        (
            source_dim.write
            .format("delta")
            .mode("overwrite")
            .save(str(GOLD_PATH))
        )

        print("dim_date initialisée")

    else:

        # 4. Lecture des dates existantes
        existing_dates = (
            spark.read
            .format("delta")
            .load(str(GOLD_PATH))
            .select("date")
        )

        # 5. Identification des nouvelles dates
        new_dates = source_dim.join(
            existing_dates,
            on="date",
            how="left_anti"
        )

        # 6. Ajout des nouvelles dates si nécessaire
        if new_dates.limit(1).count() == 0:

            print("dim_date déjà à jour : aucune nouvelle date")

        else:

            (
                new_dates.write
                .format("delta")
                .mode("append")
                .save(str(GOLD_PATH))
            )

            print("Nouvelles dates ajoutées à dim_date")

    # 7. Retourner systématiquement la dimension complète
    return (
        spark.read
        .format("delta")
        .load(str(GOLD_PATH))
    )
