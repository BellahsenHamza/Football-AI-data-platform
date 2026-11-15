
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "data" / "gold" / "dim_location"


def build_dim_location(spark, df_results, df_former_names):

    # 1. Harmonisation des noms historiques des pays
    df_results_harmonized = (
        df_results.alias("r")
        .join(
            df_former_names.alias("fn"),
            (
                (F.col("r.country") == F.col("fn.former"))
                & (F.col("r.date") >= F.col("fn.start_date"))
                & (
                    F.col("fn.end_date").isNull()
                    | (F.col("r.date") <= F.col("fn.end_date"))
                )
            ),
            "left"
        )
        .select(
            F.col("r.city").alias("city"),
            F.col("r.country").alias("country"),
            F.coalesce(
                F.col("fn.current"),
                F.col("r.country")
            ).alias("country_current")
        )
        .distinct()
    )

    # 2. Extraction des localisations distinctes
    source_locations = (
        df_results_harmonized
        .filter(
            F.col("city").isNotNull()
            & F.col("country").isNotNull()
            & F.col("country_current").isNotNull()
        )
        .distinct()
    )

    # 3. Initialisation ou lecture de la dimension
    if not DeltaTable.isDeltaTable(spark, str(GOLD_PATH)):

        window = Window.orderBy(
            "city", "country", "country_current"
        )

        source_dim = (
            source_locations
            .withColumn("locationSK", F.row_number().over(window))
            .select(
                "locationSK",
                "city",
                "country",
                "country_current"
            )
        )

        (
            source_dim.write
            .format("delta")
            .mode("overwrite")
            .save(str(GOLD_PATH))
        )

        print("dim_location initialized")

    else:

        existing_locations = (
            spark.read
            .format("delta")
            .load(str(GOLD_PATH))
            .select(
                "locationSK",
                "city",
                "country",
                "country_current"
            )
        )

        # 4. Identification des nouvelles localisations
        new_locations = source_locations.join(
            existing_locations.select(
                "city", "country", "country_current"
            ),
            on=["city", "country", "country_current"],
            how="left_anti"
        )

        if new_locations.limit(1).count() == 0:
            print("dim_location already up to date")

        else:

            # 5. Attribution des nouvelles clés substituts
            max_sk = (
                existing_locations
                .agg(F.max("locationSK").alias("max_sk"))
                .first()["max_sk"]
            )

            max_sk = max_sk or 0

            new_locations = (
                new_locations
                .withColumn(
                    "locationSK",
                    F.row_number().over(
                        Window.orderBy(
                            "city", "country", "country_current"
                        )
                    ) + F.lit(max_sk)
                )
                .select(
                    "locationSK",
                    "city",
                    "country",
                    "country_current"
                )
            )

            # 6. Ajout des nouvelles localisations
            (
                new_locations.write
                .format("delta")
                .mode("append")
                .save(str(GOLD_PATH))
            )

            print("New locations added")

    # 7. Retourner la dimension complète
    return (
        spark.read
        .format("delta")
        .load(str(GOLD_PATH))
    )
