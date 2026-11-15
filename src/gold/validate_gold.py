
import os
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import functions as F

from .spark_session import get_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SILVER_PATH = PROJECT_ROOT / "data" / "silver"
GOLD_PATH = PROJECT_ROOT / "data" / "gold"


def validate_gold():

    spark = get_spark_session()

    errors = []

    def check(condition, message):
        if condition:
            print(f"[PASS] {message}")
        else:
            print(f"[FAIL] {message}")
            errors.append(message)

    try:

        # 1. Lecture des tables
        print("\n========== GOLD VALIDATION ==========\n")

        df_results = spark.read.format("delta").load(
            str(SILVER_PATH / "results")
        )

        df_former_names = spark.read.format("delta").load(
            str(SILVER_PATH / "former_names")
        )

        df_fact = spark.read.format("delta").load(
            str(GOLD_PATH / "fact_results")
        )

        df_date = spark.read.format("delta").load(
            str(GOLD_PATH / "dim_date")
        )

        df_team = spark.read.format("delta").load(
            str(GOLD_PATH / "dim_team")
        )

        df_tournament = spark.read.format("delta").load(
            str(GOLD_PATH / "dim_tournament")
        )

        df_location = spark.read.format("delta").load(
            str(GOLD_PATH / "dim_location")
        )

        # 2. Contrôle des volumes
        print("\n--- Row counts ---")

        source_count = df_results.count()
        fact_count = df_fact.count()

        check(
            source_count == fact_count,
            f"Fact row count: Silver={source_count}, Gold={fact_count}"
        )

        # 3. Contrôle des clés primaires
        print("\n--- Primary keys ---")

        dimensions = {
            "dim_date": (df_date, "dateSK"),
            "dim_team": (df_team, "teamSK"),
            "dim_tournament": (df_tournament, "tournamentSK"),
            "dim_location": (df_location, "locationSK")
        }

        for name, (df, pk) in dimensions.items():

            null_count = df.filter(F.col(pk).isNull()).count()

            duplicate_count = (
                df.groupBy(pk)
                .count()
                .filter(F.col("count") > 1)
                .count()
            )

            check(
                null_count == 0,
                f"{name}: no NULL primary keys"
            )

            check(
                duplicate_count == 0,
                f"{name}: unique primary keys"
            )

        # 4. Contrôle des clés naturelles
        print("\n--- Natural keys ---")

        natural_keys = {
            "dim_date": (df_date, ["date"]),
            "dim_team": (df_team, ["team"]),
            "dim_tournament": (df_tournament, ["tournament"]),
            "dim_location": (
                df_location,
                ["city", "country", "country_current"]
            )
        }

        for name, (df, keys) in natural_keys.items():

            duplicate_count = (
                df.groupBy(*keys)
                .count()
                .filter(F.col("count") > 1)
                .count()
            )

            check(
                duplicate_count == 0,
                f"{name}: unique natural keys"
            )

        # 5. Contrôle des clés étrangères
        print("\n--- Foreign keys ---")

        foreign_keys = [
            ("home_teamSK", df_team, "teamSK"),
            ("away_teamSK", df_team, "teamSK"),
            ("dateSK", df_date, "dateSK"),
            ("tournamentSK", df_tournament, "tournamentSK"),
            ("locationSK", df_location, "locationSK")
        ]

        for fk, dimension, pk in foreign_keys:
            null_count = df_fact.filter(
                F.col(fk).isNull()
            ).count()

            fact_keys = (
                df_fact
                .select(F.col(fk).alias("fact_key"))
                .filter(F.col("fact_key").isNotNull())
                .distinct()
            )

            dimension_keys = (
                dimension
                .select(F.col(pk).alias("dimension_key"))
                .distinct()
            )

            missing_count = (
                fact_keys
                .join(
                    dimension_keys,
                    F.col("fact_key") == F.col("dimension_key"),
                    "left_anti"
                )
                .count()
            )

            check(
                null_count == 0,
                f"{fk}: no NULL values"
            )

            check(
                missing_count == 0,
                f"{fk}: all foreign keys exist"
            )

        # 6. Contrôle de couverture des dimensions
        print("\n--- Dimension coverage ---")

        source_teams = (
            df_results.select(F.col("home_team").alias("team"))
            .union(
                df_results.select(F.col("away_team").alias("team"))
            )
            .filter(F.col("team").isNotNull())
            .distinct()
        )

        missing_teams = source_teams.join(
            df_team.select("team"),
            on="team",
            how="left_anti"
        ).count()

        check(
            missing_teams == 0,
            "All Silver teams exist in dim_team"
        )

        source_tournaments = (
            df_results
            .select("tournament")
            .filter(F.col("tournament").isNotNull())
            .distinct()
        )

        missing_tournaments = source_tournaments.join(
            df_tournament.select("tournament"),
            on="tournament",
            how="left_anti"
        ).count()

        check(
            missing_tournaments == 0,
            "All Silver tournaments exist in dim_tournament"
        )

        source_dates = (
            df_results
            .select(F.to_date("date").alias("date"))
            .filter(F.col("date").isNotNull())
            .distinct()
        )

        missing_dates = source_dates.join(
            df_date.select("date"),
            on="date",
            how="left_anti"
        ).count()

        check(
            missing_dates == 0,
            "All Silver dates exist in dim_date"
        )

        # 7. Contrôle de couverture des localisations
        source_locations = (
            df_results.alias("r")
            .join(
                df_former_names.alias("fn"),
                (
                    (F.col("r.country") == F.col("fn.former"))
                    & (
                        F.to_date(F.col("r.date"))
                        >= F.to_date(F.col("fn.start_date"))
                    )
                    & (
                        F.col("fn.end_date").isNull()
                        | (
                            F.to_date(F.col("r.date"))
                            <= F.to_date(F.col("fn.end_date"))
                        )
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

        missing_locations = source_locations.join(
            df_location.select(
                "city",
                "country",
                "country_current"
            ),
            on=["city", "country", "country_current"],
            how="left_anti"
        ).count()

        check(
            missing_locations == 0,
            "All Silver locations exist in dim_location"
        )

        # 8. Cohérence dateSK
        print("\n--- Date consistency ---")

        invalid_date_sk = df_date.filter(
            F.col("dateSK")
            != F.date_format("date", "yyyyMMdd").cast("int")
        ).count()

        check(
            invalid_date_sk == 0,
            "dateSK matches the actual date"
        )

        # 9. Résultat final
        print("\n========== VALIDATION SUMMARY ==========")

        if errors:
            print(f"\n{len(errors)} validation(s) failed.")

            for error in errors:
                print(f" - {error}")

            raise ValueError("Gold validation failed.")

        print("\nAll Gold validations passed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    validate_gold()
