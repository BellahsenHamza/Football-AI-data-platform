from pathlib import Path

from .country_harmonization import find_overlapping_periods
from .matches import find_incomplete_scores, select_played_matches
from src.spark_session import get_spark_session
from .dimensions.dim_date import build_dim_date
from .dimensions.dim_team import build_dim_team
from .dimensions.dim_location import build_dim_location
from .dimensions.dim_tournament import build_dim_tournament
from .facts.fact_results import build_fact_results
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
results_path = PROJECT_ROOT / "data" / "silver" / "results"
former_names_path = PROJECT_ROOT / "data" / "silver" / "former_names"

def ensure_no_overlapping_periods(df_former_names):
    """Fail before any write if a match could get two current country names."""
    overlaps = find_overlapping_periods(df_former_names).collect()

    if overlaps:
        details = ", ".join(
            f"{row['former']} from {row['start_date']}" for row in overlaps
        )
        raise ValueError(f"Overlapping former name periods: {details}")


def ensure_complete_scores(df_results):
    """Fail before any write if a match has only one of its two scores."""
    incomplete = find_incomplete_scores(df_results).count()

    if incomplete:
        raise ValueError(f"{incomplete} match(es) with only one score in Silver results")


def build_gold(spark):
    print("1. Spark démarré", flush=True)

    df_results = spark.read.format("delta").load(str(results_path))
    df_former_names = spark.read.format("delta").load(str(former_names_path))

    ensure_no_overlapping_periods(df_former_names)
    ensure_complete_scores(df_results)

    # Gold describes played matches only; upcoming ones stay in Silver.
    all_count = df_results.count()
    df_results = select_played_matches(df_results)
    print(f"Unplayed matches excluded from Gold: {all_count - df_results.count()}")

    df_former_names.filter(
        F.col("former").isin(
            "Ceylon",
            "Irish Free State",
            "Malaya"
        )
    ).orderBy("former", "start_date").show(truncate=False)

    df_results.filter(
        F.col("country").isin(
            "Ceylon",
            "Irish Free State",
            "Malaya"
        )
    ).groupBy("country").agg(
        F.min("date").alias("first_match"),
        F.max("date").alias("last_match"),
        F.count("*").alias("match_count")
    ).show(truncate=False)

    print("2. Tables Silver chargées", flush=True)

    df_teams = build_dim_team(spark, df_results)
    print("3. dim_team terminée", flush=True)

    df_dates = build_dim_date(spark, df_results)
    print("4. dim_date terminée", flush=True)

    df_tournaments = build_dim_tournament(spark, df_results)
    print("5. dim_tournament terminée", flush=True)

    df_locations = build_dim_location(spark, df_results, df_former_names)
    print("6. dim_location terminée", flush=True)

    location_duplicates = (
        df_locations
        .groupBy("city", "country")
        .agg(
            F.count("*").alias("count"),
            F.collect_set("country_current").alias("country_current_values")
        )
        .filter(F.col("count") > 1)
    )

    location_duplicates.show(100, truncate=False)

    print("Nombre de combinaisons city/country en double :",
        location_duplicates.count())

    build_fact_results(
        df_results,
        df_teams,
        df_tournaments,
        df_dates,
        df_locations,
        df_former_names
    )

    print("7. fact_results terminée", flush=True)


def main():
    spark = get_spark_session()

    try:
        build_gold(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
