
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "data" / "gold" / "dim_team"


def build_dim_team(spark, df_results):

    source_teams = (
        df_results
        .select(F.col("home_team").alias("team"))
        .union(
            df_results.select(F.col("away_team").alias("team"))
        )
        .filter(F.col("team").isNotNull())
        .distinct()
    )

    if not DeltaTable.isDeltaTable(spark, str(GOLD_PATH)):

        window = Window.orderBy("team")

        source_dim = (
            source_teams
            .withColumn("teamSK", F.row_number().over(window))
            .select("teamSK", "team")
        )

        (
            source_dim.write
            .format("delta")
            .mode("overwrite")
            .save(str(GOLD_PATH))
        )

        print("dim_team initialized")

    else:

        existing_teams = (
            spark.read
            .format("delta")
            .load(str(GOLD_PATH))
            .select("teamSK", "team")
        )

        new_teams = source_teams.join(
            existing_teams.select("team"),
            on="team",
            how="left_anti"
        )

        if new_teams.limit(1).count() == 0:
            print("dim_team already up to date")

        else:
            max_sk = (
                existing_teams
                .agg(F.max("teamSK").alias("max_sk"))
                .first()["max_sk"]
            )

            max_sk = max_sk or 0

            new_teams = (
                new_teams
                .withColumn(
                    "teamSK",
                    F.row_number().over(Window.orderBy("team"))
                    + F.lit(max_sk)
                )
                .select("teamSK", "team")
            )

            (
                new_teams.write
                .format("delta")
                .mode("append")
                .save(str(GOLD_PATH))
            )

            print("New teams added")

    # Retourner systématiquement la dimension complète
    return (
        spark.read
        .format("delta")
        .load(str(GOLD_PATH))
    )
