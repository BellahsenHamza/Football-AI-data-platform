
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "data" / "gold" / "dim_tournament"


def build_dim_tournament(spark, df_results):

    # 1. Extraction des compétitions distinctes
    source_tournaments = (
        df_results
        .select("tournament")
        .filter(
            F.col("tournament").isNotNull()
            & (F.trim(F.col("tournament")) != "")
        )
        .distinct()
    )

    # 2. Initialisation ou chargement de la dimension
    if not DeltaTable.isDeltaTable(spark, str(GOLD_PATH)):

        window = Window.orderBy("tournament")

        source_dim = (
            source_tournaments
            .withColumn("tournamentSK", F.row_number().over(window))
            .select("tournamentSK", "tournament")
        )

        (
            source_dim.write
            .format("delta")
            .mode("overwrite")
            .save(str(GOLD_PATH))
        )

        print("dim_tournament initialized")

    else:

        existing_tournaments = (
            spark.read
            .format("delta")
            .load(str(GOLD_PATH))
            .select("tournamentSK", "tournament")
        )

        # 3. Identification des nouvelles compétitions
        new_tournaments = source_tournaments.join(
            existing_tournaments.select("tournament"),
            on="tournament",
            how="left_anti"
        )

        if new_tournaments.limit(1).count() == 0:
            print("dim_tournament already up to date")

        else:

            # 4. Attribution des nouvelles clés
            max_sk = (
                existing_tournaments
                .agg(F.max("tournamentSK").alias("max_sk"))
                .first()["max_sk"]
            )

            max_sk = max_sk or 0

            new_tournaments = (
                new_tournaments
                .withColumn(
                    "tournamentSK",
                    F.row_number().over(Window.orderBy("tournament"))
                    + F.lit(max_sk)
                )
                .select("tournamentSK", "tournament")
            )

            # 5. Ajout dans Delta
            (
                new_tournaments.write
                .format("delta")
                .mode("append")
                .save(str(GOLD_PATH))
            )

            print("New tournaments added")

    # 6. Retourner la dimension complète
    return (
        spark.read
        .format("delta")
        .load(str(GOLD_PATH))
    )
