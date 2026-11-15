
from pathlib import Path

from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[3]
GOLD_PATH = PROJECT_ROOT / "data" / "gold" / "fact_results"


def build_fact_results(
    df_results,
    df_teams,
    df_tournaments,
    df_dates,
    df_locations,
    df_former_names
):

    source_count = df_results.count()
    print("Silver :", source_count)

    # 1. Harmonisation du pays selon la date du match
    df_harmonized = (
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
            "r.*",
            F.coalesce(
                F.col("fn.current"),
                F.col("r.country")
            ).alias("country_current")
        )
    )

    print("Après harmonisation :", df_harmonized.count())

    # 2. Jointure avec les dimensions
    df = (
        df_harmonized.alias("r")
        .join(
            df_teams.alias("ht"),
            F.col("r.home_team") == F.col("ht.team"),
            "left"
        )
    )
    print("Après home_team :", df.count())

    df = (
        df.join(
            df_teams.alias("at"),
            F.col("r.away_team") == F.col("at.team"),
            "left"
        )
    )
    print("Après away_team :", df.count())

    df = (
        df.join(
            df_tournaments.alias("t"),
            F.col("r.tournament") == F.col("t.tournament"),
            "left"
        )
    )
    print("Après tournament :", df.count())

    df = (
        df.join(
            df_dates.alias("d"),
            F.to_date(F.col("r.date")) == F.col("d.date"),
            "left"
        )
    )
    print("Après date :", df.count())

    df = (
        df.join(
            df_locations.alias("l"),
            (
                (F.col("r.city") == F.col("l.city"))
                & (F.col("r.country") == F.col("l.country"))
                & (
                    F.col("r.country_current")
                    == F.col("l.country_current")
                )
            ),
            "left"
        )
    )
    print("Après location :", df.count())

    # 3. Sélection des colonnes de la fact table
    df_fact = (
        df.select(
            F.col("ht.teamSK").alias("home_teamSK"),
            F.col("at.teamSK").alias("away_teamSK"),
            F.col("l.locationSK").alias("locationSK"),
            F.col("d.dateSK").alias("dateSK"),
            F.col("t.tournamentSK").alias("tournamentSK"),
            F.col("r.home_score").alias("home_score"),
            F.col("r.away_score").alias("away_score"),
            F.col("r.neutral").alias("neutral")
        )
    )

    # 4. Contrôle du nombre de lignes
    fact_count = df_fact.count()

    if source_count != fact_count:
        raise ValueError(
            f"Row count mismatch: Silver={source_count}, Gold={fact_count}"
        )

    # 5. Vérification des clés étrangères
    foreign_keys = [
        "home_teamSK",
        "away_teamSK",
        "locationSK",
        "dateSK",
        "tournamentSK"
    ]

    for key in foreign_keys:
        null_count = (
            df_fact
            .filter(F.col(key).isNull())
            .count()
        )

        if null_count > 0:
            raise ValueError(
                f"{null_count} NULL values detected in {key}"
            )

    # 6. Écriture Delta
    (
        df_fact.write
        .format("delta")
        .mode("overwrite")
        .save(str(GOLD_PATH))
    )

    print("fact_results successfully created")
    print(f"Rows written: {fact_count}")
