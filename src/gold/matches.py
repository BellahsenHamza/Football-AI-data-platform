"""Which result rows are matches that were played.

The source lists upcoming matches with empty scores. Pure transformations: no
I/O, no actions and no Spark session management.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def select_played_matches(df_results: DataFrame) -> DataFrame:
    """Keep the matches that have both scores."""
    return df_results.filter(
        F.col("home_score").isNotNull() & F.col("away_score").isNotNull()
    )


def find_incomplete_scores(df_results: DataFrame) -> DataFrame:
    """Return rows with exactly one score, which is a source error."""
    return df_results.filter(
        F.col("home_score").isNull() != F.col("away_score").isNull()
    )
