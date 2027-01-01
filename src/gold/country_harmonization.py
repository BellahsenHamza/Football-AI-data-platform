"""Historical country name harmonization.

Pure transformations: DataFrames in, DataFrame out. No I/O, no actions and no
Spark session management.
"""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def harmonize_country(df_matches: DataFrame, df_former_names: DataFrame) -> DataFrame:
    """Add ``country_current``, the present name of each match's country.

    A former name applies when the match date falls between ``start_date`` and
    ``end_date``, both inclusive. A null ``end_date`` means the period is still
    open. Without an applicable period, ``country`` is kept unchanged. Renames
    are applied once, not chained.

    Args:
        df_matches: needs ``date`` and ``country``; all its columns are kept.
        df_former_names: needs ``current``, ``former``, ``start_date`` and
            ``end_date``. Periods of one former name must not overlap,
            otherwise match rows are duplicated
            (see ``find_overlapping_periods``).
    """
    match_date = F.to_date(F.col("m.date"))

    is_applicable = (
        (F.col("m.country") == F.col("fn.former"))
        & (match_date >= F.to_date(F.col("fn.start_date")))
        & (
            F.col("fn.end_date").isNull()
            | (match_date <= F.to_date(F.col("fn.end_date")))
        )
    )

    return (
        df_matches.alias("m")
        .join(df_former_names.alias("fn"), is_applicable, "left")
        .select(
            "m.*",
            F.coalesce(F.col("fn.current"), F.col("m.country"))
            .alias("country_current"),
        )
    )


def find_overlapping_periods(df_former_names: DataFrame) -> DataFrame:
    """Return the periods that overlap an earlier period of the same former name.

    The result is empty when the mapping is safe to join. Periods that can never
    match (null ``start_date``, or ``end_date`` before ``start_date``) are
    ignored.
    """
    start = F.to_date("start_date")
    end = F.coalesce(F.to_date("end_date"), F.lit(date(9999, 12, 31)))

    earlier_periods = (
        Window.partitionBy("former")
        .orderBy("start_date", "end_date", "current")
        .rowsBetween(Window.unboundedPreceding, -1)
    )

    return (
        df_former_names
        .filter(F.col("former").isNotNull() & (start <= end))
        .withColumn("previous_end", F.max(end).over(earlier_periods))
        .filter(start <= F.col("previous_end"))
    )
