"""The source files: one entry per CSV in data/raw/. "NA" means no value."""

from typing import NamedTuple

from pyspark.sql.types import (
    BooleanType,
    DateType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


class Source(NamedTuple):
    name: str
    schema: StructType


def _schema(*fields):
    return StructType(
        [StructField(name, kind, nullable) for name, kind, nullable in fields]
    )


RESULTS = Source(
    "results",
    _schema(
        ("date", DateType(), False),
        ("home_team", StringType(), False),
        ("away_team", StringType(), False),
        # Empty for matches that are not played yet.
        ("home_score", IntegerType(), True),
        ("away_score", IntegerType(), True),
        ("tournament", StringType(), False),
        ("city", StringType(), False),
        ("country", StringType(), False),
        ("neutral", BooleanType(), False),
    ),
)

GOALSCORERS = Source(
    "goalscorers",
    _schema(
        ("date", DateType(), False),
        ("home_team", StringType(), False),
        ("away_team", StringType(), False),
        ("team", StringType(), False),
        ("scorer", StringType(), True),
        ("minute", IntegerType(), True),
        ("own_goal", BooleanType(), False),
        ("penalty", BooleanType(), False),
        ("assist", StringType(), True),
    ),
)

SHOOTOUTS = Source(
    "shootouts",
    _schema(
        ("date", DateType(), False),
        ("home_team", StringType(), False),
        ("away_team", StringType(), False),
        ("winner", StringType(), False),
        ("first_shooter", StringType(), True),
    ),
)

FORMER_NAMES = Source(
    "former_names",
    _schema(
        ("current", StringType(), False),
        ("former", StringType(), False),
        ("start_date", DateType(), False),
        ("end_date", DateType(), False),
    ),
)

SOURCES = (RESULTS, GOALSCORERS, SHOOTOUTS, FORMER_NAMES)
