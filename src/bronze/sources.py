"""The source files: one entry per CSV in data/raw/."""

from typing import NamedTuple, Optional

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
    null_value: Optional[str]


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
        ("home_score", IntegerType(), False),
        ("away_score", IntegerType(), False),
        ("tournament", StringType(), False),
        ("city", StringType(), False),
        ("country", StringType(), False),
        ("neutral", BooleanType(), False),
    ),
    # "NA" is not treated as null for this file.
    null_value=None,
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
    null_value="NA",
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
    null_value="NA",
)

FORMER_NAMES = Source(
    "former_names",
    _schema(
        ("current", StringType(), False),
        ("former", StringType(), False),
        ("start_date", DateType(), False),
        ("end_date", DateType(), False),
    ),
    null_value="NA",
)

SOURCES = (RESULTS, GOALSCORERS, SHOOTOUTS, FORMER_NAMES)
