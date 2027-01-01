"""Unit tests on synthetic names and dates; they never read data/."""

from datetime import date

import pytest

from src.gold.build_gold import ensure_no_overlapping_periods
from src.gold.country_harmonization import (
    find_overlapping_periods,
    harmonize_country,
)

FORMER_SCHEMA = "current string, former string, start_date date, end_date date"
MATCH_SCHEMA = "case string, date date, country string"

FORMER_NAMES = [
    ("Newland", "Oldland", date(1950, 1, 10), date(1960, 12, 20)),
    # Same former name, a later and separate period.
    ("Otherland", "Oldland", date(1970, 1, 1), date(1975, 1, 1)),
    ("Openland", "Stillland", date(1990, 1, 1), None),
    ("Secondland", "Firstland", date(1950, 1, 1), date(1960, 1, 1)),
    ("Thirdland", "Secondland", date(1950, 1, 1), date(1960, 1, 1)),
    ("Unstartedland", "Nostartland", None, date(1960, 1, 1)),
]

# case, match date, match country, expected country_current
CASES = [
    ("day_before_start", date(1950, 1, 9), "Oldland", "Oldland"),
    ("on_start_date", date(1950, 1, 10), "Oldland", "Newland"),
    ("inside_period", date(1955, 6, 1), "Oldland", "Newland"),
    ("on_end_date", date(1960, 12, 20), "Oldland", "Newland"),
    ("day_after_end", date(1960, 12, 21), "Oldland", "Oldland"),
    ("second_period", date(1972, 1, 1), "Oldland", "Otherland"),
    ("open_ended_period", date(2090, 1, 1), "Stillland", "Openland"),
    ("unknown_country", date(1955, 1, 1), "Nowhere", "Nowhere"),
    ("renames_not_chained", date(1955, 1, 1), "Firstland", "Secondland"),
    ("null_start_date", date(1955, 1, 1), "Nostartland", "Nostartland"),
    ("null_match_date", None, "Oldland", "Oldland"),
    ("null_country", date(1955, 1, 1), None, None),
]


@pytest.fixture(scope="module")
def former_names(spark):
    return spark.createDataFrame(FORMER_NAMES, FORMER_SCHEMA)


@pytest.fixture(scope="module")
def harmonized(spark, former_names):
    """Run all cases in one Spark job to keep the tests fast."""
    matches = spark.createDataFrame(
        [(case, day, country) for case, day, country, _ in CASES], MATCH_SCHEMA
    )
    return harmonize_country(matches, former_names).collect()


def test_keeps_row_count_and_columns(harmonized):
    assert len(harmonized) == len(CASES)
    assert list(harmonized[0].asDict()) == [
        "case",
        "date",
        "country",
        "country_current",
    ]


@pytest.mark.parametrize(
    "case, expected",
    [(case, expected) for case, _, _, expected in CASES],
    ids=[case for case, *_ in CASES],
)
def test_country_current(harmonized, case, expected):
    values = [row["country_current"] for row in harmonized if row["case"] == case]

    assert values == [expected]


def test_overlapping_periods_duplicate_the_match(spark):
    former = spark.createDataFrame(
        [
            ("A", "Oldland", date(1950, 1, 1), date(1960, 1, 1)),
            ("B", "Oldland", date(1955, 1, 1), date(1965, 1, 1)),
        ],
        FORMER_SCHEMA,
    )
    matches = spark.createDataFrame(
        [("overlap", date(1957, 1, 1), "Oldland")], MATCH_SCHEMA
    )

    result = harmonize_country(matches, former).collect()

    assert sorted(row["country_current"] for row in result) == ["A", "B"]


def test_find_overlapping_periods(spark):
    rows = [
        # Shared boundary day: both periods include 1 January 1960.
        ("A", "boundary", date(1950, 1, 1), date(1960, 1, 1)),
        ("B", "boundary", date(1960, 1, 1), date(1970, 1, 1)),
        # Consecutive days do not overlap.
        ("A", "adjacent", date(1950, 1, 1), date(1959, 12, 31)),
        ("B", "adjacent", date(1960, 1, 1), date(1970, 1, 1)),
        # Nothing may follow an open-ended period.
        ("A", "open", date(1950, 1, 1), None),
        ("B", "open", date(1980, 1, 1), date(1990, 1, 1)),
        # Both short periods overlap the long one, not each other.
        ("A", "nested", date(1900, 1, 1), date(2000, 1, 1)),
        ("B", "nested", date(1910, 1, 1), date(1911, 1, 1)),
        ("C", "nested", date(1920, 1, 1), date(1921, 1, 1)),
        # An exact duplicate also multiplies matches.
        ("A", "duplicate", date(1950, 1, 1), date(1960, 1, 1)),
        ("A", "duplicate", date(1950, 1, 1), date(1960, 1, 1)),
        # An inverted period can never match, so it is ignored.
        ("A", "inverted", date(1950, 1, 1), date(1970, 1, 1)),
        ("B", "inverted", date(1960, 1, 1), date(1955, 1, 1)),
    ]

    result = find_overlapping_periods(
        spark.createDataFrame(rows, FORMER_SCHEMA)
    ).collect()

    assert sorted((row["former"], row["current"]) for row in result) == [
        ("boundary", "B"),
        ("duplicate", "A"),
        ("nested", "B"),
        ("nested", "C"),
        ("open", "B"),
    ]


def test_build_guard_accepts_valid_periods(former_names):
    ensure_no_overlapping_periods(former_names)


def test_build_guard_rejects_overlaps(spark):
    former = spark.createDataFrame(
        [
            ("A", "Oldland", date(1950, 1, 1), None),
            ("B", "Oldland", date(1955, 1, 1), None),
        ],
        FORMER_SCHEMA,
    )

    with pytest.raises(ValueError, match="Oldland from 1955-01-01"):
        ensure_no_overlapping_periods(former)
