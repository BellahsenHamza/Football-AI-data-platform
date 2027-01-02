import pytest

from src.gold.build_gold import ensure_complete_scores
from src.gold.matches import select_played_matches

SCHEMA = "case string, home_score int, away_score int"


def test_select_played_matches(spark):
    df = spark.createDataFrame(
        [
            ("played", 2, 1),
            ("goalless_draw", 0, 0),
            ("not_played", None, None),
            ("home_only", 1, None),
            ("away_only", None, 1),
        ],
        SCHEMA,
    )

    cases = [row["case"] for row in select_played_matches(df).collect()]

    assert sorted(cases) == ["goalless_draw", "played"]


def test_unplayed_matches_are_accepted(spark):
    ensure_complete_scores(
        spark.createDataFrame([("played", 2, 1), ("not_played", None, None)], SCHEMA)
    )


def test_a_single_score_is_rejected(spark):
    df = spark.createDataFrame([("home_only", 1, None), ("away_only", None, 1)], SCHEMA)

    with pytest.raises(ValueError, match="2 match"):
        ensure_complete_scores(df)
