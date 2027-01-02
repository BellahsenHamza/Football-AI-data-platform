from pathlib import Path

import pytest

from src.gold.country_harmonization import find_overlapping_periods
from src.gold.matches import select_played_matches

PROJECT_ROOT = Path(__file__).resolve().parents[3]

silver_path = PROJECT_ROOT / "data" / "silver"
gold_path = PROJECT_ROOT / "data" / "gold"

pytestmark = pytest.mark.integration


def test_fact_results_row_count(spark):
    df_gold = spark.read.format("delta").load(str(gold_path / "fact_results"))
    df_silver = spark.read.format("delta").load(str(silver_path / "results"))

    assert df_gold.count() == select_played_matches(df_silver).count(), (
        "Gold fact_results should contain one row per played match in Silver"
    )


def test_former_name_periods_do_not_overlap(spark):
    df_former_names = spark.read.format("delta").load(
        str(silver_path / "former_names")
    )

    assert find_overlapping_periods(df_former_names).collect() == []
