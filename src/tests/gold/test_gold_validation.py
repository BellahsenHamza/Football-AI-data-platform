import pytest
from src.gold.spark_session import get_spark_session
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[3]

silver_path = PROJECT_ROOT / "data" / "silver"
gold_path = PROJECT_ROOT / "data" / "gold"

@pytest.fixture(scope="session")
def spark():
    spark = get_spark_session()

    yield spark

    spark.stop()

def test_fact_results_row_count(spark):
    df_gold = spark.read.format("delta").load(str(gold_path / "fact_results"))
    df_silver = spark.read.format("delta").load(str(silver_path / "results"))

    assert df_gold.count() == df_silver.count(), (
        "Gold fact_results should contain the same number of rows as Silver results"
    )
