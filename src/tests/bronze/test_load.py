"""Bronze loading on a tiny synthetic file in a temporary data folder."""

import json
import shutil

import pytest

from src.bronze.load import load_bronze
from src.bronze.sources import RESULTS, SHOOTOUTS

HEADER = "date,home_team,away_team,winner,first_shooter\n"


def write_source(data_dir, *rows):
    (data_dir / "raw").mkdir(exist_ok=True)
    (data_dir / "raw" / "shootouts.csv").write_text(
        HEADER + "".join(f"{row}\n" for row in rows), encoding="utf-8"
    )


def spark_must_not_start():
    raise AssertionError("Spark was requested for a load that should be skipped")


def test_load_skip_and_reload(spark, tmp_path):
    write_source(tmp_path, "2000-01-01,Aland,Bland,Aland,NA")
    table_path = tmp_path / "bronze" / "shootouts"

    assert load_bronze(SHOOTOUTS, lambda: spark, tmp_path)

    row = spark.read.format("delta").load(str(table_path)).collect()[0]
    assert row["winner"] == "Aland"
    assert row["first_shooter"] is None
    assert row["source_file"] == "shootouts.csv"
    assert row["ingested_at"] is not None

    # Unchanged file and existing table.
    assert not load_bronze(SHOOTOUTS, spark_must_not_start, tmp_path)

    # Unchanged file but missing table.
    shutil.rmtree(table_path)
    assert load_bronze(SHOOTOUTS, lambda: spark, tmp_path)
    assert spark.read.format("delta").load(str(table_path)).count() == 1


def test_failed_load_is_not_recorded(spark, tmp_path):
    write_source(tmp_path, "not-a-date,Aland,Bland,Aland,NA")
    state_path = tmp_path / "state" / "ingestion_state.json"

    with pytest.raises(Exception, match="(?i)malformed|parse"):
        load_bronze(SHOOTOUTS, lambda: spark, tmp_path)

    assert not state_path.exists()

    write_source(tmp_path, "2000-01-01,Aland,Bland,Aland,NA")
    assert load_bronze(SHOOTOUTS, lambda: spark, tmp_path)
    assert "shootouts.csv" in json.loads(state_path.read_text(encoding="utf-8"))


def test_missing_source_file(tmp_path):
    with pytest.raises(FileNotFoundError, match="shootouts.csv"):
        load_bronze(SHOOTOUTS, spark_must_not_start, tmp_path)


def test_results_not_yet_played_have_null_scores(spark, tmp_path):
    (tmp_path / "raw").mkdir()
    (tmp_path / "raw" / "results.csv").write_text(
        "date,home_team,away_team,home_score,away_score,tournament,city,country,neutral\n"
        "2000-01-01,Aland,Bland,NA,NA,Friendly,Acity,Aland,FALSE\n",
        encoding="utf-8",
    )

    assert load_bronze(RESULTS, lambda: spark, tmp_path)

    row = spark.read.format("delta").load(str(tmp_path / "bronze" / "results")).collect()[0]
    assert row["home_score"] is None
    assert row["away_score"] is None
