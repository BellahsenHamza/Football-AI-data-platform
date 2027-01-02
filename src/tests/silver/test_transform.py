from src.silver.transform import build_silver, clean_strings


def test_clean_strings(spark):
    df = spark.createDataFrame(
        [("  Aland  ", "", 1), ("   ", None, None)],
        "first string, second string, number int",
    )

    result = clean_strings(df)

    assert result.dtypes == df.dtypes
    assert [tuple(row) for row in result.collect()] == [
        ("Aland", None, 1),
        (None, None, None),
    ]


def test_build_silver_from_bronze(spark, tmp_path):
    spark.createDataFrame([(" Aland ",)], "team string").write.format("delta").save(
        str(tmp_path / "bronze" / "teams")
    )

    build_silver(spark, "teams", tmp_path)

    row = spark.read.format("delta").load(str(tmp_path / "silver" / "teams")).collect()[0]
    assert row["team"] == "Aland"
    assert row["transformed_at"] is not None
