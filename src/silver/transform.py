"""Silver transformations and the function that builds a Silver table."""

from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.paths import DATA_DIR
from src.spark_session import get_spark_session


def clean_strings(df: DataFrame) -> DataFrame:
    """Trim text columns and turn blank values into null.

    Other columns are unchanged, and the column order is kept.
    """
    return df.select(
        [
            F.when(F.trim(F.col(name)) != "", F.trim(F.col(name))).alias(name)
            if kind == "string"
            else F.col(name)
            for name, kind in df.dtypes
        ]
    )


def build_silver(spark, name: str, data_dir=DATA_DIR) -> None:
    """Rebuild one Silver table from its Bronze table."""
    bronze_path = Path(data_dir) / "bronze" / name
    silver_path = Path(data_dir) / "silver" / name

    df = spark.read.format("delta").load(str(bronze_path))

    (
        clean_strings(df)
        .withColumn("transformed_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .save(str(silver_path))
    )

    print(f"Silver {name}: written")


def run(name: str) -> None:
    """Build one Silver table from the command line."""
    spark = get_spark_session(f"Silver {name}")

    try:
        build_silver(spark, name)
    finally:
        spark.stop()
