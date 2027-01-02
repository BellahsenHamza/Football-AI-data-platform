"""Run the whole pipeline on one Spark session: python -m src.pipeline"""

from src.bronze.load import load_bronze
from src.bronze.sources import SOURCES
from src.gold.build_gold import build_gold
from src.gold.validate_gold import validate_gold
from src.silver.transform import build_silver
from src.spark_session import get_spark_session


def run_pipeline(spark) -> None:
    """Bronze, Silver, Gold, then validation. Stops at the first error.

    The layers are not written as one transaction: tables written before a
    failure stay written.
    """
    for source in SOURCES:
        load_bronze(source, lambda: spark)

    for source in SOURCES:
        build_silver(spark, source.name)

    build_gold(spark)
    validate_gold(spark)


def main() -> None:
    spark = get_spark_session("Football pipeline")

    try:
        run_pipeline(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
