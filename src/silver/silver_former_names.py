
import os
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession

from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip


# --------------------------------------------------
# 1. Configuration des chemins
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

bronze_path = PROJECT_ROOT / "data" / "bronze" / "former_names"
silver_path = PROJECT_ROOT / "data" / "silver" / "former_names"


builder = (
        SparkSession.builder
        .appName("AtlasLionsSilverformer_names")
        .master("local[*]")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )


spark = configure_spark_with_delta_pip(
    builder
).getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("Session Spark OK :", spark.version)

try:
    df = spark.read.format("delta").load(str(bronze_path))

    df = df.select(
        [
            F.when(
                F.trim(F.col(c)) != "",
                F.trim(F.col(c))
            ).otherwise(None).alias(c)
            if t == "string"
            else F.col(c)
            for c, t in df.dtypes
        ]
    )

    df = (
            df.withColumn("transformed_at", F.current_timestamp())
        )
    

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .save(str(silver_path))
    )

    print("Silver former_names created")
finally:
    spark.stop()
    print("Session Spark stop.")