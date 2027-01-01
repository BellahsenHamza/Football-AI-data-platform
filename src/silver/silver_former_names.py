from pathlib import Path


from pyspark.sql import functions as F
from src.spark_session import get_spark_session


# --------------------------------------------------
# 1. Configuration des chemins
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

bronze_path = PROJECT_ROOT / "data" / "bronze" / "former_names"
silver_path = PROJECT_ROOT / "data" / "silver" / "former_names"


spark = get_spark_session("AtlasLionsSilverformer_names")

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