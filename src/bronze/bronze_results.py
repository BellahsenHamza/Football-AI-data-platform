
import os
import sys
import hashlib
import json
from pathlib import Path
from datetime import datetime, timezone

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DateType,
    BooleanType
)
from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip

from skip_logic import delta_table_exists, should_load


# --------------------------------------------------
# 1. Configuration des chemins
# --------------------------------------------------

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

source_path = PROJECT_ROOT / "data" / "raw" / "results.csv"
state_path = PROJECT_ROOT / "data" / "state" / "ingestion_state.json"
bronze_path = PROJECT_ROOT / "data" / "bronze" / "results"


# --------------------------------------------------
# 2. Calcul de l'empreinte SHA-256
# --------------------------------------------------

def calculate_sha256(file_path: Path) -> str:
    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


# --------------------------------------------------
# 3. Vérification de la source et lecture de l'état
# --------------------------------------------------

if not source_path.is_file():
    raise FileNotFoundError(
        f"Fichier source introuvable : {source_path.resolve()}"
    )

current_hash = calculate_sha256(source_path)

state = {}

if state_path.exists():
    with state_path.open("r", encoding="utf-8") as file:
        state = json.load(file)

previous_hash = state.get("results.csv", {}).get("sha256")


# --------------------------------------------------
# 4. Décider si un chargement est nécessaire
# --------------------------------------------------

if not should_load(previous_hash, current_hash, delta_table_exists(bronze_path)):
    print("Le fichier results.csv n'a pas changé.")
    print("Chargement ignoré : la table Bronze est conservée.")

else:
    print("Loading: first load, changed source file or missing table.")
    print("Démarrage de Spark...")

    # --------------------------------------------------
    # 5. Création de la session Spark
    # --------------------------------------------------

    builder = (
        SparkSession.builder
        .appName("AtlasLionsBronzeResults")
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

    print("Avant session Spark")

    spark = configure_spark_with_delta_pip(
        builder
    ).getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    print("Session Spark OK :", spark.version)

    try:
        # --------------------------------------------------
        # 6. Définition du schéma Bronze
        # --------------------------------------------------

        bronze_results_schema = StructType([
            StructField("date", DateType(), nullable=False),
            StructField("home_team", StringType(), nullable=False),
            StructField("away_team", StringType(), nullable=False),
            StructField("home_score", IntegerType(), nullable=False),
            StructField("away_score", IntegerType(), nullable=False),
            StructField("tournament", StringType(), nullable=False),
            StructField("city", StringType(), nullable=False),
            StructField("country", StringType(), nullable=False),
            StructField("neutral", BooleanType(), nullable=False)
        ])

        # --------------------------------------------------
        # 7. Lecture du CSV et ajout des métadonnées
        # --------------------------------------------------

        df = (
            spark.read
            .schema(bronze_results_schema)
            .option("header", True)
            .option("mode", "FAILFAST")
            .csv(str(source_path))
        )

        df = (
            df
            .withColumn("ingested_at", F.current_timestamp())
            .withColumn("source_file", F.lit(source_path.name))
        )

        # --------------------------------------------------
        # 8. Contrôles de qualité
        # --------------------------------------------------

        print("\nSchéma du DataFrame")
        df.printSchema()

        print("\nNombre de lignes")
        print(df.count())

        print("\nMatchs du Maroc à domicile")
        print(df.filter(F.col("home_team") == "Morocco").count())

        print("\nMatchs du Maroc à l'extérieur")
        print(df.filter(F.col("away_team") == "Morocco").count())

        print("\nValeurs nulles par colonne")
        df.select([
            F.count(
                F.when(F.col(c).isNull(), 1)
            ).alias(c)
            for c in df.columns
        ]).show(truncate=False)

        # --------------------------------------------------
        # 9. Écriture de la table Bronze en Delta
        # --------------------------------------------------

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .save(str(bronze_path))
        )

        print("\nÉcriture Delta réussie.")

        # --------------------------------------------------
        # 10. Vérification de la table enregistrée
        # --------------------------------------------------

        df_bronze = spark.read.format("delta").load(str(bronze_path))

        print("Nombre de lignes relues :", df_bronze.count())

        df_bronze.show(10, truncate=False)

        # --------------------------------------------------
        # 11. Mise à jour de l'état après succès
        # --------------------------------------------------

        state_path.parent.mkdir(parents=True, exist_ok=True)

        state["results.csv"] = {
            "sha256": current_hash,
            "last_successful_load": datetime.now(
                timezone.utc
            ).isoformat()
        }

        temp_state_path = state_path.with_suffix(".tmp")

        with temp_state_path.open("w", encoding="utf-8") as file:
            json.dump(state, file, indent=2, ensure_ascii=False)

        temp_state_path.replace(state_path)

        print("\nÉtat d'ingestion enregistré.")
        print("Chargement Bronze terminé avec succès.")

    finally:
        spark.stop()
        print("Session Spark arrêtée.")
