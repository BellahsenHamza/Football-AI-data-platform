"""Load one raw CSV file into its Bronze Delta table."""

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from src.bronze.skip_logic import delta_table_exists, should_load
from src.paths import DATA_DIR
from src.spark_session import get_spark_session


def calculate_sha256(file_path: Path) -> str:
    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def read_state(state_path: Path) -> dict:
    if not state_path.exists():
        return {}

    with state_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def write_state(state_path: Path, state: dict) -> None:
    """Replace the state file in one step, so it is never half written."""
    state_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = state_path.with_suffix(".tmp")

    with temp_path.open("w", encoding="utf-8") as file:
        json.dump(state, file, indent=2, ensure_ascii=False)

    temp_path.replace(state_path)


def load_bronze(source, get_spark, data_dir=DATA_DIR) -> bool:
    """Load a source unless it is unchanged and its table exists.

    ``get_spark`` is only called when a load is needed, so that a skipped load
    does not start Spark. Returns True when the table was written.
    """
    source_path = Path(data_dir) / "raw" / f"{source.name}.csv"
    table_path = Path(data_dir) / "bronze" / source.name
    state_path = Path(data_dir) / "state" / "ingestion_state.json"

    if not source_path.is_file():
        raise FileNotFoundError(f"Source file not found: {source_path}")

    current_hash = calculate_sha256(source_path)
    state = read_state(state_path)
    previous_hash = state.get(source_path.name, {}).get("sha256")

    if not should_load(previous_hash, current_hash, delta_table_exists(table_path)):
        print(f"Bronze {source.name}: unchanged, load skipped")
        return False

    spark = get_spark()
    reader = (
        spark.read
        .schema(source.schema)
        .option("header", True)
        .option("mode", "FAILFAST")
    )

    if source.null_value is not None:
        reader = reader.option("nullValue", source.null_value)

    (
        reader.csv(str(source_path))
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.lit(source_path.name))
        .write.format("delta")
        .mode("overwrite")
        .save(str(table_path))
    )

    rows = spark.read.format("delta").load(str(table_path)).count()
    print(f"Bronze {source.name}: {rows} rows written")

    # Only after a successful write, so that a failed load is retried.
    state[source_path.name] = {
        "sha256": current_hash,
        "last_successful_load": datetime.now(timezone.utc).isoformat(),
    }
    write_state(state_path, state)

    return True


def run(source) -> None:
    """Load one source from the command line."""
    sessions = []

    def get_spark():
        sessions.append(get_spark_session(f"Bronze {source.name}"))
        return sessions[-1]

    try:
        load_bronze(source, get_spark)
    finally:
        for spark in sessions:
            spark.stop()
