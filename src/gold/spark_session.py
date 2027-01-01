import logging
import os
import sys
from importlib.metadata import version
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

# Where Spark stores the jars it downloads for "spark.jars.packages".
IVY_JARS_DIR = Path.home() / ".ivy2.5.2" / "jars"
UNITY_CATALOG_VERSION = "0.6.0"


def find_cached_delta_jars(jars_dir=IVY_JARS_DIR):
    """Return the Delta jars matching the installed versions, or None.

    None means at least one jar is missing, so Spark has to resolve them.
    """
    delta = version("delta-spark")
    spark_minor = ".".join(pyspark.__version__.split(".")[:2])

    names = [
        f"io.delta_delta-spark_{spark_minor}_2.13-{delta}.jar",
        f"io.delta_delta-storage-{delta}.jar",
        f"io.delta_delta-kernel-api-{delta}.jar",
        f"io.delta_delta-kernel-defaults-{delta}.jar",
        f"io.delta_delta-kernel-unitycatalog-{delta}.jar",
        f"io.unitycatalog_unitycatalog-client-{UNITY_CATALOG_VERSION}.jar",
        f"io.unitycatalog_unitycatalog-hadoop-{UNITY_CATALOG_VERSION}.jar",
    ]
    jars = [Path(jars_dir) / name for name in names]

    return jars if all(jar.is_file() for jar in jars) else None


def get_spark_session(app_name="InternationalFootballPlatform"):

    # Workers must run the same interpreter as the driver. These variables
    # must be set before the JVM starts.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.hadoop.fs.file.impl",
                "org.apache.hadoop.fs.RawLocalFileSystem"
        )
        # Sized for tens of thousands of rows on one machine: the defaults
        # (200 shuffle and 50 Delta snapshot partitions) mostly add overhead.
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        # Startup can outlast the default 10s interval, so that a heartbeat
        # arrives before the block manager exists (NullPointerException on
        # BlockManagerId). This delays the first heartbeat, but does not fix a
        # startup that is stuck. See docs/testing.md.
        .config("spark.executor.heartbeatInterval", "60s")
    )

    jars = find_cached_delta_jars()

    if jars:
        # Putting the jars on the classpath skips the copies that Spark makes
        # of every package and its dependencies at each start.
        builder = builder.config(
            "spark.driver.extraClassPath",
            os.pathsep.join(str(jar) for jar in jars),
        )
    else:
        logging.getLogger(__name__).warning(
            "Delta jars not found in %s: resolving them, startup is slower",
            IVY_JARS_DIR,
        )
        builder = configure_spark_with_delta_pip(builder)

    return builder.getOrCreate()
