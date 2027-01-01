from pathlib import Path

import pytest

from src import spark_session
from src.spark_session import find_cached_delta_jars

EXPECTED_JARS = [
    "io.delta_delta-spark_9.8_2.13-1.2.3.jar",
    "io.delta_delta-storage-1.2.3.jar",
    "io.delta_delta-kernel-api-1.2.3.jar",
    "io.delta_delta-kernel-defaults-1.2.3.jar",
    "io.delta_delta-kernel-unitycatalog-1.2.3.jar",
    "io.unitycatalog_unitycatalog-client-0.6.0.jar",
    "io.unitycatalog_unitycatalog-hadoop-0.6.0.jar",
]


@pytest.fixture
def jar_cache(monkeypatch, tmp_path):
    """A fake jar cache for made-up Delta 1.2.3 and Spark 9.8.7 versions."""
    monkeypatch.setattr(spark_session, "version", lambda package: "1.2.3")
    monkeypatch.setattr(spark_session.pyspark, "__version__", "9.8.7")

    for name in EXPECTED_JARS:
        (tmp_path / name).touch()

    return tmp_path


def test_returns_the_jars_of_the_installed_versions(jar_cache):
    jars = find_cached_delta_jars(jar_cache)

    assert [jar.name for jar in jars] == EXPECTED_JARS


@pytest.mark.parametrize("missing", EXPECTED_JARS)
def test_returns_none_when_a_jar_is_missing(jar_cache, missing):
    (jar_cache / missing).unlink()

    assert find_cached_delta_jars(jar_cache) is None


def test_session_delays_the_first_heartbeat(spark):
    assert spark.conf.get("spark.executor.heartbeatInterval") == "60s"


def test_only_the_shared_module_builds_sessions():
    src = Path(__file__).resolve().parents[1]
    builders = [
        path.relative_to(src).as_posix()
        for path in src.rglob("*.py")
        if "tests" not in path.parts
        and "SparkSession.builder" in path.read_text(encoding="utf-8")
    ]

    assert builders == ["spark_session.py"]
