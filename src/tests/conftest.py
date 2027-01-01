import pytest

from src.gold.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark():
    """One Spark session for the whole test run: starting it is slow."""
    session = get_spark_session("InternationalFootballTests")

    yield session

    session.stop()
