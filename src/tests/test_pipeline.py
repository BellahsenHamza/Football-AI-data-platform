import pytest

from src import pipeline


@pytest.fixture
def calls(monkeypatch):
    """Replace every step with a recorder: only the order is tested here."""
    recorded = []
    monkeypatch.setattr(
        pipeline, "load_bronze", lambda source, get_spark: recorded.append(f"bronze {source.name}")
    )
    monkeypatch.setattr(
        pipeline, "build_silver", lambda spark, name: recorded.append(f"silver {name}")
    )
    monkeypatch.setattr(pipeline, "build_gold", lambda spark: recorded.append("gold"))
    monkeypatch.setattr(pipeline, "validate_gold", lambda spark: recorded.append("validate"))
    return recorded


def test_layers_run_in_order(calls):
    pipeline.run_pipeline(spark=None)

    names = ["results", "goalscorers", "shootouts", "former_names"]
    assert calls == (
        [f"bronze {name}" for name in names]
        + [f"silver {name}" for name in names]
        + ["gold", "validate"]
    )


def test_stops_at_the_first_error(calls, monkeypatch):
    def fail(spark, name):
        raise ValueError("broken")

    monkeypatch.setattr(pipeline, "build_silver", fail)

    with pytest.raises(ValueError, match="broken"):
        pipeline.run_pipeline(spark=None)

    assert "gold" not in calls
