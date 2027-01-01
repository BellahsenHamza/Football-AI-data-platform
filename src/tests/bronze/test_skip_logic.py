import pytest

from src.bronze.skip_logic import delta_table_exists, should_load


@pytest.mark.parametrize(
    "previous_hash, current_hash, table_exists, expected",
    [
        ("abc", "abc", True, False),
        # Regression: the load used to be skipped although the table was gone.
        ("abc", "abc", False, True),
        ("abc", "def", True, True),
        (None, "abc", False, True),
        (None, "abc", True, True),
    ],
    ids=["unchanged", "table_missing", "file_changed", "first_load", "state_lost"],
)
def test_should_load(previous_hash, current_hash, table_exists, expected):
    assert should_load(previous_hash, current_hash, table_exists) is expected


def test_missing_folder_is_not_a_table(tmp_path):
    assert not delta_table_exists(tmp_path / "absent")


def test_data_files_without_a_commit_are_not_a_table(tmp_path):
    (tmp_path / "_delta_log").mkdir()
    (tmp_path / "part-00000.snappy.parquet").touch()

    assert not delta_table_exists(tmp_path)


def test_folder_with_a_commit_is_a_table(tmp_path):
    (tmp_path / "_delta_log").mkdir()
    (tmp_path / "_delta_log" / "00000000000000000000.json").touch()

    assert delta_table_exists(tmp_path)
