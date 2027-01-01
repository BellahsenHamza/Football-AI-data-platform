"""Decide whether a Bronze table must be reloaded. No Spark needed."""

from pathlib import Path


def delta_table_exists(table_path: Path) -> bool:
    """Return True when the folder holds at least one committed Delta version.

    Data files without a commit (for example after an interrupted first write)
    do not count. The data files of a committed table are not checked.
    """
    return any((Path(table_path) / "_delta_log").glob("*.json"))


def should_load(previous_hash, current_hash, table_exists: bool) -> bool:
    """Skip a load only if the source is unchanged and its table is there."""
    return previous_hash != current_hash or not table_exists
