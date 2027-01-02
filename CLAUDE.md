# International Football Intelligence Platform

Personal data engineering portfolio project on senior men's international football. It started with the Moroccan team (hence the repository name) and now covers all national teams.

## Collaboration

The goal is that the owner learns, not only that the code works.

- Explain the design of an important change before implementing it.
- When a change is a good learning opportunity (a key transformation, its tests), offer to let the owner write it, then review.
- Challenge assumptions and state trade-offs. Avoid unnecessary complexity and dependencies.
- Work in small, reviewable steps. Do not start the next major task without approval.

## Implemented and planned

**Implemented**

- Raw CSVs in `data/raw/` from https://github.com/martj42/international_results (downloaded by hand).
- Bronze (`src/bronze/`): sources described in `sources.py`, loaded by `load.py`, explicit schema, full overwrite, skipped when the SHA-256 in `data/state/ingestion_state.json` is unchanged and the table exists (`src/bronze/skip_logic.py`).
- Silver (`src/silver/transform.py`): trims strings, turns empty strings into null, adds `transformed_at`, full overwrite.
- Gold (`src/gold/`): `dim_date`, `dim_team`, `dim_tournament`, `dim_location` (append-only, stable surrogate keys) and `fact_results` (full overwrite, played matches only).
- Country harmonization: one pure function in `src/gold/country_harmonization.py`; `build_gold` rejects overlapping former-name periods.
- Pipeline: `src/pipeline.py` runs Bronze, Silver, Gold and validation on one session.
- Checks: `src/gold/validate_gold.py`, scripts in `src/validation/audits/`, Pytest in `src/tests/`.

**Planned, not started**: source download, CI, API (FastAPI + DuckDB is the candidate), Next.js app, orchestration, AI features.

See `docs/ROADMAP.md` for priorities and known limitations.

## Environment and commands

Python 3.10, PySpark 4.2.0, delta-spark 4.4.1, Java 17, Windows with `HADOOP_HOME` set. Use the project interpreter `.venv/Scripts/python.exe`; the system Python has no Spark.

Run from the repository root:

| Command | Effect |
|---|---|
| `python -m pytest` | Tests; reads data only |
| `python -m pytest -m "not integration"` | Unit tests only |
| `python -m src.gold.validate_gold` | Gold checks; reads data only |
| `python -m src.pipeline` | **Writes** Bronze, Silver and Gold, then validates |
| `python -m src.gold.build_gold` | **Writes** Gold |
| `python -m src.bronze.bronze_results` | **Writes** Bronze (same pattern for other scripts) |
| `python -m src.silver.silver_results` | **Writes** Silver |
| `python -m src.validation.audits.audit_silver_results` | Audit; reads data only |

Spark takes tens of seconds to start and warm up on this machine. Use long timeouts and never run two Spark jobs at once. Startup can hang when Delta jars are not cached (see `docs/testing.md`).

## Data safety

- Do not delete or overwrite Delta datasets or raw files without approval. `data/silver` and `data/gold` are tracked in Git, so a pipeline run changes tracked files.
- `Israel <- Mandatory Palestine` was removed from `data/raw/former_names.csv` on purpose. Never reintroduce it. See `docs/decisions/0001-former-names-mandatory-palestine.md`.
- Never invent football data, assume the source is complete, edit source data to make a test pass, or hide duplicates with `distinct`.
- Check row counts around every join; unexpected multiplication is an error to report.
- `(date, home_team, away_team)` is **not** unique in the source and must not be used as a match key.

## Code conventions

- New identifiers, comments and messages in English (older code mixes French and English; do not translate it in unrelated changes).
- Transformations are pure functions: DataFrames in, DataFrame out. No reads, writes, actions or Spark session management inside them.
- Keep I/O and orchestration in the `load_*` and `build_*` functions and `src/pipeline.py`.
- Functions receive a Spark session; only command line entry points create and stop one.
- Every Spark session comes from `src/spark_session.py`; no script builds its own. Run scripts as modules (`python -m ...`) from the repository root.
- Surrogate keys are named `<entity>SK` and existing values must never change.
- Raise explicit errors with a useful message; do not swallow exceptions.

## Testing

- Unit tests use small hand-written DataFrames and must not read `data/`.
- Tests that read `data/` are integration tests, marked `@pytest.mark.integration`.
- Every bug fix gets a regression test.
- Report the exact command and its real result. Never claim a test passed without running it.

## Documentation

Update `README.md` and `docs/` when behavior or structure changes. Record significant choices in `docs/decisions/`. Document only what has been verified.

## Git

- One focused branch and concern per change, with meaningful commit messages.
- Never commit or push without explicit approval.

## Constraints

Local-first and free. No paid cloud service without explaining the cost and getting approval. No Power BI: visualizations belong in the Next.js app.
