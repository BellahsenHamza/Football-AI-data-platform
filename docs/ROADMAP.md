# Roadmap

## Status

| Component | Status |
|---|---|
| Bronze, Silver, Gold pipeline for match results | Implemented |
| Goalscorers and shootouts | Bronze and Silver only |
| Gold validation and audit scripts | Implemented; audits print results but do not fail |
| Automated tests | Started |
| Download, pipeline entry point, CI, API, web app | Not started |

## Known limitations

Data:
- Nothing downloads the source files. The loaded results end on 2026-10-06.
- `(date, home_team, away_team)` is not unique (Tahiti v New Caledonia, 1974-02-17, twice with reversed scores), so there is no reliable match key.
- `goalscorers` has 79 exact duplicate rows and `shootouts` has 1 row with no matching result. Neither has been investigated.
- The `former_names` tables lag behind the raw file, see [decision 0001](decisions/0001-former-names-mandatory-palestine.md).

Pipeline:
- Spark startup can fail or hang on Windows, with `BlockManagerId` NullPointerExceptions from the heartbeat. Seen when Delta is loaded through `spark.jars.packages`, not so far with cached jars on the classpath (the default in Gold and tests). The root cause of the hang is unknown. See [testing](testing.md#spark-startup).
- `bronze_results.py` does not treat `NA` as null, so a file containing unplayed fixtures would fail to load.
- Bronze skips on an unchanged hash even if the table is missing.
- Only Gold dimensions load incrementally; the other tables are fully overwritten.
- Spark session setup is repeated in Bronze, Silver and audit scripts.
- Messages use `print`; apart from one warning in the Spark session, there is no logging.
- `data/silver` and `data/gold` are committed to Git while `data/bronze` is ignored.

## Priorities

Each step is a separate, reviewable change.

1. **Testable foundation**: pinned dependencies, shared Spark fixture, first unit tests, country harmonization as one pure function.
2. **Reliability**, in this order:
   1. Bronze skip logic checks that the table exists.
   2. `NA` handling for results.
   3. Versioned source exclusions, then reproducible download.
   4. One entry point for the whole pipeline.
   5. Shared session, logging and error handling across scripts.
3. **Data model**: match key, shootouts and goalscorers in Gold, data contracts.
4. **Automation**: stop tracking generated tables, GitHub Actions.
5. **Data access**: API over Gold (FastAPI and DuckDB to be evaluated).
6. **Web application**: Next.js.

Orchestrators, Databricks and AI features wait for a concrete need.
