# Testing

## Running

```powershell
.venv\Scripts\python.exe -m pytest                        # everything
.venv\Scripts\python.exe -m pytest -m "not integration"   # unit tests only
.venv\Scripts\python.exe -m src.gold.validate_gold        # Gold data checks
```

## Levels

| Level | Reads `data/` | Where |
|---|---|---|
| Unit: pure transformations on small synthetic DataFrames | No | `src/tests/` |
| Integration: marked `@pytest.mark.integration` | Yes, never writes | `src/tests/` |
| Gold validation: keys, references, coverage | Yes, never writes | `src/gold/validate_gold.py` |

`src/tests/conftest.py` provides one Spark session per run.

`validate_gold` uses the same harmonization function as the build, so it checks that Gold is consistent with Silver, not that the function is correct. The unit tests cover correctness.

## Performance

The table below was measured before Delta jars were loaded from the classpath. See [Spark startup](#spark-startup) for the effect of that change.

Measured on the development machine (Windows 11, `local[2]`), one run each:

| Stage | Spark defaults | Current settings |
|---|---|---|
| Session start | 75 s | 88 s |
| First trivial job | 12 s | 8 s |
| First `createDataFrame` and collect | 13 s | 7 s |
| First Delta read and count (Gold facts) | 54 s | 18 s |
| Delta read and count (Silver results) | 14 s | 4 s |

The current settings are 2 shuffle partitions, 2 Delta snapshot partitions and the UI disabled. They were changed together, so their individual effect is unknown. Session start was the largest remaining cost.

To keep tests fast, collect many cases in one job instead of one job per case.

## Spark startup

`get_spark_session` puts the Delta jars on the driver classpath when the expected versions are in `~/.ivy2.5.2/jars`. Otherwise it resolves them with `spark.jars.packages`, which also downloads them on a new machine, and logs a warning.

With `spark.jars.packages`, Spark copies every package and dependency for the driver, then again for the local executor. Thread dumps showed those copies taking a large part of startup.

| Session start, 3 runs each | Seconds |
|---|---|
| `spark.jars.packages` | 44 to 53 |
| Jars on the classpath | 21 to 29 |

The full test suite went from 3 min 38 s (19 tests) to 1 min (28 tests).

Startup failure with `spark.jars.packages`:

- Symptom: `BlockManagerId` NullPointerException raised by the executor heartbeat, then a `JavaSparkContext` error or a startup that never finishes.
- A heartbeat sent before the block manager exists explains the exception. It does not explain why startup sometimes stays stuck for minutes.
- `spark.executor.heartbeatInterval` is set to 60 s. One fallback start still hung with this setting, so it is not a fix.
- Three further fallback starts succeeded, so the hang was not captured in a thread dump.
- If it happens, stop the process and run it again.
