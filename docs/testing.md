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

Measured on the development machine (Windows 11, `local[2]`), one run each:

| Stage | Spark defaults | Current settings |
|---|---|---|
| Session start | 75 s | 88 s |
| First trivial job | 12 s | 8 s |
| First `createDataFrame` and collect | 13 s | 7 s |
| First Delta read and count (Gold facts) | 54 s | 18 s |
| Delta read and count (Silver results) | 14 s | 4 s |

The current settings are 2 shuffle partitions, 2 Delta snapshot partitions and the UI disabled. They were changed together, so their individual effect is unknown. Session start is the largest remaining cost and its cause has not been investigated.

To keep tests fast, collect many cases in one job instead of one job per case.
