# Architecture

```mermaid
flowchart LR
    src[GitHub CSVs] -. manual download .-> raw[data/raw]
    raw --> bronze[Bronze: typed, with load metadata]
    bronze --> silver[Silver: trimmed, empty to null]
    silver --> gold[Gold: star schema]
    gold -. planned .-> api[API] -. planned .-> web[Next.js]
```

| Layer | Code | Write mode |
|---|---|---|
| Bronze | `src/bronze/` | Overwrite, skipped if the file hash is unchanged and the table exists |
| Silver | `src/silver/` | Overwrite |
| Gold dimensions | `src/gold/dimensions/` | Append new members, keys never change |
| Gold facts | `src/gold/facts/` | Overwrite |

All tables are local Delta Lake tables. Type conversion happens at Bronze, so the CSV files in `data/raw/` are the only untouched copy of the source.

Transformations are pure functions (`silver/transform.py: clean_strings`, `gold/country_harmonization.py`); the `load_*` and `build_*` functions do the reading and writing.

`src/pipeline.py` runs the layers in order on one Spark session and stops at the first error. The layers are not one transaction: tables written before a failure stay written.
