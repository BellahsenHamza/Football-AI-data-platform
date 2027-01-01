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

In Gold, reusable transformations are pure functions (`country_harmonization.py`) and the `build_*` functions do the reading and writing.
