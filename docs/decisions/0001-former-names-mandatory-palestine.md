# 0001 - No `Mandatory Palestine` to `Israel` former-name mapping

Status: accepted

## Decision

The row `Israel, Mandatory Palestine, 1934-03-16, 1940-04-27` was intentionally removed by the project owner from `data/raw/former_names.csv`. It must not be reintroduced.

## Effect

Three matches in `results.csv` have `Mandatory Palestine` as match country (1934-04-06, 1938-01-22, 1940-04-27, all in Tel Aviv). Without the mapping their `country_current` stays `Mandatory Palestine`. Team names are not affected by this mapping: it applies to the match location only.

## Current state of the tables

Bronze, Silver and Gold were built before the removal and still contain the old mapping. On the next rebuild:

- Bronze reloads `former_names` because the file hash changed (36 rows become 35).
- `dim_location` appends a member with `country_current = Mandatory Palestine`.
- The old member with `country_current = Israel` stays, referenced by no fact row, because dimensions are append-only.

## Risk

`data/raw/` is ignored by Git, so this edit is not versioned. Downloading the upstream file again would silently restore the row. Automated download must not be added before the exclusion is stored in versioned form (for example an override file applied during ingestion).
