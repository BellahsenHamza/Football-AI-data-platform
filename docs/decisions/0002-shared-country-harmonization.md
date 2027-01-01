# 0002 - One pure function for country harmonization

Status: accepted

## Context

The same date-bounded join was written in `dim_location.py`, `fact_results.py` and `validate_gold.py`.

## Decision

`src/gold/country_harmonization.py` holds it:

- `harmonize_country(df_matches, df_former_names)` adds `country_current`.
- `find_overlapping_periods(df_former_names)` returns periods that would duplicate match rows.

`build_gold` now stops before writing anything when periods overlap. Before, `dim_location` could be written with wrong members before the fact row count check failed, and dimensions are append-only.

## Rules

- Period bounds are inclusive; a null `end_date` is open-ended.
- A null `start_date` or match date never matches.
- Without a match, `country` is kept.
- Renames are applied once, not chained.

## Consequence

The validator shares the function with the build, so it cannot detect an error inside it. Unit tests are the safeguard.
