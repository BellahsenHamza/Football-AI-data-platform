# 0003 - Unplayed matches stay out of Gold

Status: accepted

## Context

The results file can list matches that are not played yet, with `NA` as both scores.

## Decision

- Bronze reads `NA` as null for every source; Bronze and Silver keep these rows.
- `fact_results` and the dimensions are built from matches with both scores only (`src/gold/matches.py`).
- A row with exactly one score is a source error: `build_gold` stops before writing.

## Consequence

Statistics on `fact_results` need no filtering. Upcoming fixtures are only available in Silver until they get their own Gold table.
