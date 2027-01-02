# Data model

Source: https://github.com/martj42/international_results. Coverage is not guaranteed to be complete.

## Silver

All tables also carry `ingested_at`, `source_file` and `transformed_at`.

| Table | Columns |
|---|---|
| `results` | `date`, `home_team`, `away_team`, `home_score`, `away_score`, `tournament`, `city`, `country`, `neutral` |
| `goalscorers` | `date`, `home_team`, `away_team`, `team`, `scorer`, `minute`, `own_goal`, `penalty`, `assist` |
| `shootouts` | `date`, `home_team`, `away_team`, `winner`, `first_shooter` |
| `former_names` | `current`, `former`, `start_date`, `end_date` |

## Gold

`fact_results` has one row per played match, that is per Silver result row with both scores. It has no match identifier. See [decision 0003](../decisions/0003-unplayed-matches.md).

| Column | Meaning |
|---|---|
| `home_teamSK`, `away_teamSK` | `dim_team`, used in two roles |
| `dateSK` | `dim_date` |
| `tournamentSK` | `dim_tournament` |
| `locationSK` | `dim_location` |
| `home_score`, `away_score` | Goals, as given by the source |
| `neutral` | Played on neutral ground |

| Dimension | Columns |
|---|---|
| `dim_team` | `teamSK`, `team` |
| `dim_date` | `dateSK` (yyyymmdd), `date`, `day`, `month`, `year`, `day_of_week` (1 = Sunday) |
| `dim_tournament` | `tournamentSK`, `tournament` |
| `dim_location` | `locationSK`, `city`, `country` (name in the source), `country_current` |

`country_current` applies to the match location only, not to team names. See [decision 0002](../decisions/0002-shared-country-harmonization.md).
