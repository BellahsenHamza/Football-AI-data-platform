# Football-AI-data-platform

## Overview

This exploratory data platform project aims to make it possible to analyze and compare national football teams. It provides a data foundation for a future web application, with AI-powered features and retrieval-augmented generation (RAG) planned.

The current work focuses on building a data pipeline with a Medallion architecture and a dimensional data model.

## Project status

- **Implemented:** Local PySpark processing across raw, Bronze, Silver, and Gold data layers.
- **Implemented:** Gold-layer dimensions for dates, teams, locations, and tournaments, plus a match-results fact table.
- **Planned:** A web application and AI/RAG features.

## Technology stack

- Python
- PySpark
- SQL
- Delta Lake
- Medallion architecture
- Dimensional modeling

## Data pipeline

The repository includes football match results, goalscorers, shootouts, and former team names.

1. **Raw:** Source CSV files.
2. **Bronze:** Initial ingestion into Delta tables.
3. **Silver:** Cleaned and transformed data.
4. **Gold:** Analytics-ready dimensional model, including:
   - `dim_date`
   - `dim_team`
   - `dim_location`
   - `dim_tournament`
   - `fact_results`

## Repository structure

```text
data/
  raw/             Source CSV files (not in Git)
  bronze/          Ingested Delta tables (not in Git)
  silver/          Cleaned Delta tables
  gold/            Dimensional model
src/
  bronze/          Ingestion scripts
  silver/          Transformation scripts
  gold/            Dimensions, fact table, build and validation
  tests/           Pytest unit and integration tests
  validation/      Data quality audits
  docs/            Star schema diagram
docs/              Architecture, data model, decisions, testing, roadmap
.claude/agents/    Claude Code specialist agents
```

## Setup and usage

Requires Python 3.10 and Java 17. On Windows, `HADOOP_HOME` must also point to a Hadoop `winutils` installation.

```powershell
py -3.10 -m venv .venv
.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Source files are not downloaded automatically: place `results.csv`, `goalscorers.csv`, `shootouts.csv` and `former_names.csv` from [martj42/international_results](https://github.com/martj42/international_results) in `data/raw/`. One row is excluded from `former_names.csv` on purpose, see [decision 0001](docs/decisions/0001-former-names-mandatory-palestine.md).

Run the whole pipeline (Bronze, Silver, Gold and validation), then the tests:

```powershell
.venv\Scripts\python.exe -m src.pipeline
.venv\Scripts\python.exe -m pytest
```

A single step can also be run on its own, for example `-m src.bronze.bronze_results`, `-m src.silver.silver_results`, `-m src.gold.build_gold` or `-m src.gold.validate_gold`. Data quality audits are separate: `-m src.validation.audits.audit_silver_results`.

More: [architecture](docs/architecture/overview.md), [data model](docs/data/data-model.md), [testing](docs/testing.md), [roadmap](docs/ROADMAP.md).

The star schema diagram is available at [`src/docs/Data diagram/star_schema.puml`](src/docs/Data%20diagram/star_schema.puml).

## Planned direction

- Possibly later, orchestration on Azure Databricks (a paid service, not needed for the current local setup).
- Build a web application for exploring and comparing national teams.
- Add AI features and RAG-based question answering over the football data.

## Configuration

No `.env` file is currently required. The pipeline derives local data paths from the project location, and its local Spark settings are configured in the code.
