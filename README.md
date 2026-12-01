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
  raw/       Source CSV files
  bronze/    Ingested Delta tables
  silver/    Cleaned Delta tables
  gold/      Dimensional model
src/
  bronze/    Ingestion scripts
  silver/    Transformation scripts
  gold/      Dimensions, fact table, and build scripts
  docs/      Data model documentation
tests/       Pipeline tests
validation/  Data quality audits
```

The star schema diagram is available at [`src/docs/Data diagram/star_schema.puml`](src/docs/Data%20diagram/star_schema.puml).

## Planned direction

- Deploy and orchestrate the data pipeline with Azure Databricks.
- Build a web application for exploring and comparing national teams.
- Add AI features and RAG-based question answering over the football data.

## Configuration

No `.env` file is currently required. The pipeline derives local data paths from the project location, and its local Spark settings are configured in the code.
