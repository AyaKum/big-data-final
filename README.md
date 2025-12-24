# Final Project: End-to-End Data Pipeline

This project implements a minimal end-to-end data pipeline using **PostgreSQL**, **Apache Airflow**, and **dbt**.

## Data Source
The pipeline uses a public air traffic REST API (OpenSky Network).

The data contains two related entities:
- aircraft
- state_vectors

Each entity includes a stable ID and timestamp fields.

## Project Architecture
The pipeline consists of three layers in PostgreSQL:
- **raw** – raw ingested data from the API
- **staging** – cleaned and typed data (dbt views)
- **mart** – final analytical data (dbt view)

## Airflow DAGs
The project contains exactly **two Airflow DAGs**:

1. **opensky_ingestion**
   - Downloads data from the external API
   - Loads data into the `raw` schema
   - Safe to rerun (full reload)

2. **dbt_transform**
   - Runs `dbt run`
   - Runs `dbt test`

Both DAGs are scheduled to run **daily**.

## dbt Models
- **Sources** are defined for raw tables
- **Staging models** perform basic cleaning and typing
- **Mart model** aggregates air traffic data by country

Final result:
- `mart.mart_country_air_traffic`

Each row represents aggregated air traffic statistics for one country.
